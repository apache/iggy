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

use super::{ShardMessage, ShardMessageWithPermit};
use crate::clients::producer::{ProducerCoreBackend, SendTarget};
use crate::clients::producer_error_callback::ErrorCtx;
use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, FuturesUnordered, StreamExt};
use iggy_common::{Identifier, IggyError, Partitioning, with_binary_lineage};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use tokio::sync::Semaphore;
use tracing::error;

/// The writes of one worker. The batches of one partition of a topic go one at a time, in the
/// order the worker routed them, and the batches of different partitions go independently, so a
/// partition that answers late holds up only its own batches.
pub(super) struct PartitionLanes<C> {
    core: Arc<C>,
    slots: Arc<Semaphore>,
    err_sender: flume::Sender<ErrorCtx>,
    merge_bytes_max: u64,
    /// The batches whose target the backend looks up, in the order the worker routed them.
    targeting: FuturesOrdered<BoxFuture<'static, Targeted>>,
    waiting: VecDeque<Waiting>,
    busy: HashMap<Destination, Writes>,
    alone_in_flight: bool,
    writes: FuturesUnordered<BoxFuture<'static, Lane>>,
}

/// The stream and the topic of a batch, whose partitions are lanes of their own.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Destination {
    stream: Arc<Identifier>,
    topic: Arc<Identifier>,
}

/// The writes in flight to one destination.
#[derive(Debug, Default)]
struct Writes {
    partitions: HashSet<u32>,
    /// The partition count that the keyed writes in flight saw, and how many there are.
    keyed: Option<(u32, usize)>,
}

/// What a finished write frees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Lane {
    Partition {
        destination: Destination,
        partition_id: u32,
        keyed: bool,
    },
    /// A write of a [`SendTarget::Unknown`] batch, which runs with no other write.
    Alone,
}

/// A target lookup or a write that finished.
pub(super) enum Event {
    Targeted(Targeted),
    Written(Lane),
}

pub(super) struct Targeted {
    batch: ShardMessageWithPermit,
    target: Result<SendTarget, IggyError>,
}

struct Waiting {
    batch: ShardMessageWithPermit,
    destination: Destination,
    target: SendTarget,
}

/// What the batches that one pass leaves waiting hold back for later batches of a destination.
#[derive(Debug, Default)]
struct Held {
    /// Partitions with an earlier batch still waiting, which a later batch must not pass.
    partitions: HashSet<u32>,
    /// The partition counts of the keyed batches still waiting.
    keyed_counts: Vec<u32>,
    /// The partition counts with no idle partition left for a balanced batch.
    exhausted_counts: Vec<u32>,
}

/// How a write of a batch relates to a later batch of its destination.
enum Behind {
    /// The later batch can join the write.
    Joins,
    /// The later batch goes to another partition, and the write can pass it.
    Passes,
    /// The later batch can go to the partition of the write, which must not pass it.
    Stops,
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
            targeting: FuturesOrdered::new(),
            waiting: VecDeque::new(),
            busy: HashMap::new(),
            alone_in_flight: false,
            writes: FuturesUnordered::new(),
        }
    }

    /// The batches routed and not yet written.
    pub(super) fn queued(&self) -> usize {
        self.targeting.len() + self.waiting.len()
    }

    /// Whether a target lookup or a write is in flight.
    pub(super) fn pending(&self) -> bool {
        !self.targeting.is_empty() || !self.writes.is_empty()
    }

    /// Asks the backend where each batch goes. [`Self::next_event`] yields the answers in the
    /// order of `batches`, while the worker goes on.
    pub(super) fn route(&mut self, batches: Vec<ShardMessageWithPermit>) {
        for batch in batches {
            let core = Arc::clone(&self.core);
            self.targeting.push_back(Box::pin(async move {
                let target = target_of(&*core, &batch).await;
                Targeted { batch, target }
            }));
        }
    }

    /// The next target lookup or write to finish, or `None` when neither is in flight.
    pub(super) async fn next_event(&mut self) -> Option<Event> {
        poll_fn(|context| {
            let targeting_done = match self.targeting.poll_next_unpin(context) {
                Poll::Ready(Some(targeted)) => return Poll::Ready(Some(Event::Targeted(targeted))),
                Poll::Ready(None) => true,
                Poll::Pending => false,
            };
            match self.writes.poll_next_unpin(context) {
                Poll::Ready(Some(lane)) => Poll::Ready(Some(Event::Written(lane))),
                Poll::Ready(None) if targeting_done => Poll::Ready(None),
                Poll::Ready(None) | Poll::Pending => Poll::Pending,
            }
        })
        .await
    }

    /// Queues a batch whose target arrived, or frees the lane of a finished write, then starts
    /// every write that may start.
    pub(super) async fn handle(&mut self, event: Event) {
        match event {
            Event::Targeted(Targeted { batch, target }) => match target {
                Ok(target) => {
                    let destination = Destination::of(&batch.inner);
                    self.waiting.push_back(Waiting {
                        batch,
                        destination,
                        target,
                    });
                }
                Err(error) => {
                    let ShardMessage {
                        stream,
                        topic,
                        messages,
                        partitioning,
                    } = batch.inner;
                    let error = if let IggyError::ProducerSendFailed {
                        cause,
                        uncertain,
                        committed,
                        stream_name,
                        topic_name,
                        ..
                    } = error
                    {
                        IggyError::ProducerSendFailed {
                            cause,
                            failed: Arc::new(messages),
                            uncertain,
                            committed,
                            stream_name,
                            topic_name,
                        }
                    } else {
                        error
                    };
                    report_failure(error, stream, topic, partitioning, &self.err_sender).await;
                }
            },
            Event::Written(lane) => self.free(lane),
        }
        self.start_ready();
    }

    /// Writes everything routed so far, and retries none of it once it fails.
    pub(super) async fn finish(&mut self) {
        self.core.end_write_retries();
        self.start_ready();
        while let Some(event) = self.next_event().await {
            self.handle(event).await;
        }
    }

    fn start_ready(&mut self) {
        let mut held_back: HashMap<Destination, Held> = HashMap::new();
        let mut index = 0;
        while index < self.waiting.len() && !self.alone_in_flight {
            let target = self.waiting[index].target;
            if target == SendTarget::Unknown {
                if index == 0
                    && self.writes.is_empty()
                    && let Some(alone) = self.waiting.pop_front()
                {
                    self.start_alone(alone.batch);
                }
                return;
            }
            let destination = self.waiting[index].destination.clone();
            let writes = self.busy.get(&destination);
            let held = held_back.entry(destination).or_default();
            let Some(partition_id) = idle_partition(target, writes, held) else {
                held.hold(target);
                index += 1;
                continue;
            };
            let Some(taken) = self.take_lane(index) else {
                return;
            };
            let keyed_count = match target {
                SendTarget::Keyed {
                    partitions_count, ..
                } => Some(partitions_count),
                SendTarget::Unknown | SendTarget::Partition(_) | SendTarget::Picked { .. } => None,
            };
            self.start_on(taken, partition_id, keyed_count);
        }
    }

    /// Removes the batch at `index`. A batch with a fixed partition takes along the batches of
    /// its partition that wait right behind it in that partition's order.
    fn take_lane(&mut self, index: usize) -> Option<Waiting> {
        let mut first = self.waiting.remove(index)?;
        if matches!(first.target, SendTarget::Picked { .. }) {
            return Some(first);
        }
        let mut next = index;
        while next < self.waiting.len() {
            let waiting = &self.waiting[next];
            if waiting.target == SendTarget::Unknown {
                break;
            }
            if waiting.destination != first.destination {
                next += 1;
                continue;
            }
            match behind(first.target, waiting.target) {
                Behind::Joins
                    if first
                        .batch
                        .merges_with(&waiting.batch, self.merge_bytes_max) =>
                {
                    if let Some(behind) = self.waiting.remove(next) {
                        first.batch.merge(behind.batch);
                    }
                }
                Behind::Passes => next += 1,
                Behind::Joins | Behind::Stops => break,
            }
        }
        Some(first)
    }

    fn start_on(&mut self, waiting: Waiting, partition_id: u32, keyed_count: Option<u32>) {
        let writes = self.busy.entry(waiting.destination.clone()).or_default();
        let _: bool = writes.partitions.insert(partition_id);
        if let Some(count) = keyed_count {
            let (_, keyed) = writes.keyed.get_or_insert((count, 0));
            *keyed += 1;
        }
        let lane = Lane::Partition {
            destination: waiting.destination,
            partition_id,
            keyed: keyed_count.is_some(),
        };
        self.spawn(waiting.batch, Some(partition_id), lane);
    }

    fn start_alone(&mut self, batch: ShardMessageWithPermit) {
        self.alone_in_flight = true;
        self.spawn(batch, None, Lane::Alone);
    }

    fn spawn(&self, batch: ShardMessageWithPermit, partition_id: Option<u32>, lane: Lane) {
        let core = self.core.clone();
        let slots = self.slots.clone();
        let err_sender = self.err_sender.clone();
        self.writes.push(Box::pin(async move {
            // The semaphore is never closed, so the wait ends with a permit.
            let _slot = slots.acquire_owned().await.ok();
            write(&*core, batch, partition_id, &err_sender).await;
            lane
        }));
    }

    fn free(&mut self, lane: Lane) {
        match lane {
            Lane::Partition {
                destination,
                partition_id,
                keyed,
            } => {
                let Some(writes) = self.busy.get_mut(&destination) else {
                    return;
                };
                let _: bool = writes.partitions.remove(&partition_id);
                if keyed && let Some((_, count)) = &mut writes.keyed {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        writes.keyed = None;
                    }
                }
                if writes.partitions.is_empty() {
                    let _: Option<Writes> = self.busy.remove(&destination);
                }
            }
            Lane::Alone => self.alone_in_flight = false,
        }
    }
}

impl Destination {
    fn of(batch: &ShardMessage) -> Self {
        Self {
            stream: Arc::clone(&batch.stream),
            topic: Arc::clone(&batch.topic),
        }
    }
}

impl Held {
    /// Records a batch with `target` that stays waiting.
    fn hold(&mut self, target: SendTarget) {
        match target {
            SendTarget::Partition(partition_id) => {
                let _: bool = self.partitions.insert(partition_id);
            }
            SendTarget::Keyed {
                partition_id,
                partitions_count,
            } => {
                let _: bool = self.partitions.insert(partition_id);
                if !self.keyed_counts.contains(&partitions_count) {
                    self.keyed_counts.push(partitions_count);
                }
            }
            SendTarget::Picked {
                partitions_count, ..
            } => {
                if !self.exhausted_counts.contains(&partitions_count) {
                    self.exhausted_counts.push(partitions_count);
                }
            }
            SendTarget::Unknown => {}
        }
    }
}

/// The partition that a batch with `target` can start a write to, given the `writes` in flight
/// to its destination and what earlier batches of it hold back.
fn idle_partition(target: SendTarget, writes: Option<&Writes>, held: &Held) -> Option<u32> {
    let idle = |partition_id: &u32| {
        !held.partitions.contains(partition_id)
            && writes.is_none_or(|writes| !writes.partitions.contains(partition_id))
    };
    match target {
        SendTarget::Unknown => None,
        SendTarget::Partition(partition_id)
        | SendTarget::Picked {
            partition_id,
            partitions_count: 0,
        } => Some(partition_id).filter(idle),
        SendTarget::Keyed {
            partition_id,
            partitions_count,
        } => {
            let in_flight = writes.and_then(|writes| writes.keyed);
            let same_count = in_flight.is_none_or(|(count, _)| count == partitions_count)
                && held
                    .keyed_counts
                    .iter()
                    .all(|count| *count == partitions_count);
            Some(partition_id).filter(|partition_id| same_count && idle(partition_id))
        }
        SendTarget::Picked {
            partition_id,
            partitions_count,
        } => {
            if held.exhausted_counts.contains(&partitions_count) {
                return None;
            }
            let first = partition_id % partitions_count;
            (first..partitions_count).chain(0..first).find(idle)
        }
    }
}

/// How a write of a batch with the fixed partition target `first` relates to a later batch of
/// its destination with `later`.
fn behind(first: SendTarget, later: SendTarget) -> Behind {
    if later == first {
        return Behind::Joins;
    }
    match (first, later) {
        (_, SendTarget::Unknown | SendTarget::Picked { .. }) => Behind::Stops,
        (
            SendTarget::Keyed {
                partitions_count, ..
            },
            SendTarget::Keyed {
                partitions_count: other,
                ..
            },
        ) if other != partitions_count => Behind::Stops,
        _ if fixed_partition(later) == fixed_partition(first) => Behind::Stops,
        _ => Behind::Passes,
    }
}

const fn fixed_partition(target: SendTarget) -> Option<u32> {
    match target {
        SendTarget::Partition(partition_id) | SendTarget::Keyed { partition_id, .. } => {
            Some(partition_id)
        }
        SendTarget::Picked { .. } | SendTarget::Unknown => None,
    }
}

async fn target_of<C: ProducerCoreBackend>(
    core: &C,
    batch: &ShardMessageWithPermit,
) -> Result<SendTarget, IggyError> {
    with_binary_lineage(
        batch.lineage,
        core.target_partition(
            &batch.inner.stream,
            &batch.inner.topic,
            &batch.inner.messages,
            batch.inner.partitioning.clone(),
        ),
    )
    .await
}

/// Writes one batch and reports a failure to the error callback. The byte-budget permits of the
/// batch stay charged until the write returns.
async fn write<C: ProducerCoreBackend>(
    core: &C,
    batch: ShardMessageWithPermit,
    partition_id: Option<u32>,
    err_sender: &flume::Sender<ErrorCtx>,
) {
    let ShardMessage {
        stream,
        topic,
        messages,
        partitioning,
    } = batch.inner;
    let result = match partition_id {
        Some(partition_id) => {
            with_binary_lineage(
                batch.lineage,
                core.send_to_partition(
                    &stream,
                    &topic,
                    messages,
                    partitioning.clone(),
                    partition_id,
                ),
            )
            .await
        }
        None => {
            with_binary_lineage(
                batch.lineage,
                core.send_internal(&stream, &topic, messages, partitioning.clone()),
            )
            .await
        }
    };
    if let Err(error) = result {
        report_failure(error, stream, topic, partitioning, err_sender).await;
    }
}

async fn report_failure(
    error: IggyError,
    stream: Arc<Identifier>,
    topic: Arc<Identifier>,
    partitioning: Option<Arc<Partitioning>>,
    err_sender: &flume::Sender<ErrorCtx>,
) {
    if let IggyError::ProducerSendFailed {
        failed,
        committed,
        cause,
        stream_name,
        topic_name,
        ..
    } = &error
    {
        let ctx = ErrorCtx {
            cause: cause.to_owned(),
            stream,
            stream_name: stream_name.to_string(),
            topic,
            topic_name: topic_name.to_string(),
            partitioning,
            messages: failed.clone(),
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
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::super::{Shard, ShardMessage, ShardMessageWithPermit};
    use crate::clients::producer::{ProducerCoreBackend, SendTarget, no_confirmations};
    use crate::clients::producer_config::BackgroundConfig;
    use crate::clients::producer_error_callback::ErrorCtx;
    use bytes::Bytes;
    use iggy_common::{
        Identifier, IggyByteSize, IggyDuration, IggyError, IggyMessage, Partitioning,
        PartitioningKind, SendMessagesResponse,
    };
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::{Semaphore, broadcast};
    use tokio::time::{sleep, timeout};

    /// Partition ids name fixed targets, a balanced partitioning names no partition, and no
    /// partitioning picks round-robin over `partitions`. A messages key maps its first byte over
    /// the keyed count, looks up slowly as `slow` and fails as `refused`. A write to a gated
    /// partition of topic 1 waits for a permit.
    #[derive(Debug)]
    struct GatedBackend {
        partitions: u32,
        cursor: AtomicU32,
        keyed_count: AtomicU32,
        asks: AtomicU32,
        gates: HashMap<u32, Arc<Semaphore>>,
        lookup_gate: Semaphore,
        events: Mutex<Vec<String>>,
    }

    impl GatedBackend {
        fn new(partitions: u32, gated: &[u32]) -> Self {
            Self {
                partitions,
                cursor: AtomicU32::new(0),
                keyed_count: AtomicU32::new(partitions),
                asks: AtomicU32::new(0),
                gates: gated
                    .iter()
                    .map(|partition_id| (*partition_id, Arc::new(Semaphore::new(0))))
                    .collect(),
                lookup_gate: Semaphore::new(0),
                events: Mutex::new(Vec::new()),
            }
        }

        fn release(&self, partition_id: u32) {
            self.gates[&partition_id].add_permits(1);
        }

        fn events(&self) -> Vec<String> {
            self.events.lock().unwrap().clone()
        }

        fn record(&self, event: &str, lane: &str, messages: &[IggyMessage]) {
            let payloads: String = messages
                .iter()
                .map(|message| String::from_utf8_lossy(&message.payload).into_owned())
                .collect();
            self.events
                .lock()
                .unwrap()
                .push(format!("{event} {lane} {payloads}"));
        }
    }

    impl ProducerCoreBackend for GatedBackend {
        async fn send_internal(
            &self,
            _stream: &Identifier,
            _topic: &Identifier,
            msgs: Vec<IggyMessage>,
            _partitioning: Option<Arc<Partitioning>>,
        ) -> Result<SendMessagesResponse, IggyError> {
            self.record("start", "alone", &msgs);
            sleep(Duration::from_millis(20)).await;
            self.record("end", "alone", &msgs);
            Ok(no_confirmations())
        }

        async fn target_partition(
            &self,
            _stream: &Identifier,
            _topic: &Identifier,
            _msgs: &[IggyMessage],
            partitioning: Option<Arc<Partitioning>>,
        ) -> Result<SendTarget, IggyError> {
            self.asks.fetch_add(1, Ordering::SeqCst);
            let Some(partitioning) = partitioning.as_deref() else {
                return Ok(SendTarget::Picked {
                    partition_id: self.cursor.fetch_add(1, Ordering::SeqCst) % self.partitions,
                    partitions_count: self.partitions,
                });
            };
            match partitioning.kind {
                PartitioningKind::PartitionId => {
                    let bytes = partitioning.value[..4].try_into().unwrap();
                    Ok(SendTarget::Partition(u32::from_le_bytes(bytes)))
                }
                PartitioningKind::MessagesKey => {
                    match partitioning.value.as_slice() {
                        b"slow" => self.lookup_gate.acquire().await.unwrap().forget(),
                        b"refused" => {
                            return Err(IggyError::ProducerSendFailed {
                                cause: Box::new(IggyError::InvalidCommand),
                                failed: Arc::new(Vec::new()),
                                uncertain: 0,
                                committed: Arc::new(Vec::new()),
                                stream_name: "stream".into(),
                                topic_name: "topic".into(),
                            });
                        }
                        _ => {}
                    }
                    let count = self.keyed_count.load(Ordering::SeqCst);
                    Ok(SendTarget::Keyed {
                        partition_id: u32::from(partitioning.value[0]) % count,
                        partitions_count: count,
                    })
                }
                PartitioningKind::Balanced => Ok(SendTarget::Unknown),
            }
        }

        async fn send_to_partition(
            &self,
            _stream: &Identifier,
            topic: &Identifier,
            msgs: Vec<IggyMessage>,
            _partitioning: Option<Arc<Partitioning>>,
            partition_id: u32,
        ) -> Result<SendMessagesResponse, IggyError> {
            let first_topic = *topic == Identifier::numeric(1).unwrap();
            let lane = if first_topic {
                format!("p{partition_id}")
            } else {
                format!("t{topic}p{partition_id}")
            };
            self.record("start", &lane, &msgs);
            if first_topic && let Some(gate) = self.gates.get(&partition_id) {
                gate.acquire().await.unwrap().forget();
            }
            self.record("end", &lane, &msgs);
            Ok(no_confirmations())
        }
    }

    /// A worker that routes every send on its own, with lane merges up to `merge_bytes`.
    fn worker(backend: &Arc<GatedBackend>, merge_bytes: usize) -> (Shard, broadcast::Sender<()>) {
        let (shard, stop_tx, _) = reporting_worker(backend, merge_bytes);
        (shard, stop_tx)
    }

    /// A [`worker`] that hands its failed batches to the returned receiver.
    fn reporting_worker(
        backend: &Arc<GatedBackend>,
        merge_bytes: usize,
    ) -> (Shard, broadcast::Sender<()>, flume::Receiver<ErrorCtx>) {
        let config = BackgroundConfig::builder()
            .batch_length(1)
            .batch_size(merge_bytes)
            .linger_time(IggyDuration::new_from_secs(60))
            .max_buffer_size(IggyByteSize::from(0))
            .max_in_flight(0)
            .build();
        let (stop_tx, stop_rx) = broadcast::channel(1);
        let (failures, failed) = flume::unbounded();
        let shard = Shard::new(
            backend.clone(),
            Arc::new(config),
            Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
            failures,
            stop_rx,
        );
        (shard, stop_tx, failed)
    }

    async fn send(shard: &Shard, payload: &'static str, partitioning: Option<Partitioning>) {
        send_to(shard, 1, payload, partitioning).await;
    }

    async fn send_to(
        shard: &Shard,
        topic: u32,
        payload: &'static str,
        partitioning: Option<Partitioning>,
    ) {
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(payload.as_bytes()))
            .build()
            .unwrap();
        let batch = ShardMessage {
            stream: Arc::new(Identifier::numeric(1).unwrap()),
            topic: Arc::new(Identifier::numeric(topic).unwrap()),
            messages: vec![message],
            partitioning: partitioning.map(Arc::new),
        };
        shard
            .send(ShardMessageWithPermit::new(batch, None))
            .await
            .unwrap();
    }

    fn key(key: &str) -> Partitioning {
        Partitioning::messages_key_str(key).unwrap()
    }

    async fn wait_for(backend: &GatedBackend, event: &str) {
        timeout(Duration::from_secs(2), async {
            while !backend.events().iter().any(|seen| seen == event) {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no `{event}` in {:?}", backend.events()));
    }

    async fn stop(shard: Shard, stop_tx: &broadcast::Sender<()>) {
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();
    }

    #[tokio::test]
    async fn given_an_unanswered_partition_when_another_partition_has_a_batch_should_write_it() {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send(&shard, "b", Some(Partitioning::partition_id(1))).await;
        wait_for(&backend, "end p1 b").await;

        assert_eq!(backend.events(), ["start p0 a", "start p1 b", "end p1 b"]);
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();
    }

    #[tokio::test]
    async fn given_an_unanswered_partition_when_more_batches_wait_for_it_should_write_them_in_order()
     {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        for payload in ["a", "b", "c"] {
            send(&shard, payload, Some(Partitioning::partition_id(0))).await;
        }
        wait_for(&backend, "start p0 a").await;
        sleep(Duration::from_millis(20)).await;
        assert_eq!(backend.events(), ["start p0 a"]);
        for _ in 0..3 {
            backend.release(0);
        }
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();

        assert_eq!(
            backend.events(),
            [
                "start p0 a",
                "end p0 a",
                "start p0 b",
                "end p0 b",
                "start p0 c",
                "end p0 c"
            ]
        );
    }

    #[tokio::test]
    async fn given_batches_waiting_for_a_partition_when_its_write_returns_should_merge_them() {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 1024 * 1024);

        for payload in ["a", "b", "c"] {
            send(&shard, payload, Some(Partitioning::partition_id(0))).await;
        }
        wait_for(&backend, "start p0 a").await;
        backend.release(0);
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();

        assert_eq!(
            backend.events(),
            ["start p0 a", "end p0 a", "start p0 bc", "end p0 bc"]
        );
    }

    #[tokio::test]
    async fn given_a_picked_partition_with_a_write_in_flight_when_a_batch_has_no_partition_should_pick_another()
     {
        let backend = Arc::new(GatedBackend::new(3, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        for payload in ["a", "b", "c", "d"] {
            send(&shard, payload, None).await;
            sleep(Duration::from_millis(10)).await;
        }
        wait_for(&backend, "end p1 d").await;

        let events = backend.events();
        assert_eq!(
            events.iter().filter(|event| event.contains("p0")).count(),
            1,
            "{events:?}"
        );
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();
    }

    #[tokio::test]
    async fn given_a_batch_without_a_known_partition_when_writes_are_in_flight_should_write_it_alone()
     {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send(&shard, "u", Some(Partitioning::balanced())).await;
        send(&shard, "b", Some(Partitioning::partition_id(1))).await;
        wait_for(&backend, "start p0 a").await;
        sleep(Duration::from_millis(20)).await;
        assert_eq!(backend.events(), ["start p0 a"]);
        backend.release(0);
        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();

        assert_eq!(
            backend.events(),
            [
                "start p0 a",
                "end p0 a",
                "start alone u",
                "end alone u",
                "start p1 b",
                "end p1 b"
            ]
        );
    }

    #[tokio::test]
    async fn given_explicit_batches_around_a_balanced_batch_of_one_partition_when_it_frees_should_write_them_in_order()
     {
        let backend = Arc::new(GatedBackend::new(1, &[0]));
        let (shard, stop_tx) = worker(&backend, 1024 * 1024);

        send(&shard, "z", Some(Partitioning::partition_id(0))).await;
        wait_for(&backend, "start p0 z").await;
        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send(&shard, "b", None).await;
        send(&shard, "c", Some(Partitioning::partition_id(0))).await;
        sleep(Duration::from_millis(20)).await;
        for _ in 0..4 {
            backend.release(0);
        }
        stop(shard, &stop_tx).await;

        assert_eq!(
            backend.events(),
            [
                "start p0 z",
                "end p0 z",
                "start p0 a",
                "end p0 a",
                "start p0 b",
                "end p0 b",
                "start p0 c",
                "end p0 c"
            ]
        );
    }

    #[tokio::test]
    async fn given_an_unanswered_partition_of_one_topic_when_that_partition_of_another_topic_has_a_batch_should_write_it()
     {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send_to(&shard, 2, "b", Some(Partitioning::partition_id(0))).await;
        wait_for(&backend, "end t2p0 b").await;

        assert_eq!(
            backend.events(),
            ["start p0 a", "start t2p0 b", "end t2p0 b"]
        );
        backend.release(0);
        stop(shard, &stop_tx).await;
    }

    #[tokio::test]
    async fn given_a_slow_target_lookup_when_a_write_ends_should_start_the_batch_behind_it() {
        let backend = Arc::new(GatedBackend::new(2, &[0]));
        let (shard, stop_tx) = worker(&backend, 0);

        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send(&shard, "b", Some(Partitioning::partition_id(0))).await;
        wait_for(&backend, "start p0 a").await;
        send(&shard, "k", Some(key("slow"))).await;
        sleep(Duration::from_millis(20)).await;
        backend.release(0);
        wait_for(&backend, "start p0 b").await;

        backend.release(0);
        backend.lookup_gate.add_permits(1);
        stop(shard, &stop_tx).await;
        assert_eq!(backend.events().last().unwrap(), "end p1 k");
    }

    #[tokio::test]
    async fn given_every_partition_busy_when_balanced_batches_wait_should_ask_for_each_target_once()
    {
        let backend = Arc::new(GatedBackend::new(2, &[0, 1]));
        let (shard, stop_tx) = worker(&backend, 0);

        for payload in ["a", "b", "c", "d"] {
            send(&shard, payload, None).await;
        }
        wait_for(&backend, "start p1 b").await;
        sleep(Duration::from_millis(20)).await;
        assert_eq!(backend.asks.load(Ordering::SeqCst), 4);
        for _ in 0..4 {
            backend.release(0);
            backend.release(1);
        }
        stop(shard, &stop_tx).await;

        assert_eq!(backend.asks.load(Ordering::SeqCst), 4);
        assert_eq!(
            backend
                .events()
                .iter()
                .filter(|event| event.starts_with("end"))
                .count(),
            4
        );
    }

    #[tokio::test]
    async fn given_a_balanced_batch_without_an_idle_partition_when_a_balanced_batch_of_another_topic_follows_should_write_it()
     {
        let backend = Arc::new(GatedBackend::new(2, &[0, 1]));
        let (shard, stop_tx) = worker(&backend, 0);

        send(&shard, "a", Some(Partitioning::partition_id(0))).await;
        send(&shard, "b", Some(Partitioning::partition_id(1))).await;
        send(&shard, "x", None).await;
        send_to(&shard, 2, "y", None).await;
        timeout(Duration::from_secs(2), async {
            while !backend
                .events()
                .iter()
                .any(|event| event.starts_with("end t2") && event.ends_with(" y"))
            {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("y is not written: {:?}", backend.events()));

        assert!(!backend.events().iter().any(|event| event.ends_with(" x")));
        for _ in 0..2 {
            backend.release(0);
            backend.release(1);
        }
        stop(shard, &stop_tx).await;
    }

    #[tokio::test]
    async fn given_a_keyed_write_in_flight_when_the_partition_count_changes_should_keep_the_order_of_the_key()
     {
        let backend = Arc::new(GatedBackend::new(4, &[0]));
        backend.keyed_count.store(2, Ordering::SeqCst);
        let (shard, stop_tx) = worker(&backend, 0);

        // The key `b` maps to partition 0 of 2 and to partition 2 of 4.
        send(&shard, "x", Some(key("b"))).await;
        wait_for(&backend, "start p0 x").await;
        backend.keyed_count.store(4, Ordering::SeqCst);
        send(&shard, "y", Some(key("b"))).await;
        sleep(Duration::from_millis(20)).await;
        assert_eq!(backend.events(), ["start p0 x"]);
        backend.release(0);
        stop(shard, &stop_tx).await;

        assert_eq!(
            backend.events(),
            ["start p0 x", "end p0 x", "start p2 y", "end p2 y"]
        );
    }

    #[tokio::test]
    async fn given_a_batch_whose_target_lookup_fails_when_it_is_routed_should_report_it_without_a_write()
     {
        let backend = Arc::new(GatedBackend::new(2, &[]));
        let (shard, stop_tx, failed) = reporting_worker(&backend, 0);

        send(&shard, "r", Some(key("refused"))).await;
        send(&shard, "a", Some(Partitioning::partition_id(1))).await;
        let failure = timeout(Duration::from_secs(2), failed.recv_async())
            .await
            .unwrap()
            .unwrap();
        stop(shard, &stop_tx).await;

        assert_eq!(*failure.cause, IggyError::InvalidCommand);
        assert_eq!(failure.messages.len(), 1);
        assert_eq!(failure.messages[0].payload, Bytes::from_static(b"r"));
        assert_eq!(backend.events(), ["start p1 a", "end p1 a"]);
    }
}
