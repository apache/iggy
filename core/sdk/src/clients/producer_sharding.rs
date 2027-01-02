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

use std::future::pending;
use std::hash::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use iggy_common::{BinaryOperationLineage, SendTransforms, binary_operation_lineage};
use iggy_common::{Identifier, IggyByteSize, IggyError, IggyMessage, Partitioning, Sizeable};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error};

use crate::clients::producer::ProducerCoreBackend;
use crate::clients::producer_config::BackgroundConfig;
use crate::clients::producer_error_callback::ErrorCtx;
use lanes::PartitionLanes;

mod lanes;

/// How many sends a worker queues, and how many routed batches wait for their write before it
/// takes more.
pub(super) const QUEUE_CAPACITY: usize = 256;

/// A strategy for distributing messages across shards.
///
/// Implementors of this trait define how to choose a shard for a given batch of messages.
/// This allows customizing message routing based on message content, stream/topic identifiers,
/// or round-robin load balancing.
///
/// A topic can be named by number and by name. While batches of it wait under one of these,
/// [`pick_shard`](Self::pick_shard) gets the identifiers of those batches for the later ones too,
/// so a strategy that maps a topic to one shard keeps its order.
///
/// [`pick_shard`](Self::pick_shard) must return an index smaller than `num_shards`. The dispatcher
/// normalizes a configured shard count of zero to one, so `num_shards` passed here is never zero.
/// Returning an out-of-range index makes dispatch panic when it indexes the shard list.
pub trait Sharding: Send + Sync + std::fmt::Debug + 'static {
    /// Chooses the zero-based shard index for one batch.
    fn pick_shard(
        &self,
        num_shards: usize,
        messages: &[IggyMessage],
        stream: &Identifier,
        topic: &Identifier,
    ) -> usize;
}

/// A simple round-robin sharding strategy.
/// Distributes messages evenly across all shards by incrementing an atomic counter.
///
/// **WARNING**: This strategy does NOT preserve message ordering across shards.
/// Messages to the same stream/topic may be processed out of order.
/// Use `OrderedSharding` if message ordering is required.
#[derive(Default, Debug)]
pub struct BalancedSharding {
    counter: AtomicUsize,
}

impl Sharding for BalancedSharding {
    fn pick_shard(
        &self,
        num_shards: usize,
        _: &[IggyMessage],
        _: &Identifier,
        _: &Identifier,
    ) -> usize {
        self.counter.fetch_add(1, Ordering::Relaxed) % num_shards
    }
}

/// A sharding strategy that preserves message ordering by routing all messages
/// for the same stream/topic combination to the same shard.
///
/// This ensures that messages sent to the same destination are processed
/// in the order they were dispatched, even when using multiple shards.
#[derive(Default, Debug)]
pub struct OrderedSharding;

impl Sharding for OrderedSharding {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the hash only picks a shard, and the low bits that a 32-bit target keeps spread \
                  the destinations as well"
    )]
    fn pick_shard(
        &self,
        num_shards: usize,
        _: &[IggyMessage],
        stream: &Identifier,
        topic: &Identifier,
    ) -> usize {
        let mut hasher = DefaultHasher::new();
        stream.hash(&mut hasher);
        topic.hash(&mut hasher);
        (hasher.finish() as usize) % num_shards
    }
}

/// One producer send after the dispatcher has selected its destination metadata.
///
/// A sharding strategy sees the messages, stream, and topic before this value is queued. The
/// optional partitioning value overrides the producer's configured partitioning for this send.
#[derive(Debug)]
pub struct ShardMessage {
    /// Target stream.
    pub stream: Arc<Identifier>,
    /// Target topic.
    pub topic: Arc<Identifier>,
    /// Messages carried by this send.
    pub messages: Vec<IggyMessage>,
    /// Per-send partitioning override, or `None` to use the producer configuration.
    pub partitioning: Option<Arc<Partitioning>>,
}

impl Sizeable for ShardMessage {
    fn get_size_bytes(&self) -> IggyByteSize {
        let mut total = IggyByteSize::new(0);
        total += self.stream.get_size_bytes();
        total += self.topic.get_size_bytes();
        if let Some(partitioning) = &self.partitioning {
            total += partitioning.get_size_bytes();
        }
        for message in &self.messages {
            total += message.get_size_bytes();
        }
        total
    }
}

/// A stream and a topic, as a caller names them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Destination {
    pub(crate) stream: Arc<Identifier>,
    pub(crate) topic: Arc<Identifier>,
    /// Distinguishes a detached topic order from an earlier shared order that still holds
    /// batches under the same spelling.
    pub(crate) generation: u64,
}

impl Destination {
    /// An identifier read by serde lost its `length`, which makes it unequal to the one that was
    /// written, so both get the length of their value.
    pub(crate) fn new(stream: Arc<Identifier>, topic: Arc<Identifier>) -> Self {
        Self {
            stream: with_length(stream),
            topic: with_length(topic),
            generation: 0,
        }
    }
}

/// Batches of one spelling share this handle. Other spellings share only the ordering key, so a
/// rename can wait for just the batches that used the old name.
#[derive(Debug)]
pub(crate) struct BatchOrder {
    pub(crate) key: Arc<Destination>,
    drained: OnceLock<watch::Sender<()>>,
}

impl BatchOrder {
    pub(crate) const fn new(key: Arc<Destination>) -> Self {
        Self {
            key,
            drained: OnceLock::new(),
        }
    }

    pub(crate) fn drained(&self) -> watch::Receiver<()> {
        self.drained
            .get_or_init(|| watch::Sender::new(()))
            .subscribe()
    }
}

fn with_length(identifier: Arc<Identifier>) -> Arc<Identifier> {
    match u8::try_from(identifier.value.len()) {
        Ok(length) if length != identifier.length => Arc::new(Identifier {
            kind: identifier.kind,
            length,
            value: identifier.value.clone(),
        }),
        _ => identifier,
    }
}

/// A [`ShardMessage`] together with its charge against the dispatcher's byte budget.
///
/// The optional permit is acquired before the message enters a shard queue and remains owned by
/// this value until the worker finishes the write or drops the message. Keeping permits from merged
/// messages separate avoids the `u32` permit-count limit in Tokio's semaphore API.
pub struct ShardMessageWithPermit {
    /// Routed send and destination metadata.
    pub inner: ShardMessage,
    /// Keeps this spelling active until the worker finishes the batch.
    topic_order: Arc<BatchOrder>,
    /// What an earlier write did to the messages, `None` before the first.
    transforms: Option<SendTransforms>,
    /// How many writes of the batch found their partition gone.
    reroutes: usize,
    /// The error of the last such write.
    missing: Option<IggyError>,
    size_bytes: u64,
    lineage: Option<BinaryOperationLineage>,
    bytes_permit: Option<OwnedSemaphorePermit>,
    merged_bytes_permits: Vec<OwnedSemaphorePermit>,
}

impl ShardMessageWithPermit {
    /// Wraps `msg` with its previously acquired byte-budget permit.
    ///
    /// `bytes_permit` is `None` when the dispatcher's byte budget is unbounded.
    ///
    /// The batch keeps its order with the batches that name the stream and the topic as `msg`
    /// does.
    #[must_use]
    pub fn new(msg: ShardMessage, bytes_permit: Option<OwnedSemaphorePermit>) -> Self {
        let topic_order = Arc::new(Destination::new(
            Arc::clone(&msg.stream),
            Arc::clone(&msg.topic),
        ));
        Self::in_order_of(Arc::new(BatchOrder::new(topic_order)), msg, bytes_permit)
    }

    /// [`Self::new`] for a batch that keeps its order with the batches of `topic_order`.
    pub(crate) fn in_order_of(
        topic_order: Arc<BatchOrder>,
        msg: ShardMessage,
        bytes_permit: Option<OwnedSemaphorePermit>,
    ) -> Self {
        let size_bytes = msg.get_size_bytes().as_bytes_u64();
        Self {
            inner: msg,
            topic_order,
            transforms: None,
            reroutes: 0,
            missing: None,
            size_bytes,
            lineage: binary_operation_lineage(),
            bytes_permit,
            merged_bytes_permits: Vec::new(),
        }
    }

    /// Whether one request can carry both batches, whatever their size.
    fn shares_request_with(&self, next: &Self) -> bool {
        self.lineage == next.lineage
            && self.transforms == next.transforms
            && self.topic_order.key == next.topic_order.key
            && Shard::same_destination(&self.inner, &next.inner)
    }

    /// Whether `next` can join this batch, which one permit count has to cover.
    fn merges_with(&self, next: &Self) -> bool {
        self.shares_request_with(next)
            && self
                .size_bytes
                .checked_add(next.size_bytes)
                .is_some_and(|size_bytes| u32::try_from(size_bytes).is_ok())
    }

    fn merge(&mut self, other: Self) {
        self.inner.messages.extend(other.inner.messages);
        self.size_bytes += other.size_bytes;
        // Tokio stores a merged permit count in a u32, so retain permits separately to avoid
        // overflowing when the buffer budget exceeds u32::MAX.
        self.merged_bytes_permits.extend(other.bytes_permit);
        self.merged_bytes_permits.extend(other.merged_bytes_permits);
    }
}

/// Represents one background worker of a
/// [`ProducerDispatcher`](crate::clients::producer_dispatcher::ProducerDispatcher),
/// together with the channel (queue) that feeds it.
///
/// Each shard owns a task that buffers sends routed to it, merges adjacent sends that share a
/// destination, and writes them through [`ProducerCoreBackend::send_internal`].
///
/// The task asks [`ProducerCoreBackend::target_partition`] for the partition of each merged
/// batch, and goes on with its other sources while the backend looks it up. The batches of a
/// topic keep their order meanwhile, and the other topics do not wait for them. The task writes
/// one batch at a time per partition of a topic and different partitions concurrently, so a
/// partition that answers late holds up only its own batches. The batches that wait for a
/// partition are merged into one write of up to [`batch_size`](BackgroundConfig::batch_size)
/// bytes when they share a destination. A batch without a known partition is written alone in its
/// topic, and a batch whose lookup fails is reported to the error callback without a write.
///
/// When the partition of a write is gone, the task asks
/// [`ProducerCoreBackend::retarget_partition`] for another one. The batches of the topic that did
/// not start yet wait for the answer, so a later batch for the new partition does not pass the
/// batch that moves there. A write that is already in flight goes on.
///
/// Once the retries ended, a partition that refuses a write or leaves its outcome unknown gets no
/// other one from the task. The batches that wait for it go to the error callback, and the ones
/// that can go to any partition go to the others. A batch without a known partition is still
/// written.
///
/// The dispatcher enqueues a batch by sending it on that channel, which returns once the batch is
/// queued. Shards are created and owned by the dispatcher, so they are rarely handled directly.
///
/// # Worker loop
///
/// The task selects over four sources:
///
/// - **An enqueued send**, while fewer than 256 batches wait for their write.
///   [`ShardMessageWithPermit`]s are appended to the buffer, which is flushed once it reaches [`batch_length`](BackgroundConfig::batch_length) queued sends or
///   [`batch_size`](BackgroundConfig::batch_size) reported bytes. Either threshold is disabled when
///   configured as `0`.
/// - **The linger deadline.** Armed when a send enters an empty buffer and due
///   [`linger_time`](BackgroundConfig::linger_time) later, it flushes the buffer whether or not
///   either batching threshold was reached. An empty buffer arms nothing, so an idle shard does not
///   wake up.
/// - **A finished target lookup or write.** Queues the batch whose partition is now known, or
///   starts the batches that waited for the partition of the write.
/// - **The stop broadcast** sent by the dispatcher on shutdown. Marks the shard closed
///   so later sends fail with [`IggyError::ProducerClosed`], drains what is still
///   queued, flushes once, waits for every write, then ends the loop. A send that races the
///   stop signal can be queued after that drain and is lost without an error.
///   Dropping the [`ProducerDispatcher`] instead of awaiting shutdown still flushes what the
///   shard already buffered before the worker stops, without waiting for those writes in the
///   caller.
///
/// [`ProducerDispatcher`]: crate::clients::producer_dispatcher::ProducerDispatcher
pub struct Shard {
    tx: flume::Sender<ShardMessageWithPermit>,
    closed: Arc<AtomicBool>,
    pub(crate) handle: JoinHandle<()>,
}

impl Shard {
    /// Spawns the worker task described in the [`Shard`] type documentation.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the buffer collects sends across the turns of the worker loop, so it lives \
                  until the loop ends"
    )]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "dispatch refuses a batch whose size does not fit a u32 before it queues the batch"
    )]
    pub fn new(
        core: Arc<impl ProducerCoreBackend>,
        config: Arc<BackgroundConfig>,
        slots_permit: Arc<Semaphore>,
        err_sender: flume::Sender<ErrorCtx>,
        mut stop_rx: broadcast::Receiver<()>,
    ) -> Self {
        let (tx, rx) = flume::bounded::<ShardMessageWithPermit>(QUEUE_CAPACITY);
        let closed = Arc::new(AtomicBool::new(false));

        let closed_clone = closed.clone();
        let handle = tokio::spawn(async move {
            let deadlines = core.write_deadline_updates();
            let mut ending = pin!(async move {
                if let Some(mut updates) = deadlines
                    && updates.wait_for(Option::is_some).await.is_ok()
                {
                    return;
                }
                pending::<()>().await;
            });
            let mut draining = false;
            let mut lanes = PartitionLanes::new(
                core,
                slots_permit,
                err_sender,
                u64::try_from(config.batch_size).unwrap_or(u64::MAX),
            );
            let mut buffer = Vec::new();
            let mut buffer_bytes = 0;
            // Armed by the first send buffered after a flush and polled only while the buffer is
            // non-empty, so an idle shard never wakes up and a zero linger cannot spin.
            let mut linger_deadline = tokio::time::Instant::now();

            loop {
                tokio::select! {
                    maybe_msg = rx.recv_async(), if lanes.queued() < QUEUE_CAPACITY => {
                        if let Ok(msg) = maybe_msg {
                            if buffer.is_empty() {
                                linger_deadline = tokio::time::Instant::now() + config.linger_time.get_duration();
                            }
                            buffer_bytes += msg.size_bytes as usize;
                            buffer.push(msg);
                            debug!(
                                buffer_len = buffer.len(),
                                buffer_bytes,
                                "Added message to buffer"
                            );

                            let exceed_batch_len = config.batch_length != 0 && buffer.len() >= config.batch_length;
                            let exceed_batch_size = config.batch_size != 0 && buffer_bytes >= config.batch_size;

                            if draining || exceed_batch_len || exceed_batch_size {
                                debug!(
                                    exceed_batch_len,
                                    exceed_batch_size,
                                    "Flushing buffer (trigger: batch_len={}, batch_size={})",
                                    exceed_batch_len,
                                    exceed_batch_size,
                                );

                                lanes.route(Self::merge_batches(&mut buffer));
                                buffer_bytes = 0;
                            }
                        } else {
                            lanes.route(Self::merge_batches(&mut buffer));
                            lanes.finish().await;
                            break;
                        }
                    }
                    () = &mut ending, if !draining => {
                        draining = true;
                        lanes.route(Self::merge_batches(&mut buffer));
                        buffer_bytes = 0;
                    }
                    () = tokio::time::sleep_until(linger_deadline), if !buffer.is_empty() => {
                        lanes.route(Self::merge_batches(&mut buffer));
                        buffer_bytes = 0;
                    }
                    Some(event) = lanes.next_event(), if lanes.pending() => {
                        lanes.handle(event).await;
                    }
                    _ = stop_rx.recv() => {
                        closed_clone.store(true, Ordering::Release);
                        while let Ok(msg) = rx.try_recv() {
                            buffer.push(msg);
                        }
                        lanes.route(Self::merge_batches(&mut buffer));
                        lanes.finish().await;
                        break;
                    }
                }
            }
        });

        Self { tx, closed, handle }
    }

    /// Drains the buffer and combines adjacent messages with the same destination.
    fn merge_batches(buffer: &mut Vec<ShardMessageWithPermit>) -> Vec<ShardMessageWithPermit> {
        let mut merged_batches: Vec<ShardMessageWithPermit> = Vec::with_capacity(buffer.len());
        for message in buffer.drain(..) {
            if let Some(last) = merged_batches.last_mut()
                && last.merges_with(&message)
            {
                last.merge(message);
                continue;
            }
            merged_batches.push(message);
        }
        merged_batches
    }

    /// Queues one [`ShardMessageWithPermit`] on this worker.
    ///
    /// Returns [`IggyError::ProducerClosed`] after graceful shutdown has closed the shard, or
    /// [`IggyError::BackgroundSendError`] if its worker channel is disconnected.
    pub(crate) async fn send(&self, message: ShardMessageWithPermit) -> Result<(), IggyError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(IggyError::ProducerClosed);
        }

        self.tx.send_async(message).await.map_err(|e| {
            error!("Failed to send_async: {e}");
            IggyError::BackgroundSendError
        })
    }

    fn same_destination(first: &ShardMessage, second: &ShardMessage) -> bool {
        first.stream == second.stream
            && first.topic == second.topic
            && first.partitioning == second.partitioning
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::significant_drop_tightening,
    reason = "test code discards the results that it does not assert on and holds guards until its last check"
)]
mod tests {
    use super::*;
    use crate::clients::producer::{MockProducerCoreBackend, no_confirmations};
    use bytes::Bytes;
    use iggy_common::IggyDuration;
    use std::time::Duration;
    use tokio::time::sleep;

    fn dummy_identifier() -> Arc<Identifier> {
        Arc::new(Identifier::numeric(1).unwrap())
    }

    fn dummy_message(size: usize) -> IggyMessage {
        IggyMessage::builder()
            .payload(Bytes::from(vec![0u8; size]))
            .build()
            .unwrap()
    }

    async fn charged_batch(
        budget: &Arc<Semaphore>,
        stream: Arc<Identifier>,
        topic: Arc<Identifier>,
        payload_size: usize,
    ) -> ShardMessageWithPermit {
        let message = ShardMessage {
            stream,
            topic,
            messages: vec![dummy_message(payload_size)],
            partitioning: None,
        };
        let permit = budget
            .clone()
            .acquire_many_owned(message.get_size_bytes().as_bytes_u32())
            .await
            .unwrap();
        ShardMessageWithPermit::new(message, Some(permit))
    }

    #[tokio::test]
    async fn given_adjacent_batches_when_the_topic_order_changes_should_keep_both_batches() {
        let budget = Arc::new(Semaphore::new(10_000));
        let first = charged_batch(&budget, dummy_identifier(), dummy_identifier(), 10).await;
        let mut next = charged_batch(&budget, dummy_identifier(), dummy_identifier(), 10).await;
        Arc::make_mut(&mut Arc::get_mut(&mut next.topic_order).unwrap().key).generation = 1;
        let batches = Shard::merge_batches(&mut vec![first, next]);
        assert_eq!(batches.len(), 2);
    }

    #[tokio::test]
    async fn test_merge_batches_keeps_permits_of_merged_batches_charged() {
        let budget = Arc::new(Semaphore::new(10_000));
        let stream = dummy_identifier();
        let topic = dummy_identifier();

        let mut buffer = Vec::new();
        for _ in 0..3 {
            buffer.push(charged_batch(&budget, stream.clone(), topic.clone(), 10).await);
        }
        let charged = 10_000 - budget.available_permits();
        let merged = Shard::merge_batches(&mut buffer);

        assert!(buffer.is_empty());
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].inner.messages.len(), 3);
        assert_eq!(budget.available_permits(), 10_000 - charged);

        drop(merged);
        assert_eq!(budget.available_permits(), 10_000);
    }

    #[cfg(target_pointer_width = "64")]
    #[tokio::test]
    async fn test_merge_batches_keeps_more_than_u32_max_permits_charged() {
        let budget_size = u32::MAX as usize + 1;
        let budget = Arc::new(Semaphore::new(budget_size));
        let stream = dummy_identifier();
        let topic = dummy_identifier();
        let first_permit = budget.clone().acquire_many_owned(u32::MAX).await.unwrap();
        let second_permit = budget.clone().acquire_owned().await.unwrap();
        let mut buffer = vec![
            ShardMessageWithPermit::new(
                ShardMessage {
                    stream: stream.clone(),
                    topic: topic.clone(),
                    messages: vec![dummy_message(1)],
                    partitioning: None,
                },
                Some(first_permit),
            ),
            ShardMessageWithPermit::new(
                ShardMessage {
                    stream,
                    topic,
                    messages: vec![dummy_message(1)],
                    partitioning: None,
                },
                Some(second_permit),
            ),
        ];

        let merged = Shard::merge_batches(&mut buffer);

        assert_eq!(merged.len(), 1);
        assert_eq!(budget.available_permits(), 0);
        drop(merged);
        assert_eq!(budget.available_permits(), budget_size);
    }

    #[test]
    fn test_merge_batches_splits_batches_above_u32_max_bytes() {
        let stream = dummy_identifier();
        let topic = dummy_identifier();
        let mut first = ShardMessageWithPermit::new(
            ShardMessage {
                stream: stream.clone(),
                topic: topic.clone(),
                messages: vec![dummy_message(1)],
                partitioning: None,
            },
            None,
        );
        first.size_bytes = u64::from(u32::MAX);
        let mut second = ShardMessageWithPermit::new(
            ShardMessage {
                stream,
                topic,
                messages: vec![dummy_message(1)],
                partitioning: None,
            },
            None,
        );
        second.size_bytes = 1;
        let mut buffer = vec![first, second];

        let merged = Shard::merge_batches(&mut buffer);

        assert_eq!(merged.len(), 2);
    }

    #[tokio::test]
    async fn test_shard_keeps_budget_charged_until_merged_batch_is_written() {
        const BUDGET: usize = 10_000;

        let (write_started_tx, write_started_rx) = flume::unbounded::<()>();
        let (release_write_tx, release_write_rx) = flume::unbounded::<()>();

        let mut mock = MockProducerCoreBackend::sequential();
        mock.expect_send_internal()
            .times(1)
            .returning(move |_, _, _, _| {
                let write_started_tx = write_started_tx.clone();
                let release_write_rx = release_write_rx.clone();
                Box::pin(async move {
                    write_started_tx.send_async(()).await.unwrap();
                    release_write_rx.recv_async().await.unwrap();
                    Ok(no_confirmations())
                })
            });

        let bb = BackgroundConfig::builder()
            .batch_length(3)
            .batch_size(0)
            .linger_time(IggyDuration::new_from_secs(60));
        let config = Arc::new(bb.build());

        let budget = Arc::new(Semaphore::new(BUDGET));
        let slots_permit = Arc::new(Semaphore::new(100));

        let (stop_tx, stop_rx) = broadcast::channel(1);
        let shard = Shard::new(
            Arc::new(mock),
            config,
            slots_permit,
            flume::unbounded().0,
            stop_rx,
        );

        let stream = dummy_identifier();
        let topic = dummy_identifier();
        for _ in 0..3 {
            let batch = charged_batch(&budget, stream.clone(), topic.clone(), 100).await;
            shard.send(batch).await.unwrap();
        }
        let charged = BUDGET - budget.available_permits();
        assert!(charged > 0);

        tokio::time::timeout(Duration::from_secs(1), write_started_rx.recv_async())
            .await
            .expect("the merged write must start")
            .unwrap();
        assert_eq!(
            budget.available_permits(),
            BUDGET - charged,
            "the merged batch must hold every permit it absorbed until the write completes"
        );

        release_write_tx.send_async(()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while budget.available_permits() != BUDGET {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the written batch must give its permits back");

        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_shard_flushes_by_batch_length() {
        let mut mock = MockProducerCoreBackend::sequential();
        mock.expect_send_internal()
            .times(10)
            .returning(|_, _, _, _| Box::pin(async { Ok(no_confirmations()) }));

        let bb = BackgroundConfig::builder()
            .batch_length(10)
            .linger_time(IggyDuration::new_from_secs(1))
            .batch_size(10_000);
        let config = Arc::new(bb.build());

        let permit_bytes = Arc::new(Semaphore::new(100_000));
        let slots_permit = Arc::new(Semaphore::new(100));

        let (_stop_tx, stop_rx) = broadcast::channel(1);
        let shard = Shard::new(
            Arc::new(mock),
            config,
            slots_permit,
            flume::unbounded().0,
            stop_rx,
        );

        for _ in 0..10 {
            let message = ShardMessage {
                stream: dummy_identifier(),
                topic: dummy_identifier(),
                messages: vec![dummy_message(1)],
                partitioning: None,
            };
            let wrapped = ShardMessageWithPermit::new(
                message,
                Some(permit_bytes.clone().acquire_many_owned(1).await.unwrap()),
            );
            shard.send(wrapped).await.unwrap();
        }

        sleep(Duration::from_millis(500)).await;
    }

    #[tokio::test]
    async fn test_shard_flushes_by_batch_size() {
        let mut mock = MockProducerCoreBackend::sequential();
        mock.expect_send_internal()
            .times(1)
            .returning(|_, _, _, _| Box::pin(async { Ok(no_confirmations()) }));

        let bb = BackgroundConfig::builder()
            .batch_length(1000)
            .linger_time(IggyDuration::new_from_secs(1))
            .batch_size(10_000);
        let config = Arc::new(bb.build());

        let permit_bytes = Arc::new(Semaphore::new(10_000));
        let slots_permit = Arc::new(Semaphore::new(100));

        let (_stop_tx, stop_rx) = broadcast::channel(1);
        let shard = Shard::new(
            Arc::new(mock),
            config,
            slots_permit,
            flume::unbounded().0,
            stop_rx,
        );

        let message = ShardMessage {
            stream: dummy_identifier(),
            topic: dummy_identifier(),
            messages: vec![dummy_message(10_000)],
            partitioning: None,
        };
        let wrapped = ShardMessageWithPermit::new(
            message,
            Some(
                permit_bytes
                    .clone()
                    .acquire_many_owned(10_000)
                    .await
                    .unwrap(),
            ),
        );
        shard.send(wrapped).await.unwrap();

        sleep(Duration::from_millis(100)).await;
    }

    #[tokio::test]
    async fn test_shard_flushes_by_timeout() {
        let mut mock = MockProducerCoreBackend::sequential();
        mock.expect_send_internal()
            .times(1)
            .returning(|_, _, _, _| Box::pin(async { Ok(no_confirmations()) }));

        let bb = BackgroundConfig::builder()
            .batch_length(10)
            .linger_time(IggyDuration::new(Duration::from_millis(50)))
            .batch_size(10_000);
        let config = Arc::new(bb.build());

        let permit_bytes = Arc::new(Semaphore::new(10_000));
        let slots_permit = Arc::new(Semaphore::new(100));

        let (_stop_tx, stop_rx) = broadcast::channel(1);
        let shard = Shard::new(
            Arc::new(mock),
            config,
            slots_permit,
            flume::unbounded().0,
            stop_rx,
        );

        let message = ShardMessage {
            stream: dummy_identifier(),
            topic: dummy_identifier(),
            messages: vec![dummy_message(1)],
            partitioning: None,
        };
        let wrapped = ShardMessageWithPermit::new(
            message,
            Some(permit_bytes.clone().acquire_many_owned(1).await.unwrap()),
        );
        shard.send(wrapped).await.unwrap();

        sleep(Duration::from_millis(100)).await;
    }

    #[tokio::test]
    async fn test_shard_flushes_at_once_with_zero_linger() {
        let sends = Arc::new(AtomicUsize::new(0));
        let sends_seen_by_mock = sends.clone();
        let mut mock = MockProducerCoreBackend::sequential();
        mock.expect_send_internal().returning(move |_, _, _, _| {
            sends_seen_by_mock.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(no_confirmations()) })
        });

        let config = Arc::new(
            BackgroundConfig::builder()
                .batch_length(10)
                .batch_size(10_000)
                .linger_time(IggyDuration::from(0))
                .build(),
        );
        let permit_bytes = Arc::new(Semaphore::new(10_000));
        let slots_permit = Arc::new(Semaphore::new(100));

        let (stop_tx, stop_rx) = broadcast::channel(1);
        let shard = Shard::new(
            Arc::new(mock),
            config,
            slots_permit,
            flume::unbounded().0,
            stop_rx,
        );

        let message = ShardMessage {
            stream: dummy_identifier(),
            topic: dummy_identifier(),
            messages: vec![dummy_message(1)],
            partitioning: None,
        };
        let wrapped = ShardMessageWithPermit::new(
            message,
            Some(permit_bytes.clone().acquire_many_owned(1).await.unwrap()),
        );
        shard.send(wrapped).await.unwrap();

        sleep(Duration::from_millis(50)).await;
        assert_eq!(
            sends.load(Ordering::SeqCst),
            1,
            "a zero linger must flush without waiting for a batching threshold"
        );

        stop_tx.send(()).unwrap();
        shard.handle.await.unwrap();
        assert_eq!(
            sends.load(Ordering::SeqCst),
            1,
            "the stop flush must find nothing left"
        );
    }

    #[tokio::test]
    async fn test_shard_forwards_error() {
        let mut mock = MockProducerCoreBackend::sequential();
        let error = IggyError::ProducerSendFailed {
            failed: Arc::new(vec![dummy_message(1)]),
            uncertain: 0,
            committed: Arc::new(Vec::new()),
            cause: Box::new(IggyError::Error),
            stream_name: "orders-europe".into(),
            topic_name: "failed-payments".into(),
        };

        mock.expect_send_internal().returning(move |_, _, _, _| {
            let err = error.clone();
            Box::pin(async move { Err(err) })
        });

        let (err_tx, err_rx) = flume::unbounded();
        let bb = BackgroundConfig::builder();
        let config = Arc::new(bb.build());

        let permit_bytes = Arc::new(Semaphore::new(10_000));
        let slots_permit = Arc::new(Semaphore::new(100));

        let (_stop_tx, stop_rx) = broadcast::channel(1);
        let shard = Shard::new(Arc::new(mock), config, slots_permit, err_tx, stop_rx);

        let message = ShardMessage {
            stream: dummy_identifier(),
            topic: dummy_identifier(),
            messages: vec![dummy_message(1)],
            partitioning: None,
        };
        let wrapped = ShardMessageWithPermit::new(
            message,
            Some(permit_bytes.clone().acquire_many_owned(1).await.unwrap()),
        );
        shard.send(wrapped).await.unwrap();

        let err_ctx = err_rx.recv_async().await.unwrap();
        assert_eq!(err_ctx.cause, Box::new(IggyError::Error));
        assert_eq!(err_ctx.messages.len(), 1);
        assert_eq!(err_ctx.stream_name, "orders-europe");
        assert_eq!(err_ctx.topic_name, "failed-payments");
    }

    #[tokio::test]
    async fn test_shard_send_error_on_closed_channel() {
        let (tx, rx) = flume::bounded::<ShardMessageWithPermit>(1);
        drop(rx);

        let shard = Shard {
            tx,
            closed: Arc::new(AtomicBool::new(false)),
            handle: tokio::spawn(async {}),
        };

        let permit_bytes = Arc::new(Semaphore::new(10_000));

        let message = ShardMessage {
            stream: dummy_identifier(),
            topic: dummy_identifier(),
            messages: vec![dummy_message(1)],
            partitioning: None,
        };
        let wrapped = ShardMessageWithPermit::new(
            message,
            Some(permit_bytes.clone().acquire_many_owned(1).await.unwrap()),
        );

        let result = shard.send(wrapped).await;
        assert!(matches!(result, Err(IggyError::BackgroundSendError)));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_buffered_message_when_stop_and_sender_drop_together_should_write_it() {
        for round in 0..32 {
            let writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let writes_seen = Arc::clone(&writes);
            let mut mock = MockProducerCoreBackend::sequential();
            mock.expect_send_internal().returning(move |_, _, _, _| {
                writes_seen.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(no_confirmations()) })
            });

            let config = Arc::new(
                BackgroundConfig::builder()
                    .batch_length(10)
                    .batch_size(0)
                    .linger_time(IggyDuration::new_from_secs(60))
                    .build(),
            );
            let (stop_tx, stop_rx) = broadcast::channel(1);
            let shard = Shard::new(
                Arc::new(mock),
                config,
                Arc::new(Semaphore::new(100)),
                flume::unbounded().0,
                stop_rx,
            );
            let message = ShardMessage {
                stream: dummy_identifier(),
                topic: dummy_identifier(),
                messages: vec![dummy_message(1)],
                partitioning: None,
            };
            shard
                .send(ShardMessageWithPermit::new(message, None))
                .await
                .unwrap();
            // Let the worker move the message into its linger buffer before closing both channels.
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;

            stop_tx.send(()).unwrap();
            let Shard { tx, handle, .. } = shard;
            drop(tx);
            handle.await.unwrap();

            assert_eq!(
                writes.load(Ordering::SeqCst),
                1,
                "round {round} dropped buffered messages when the sender closed alongside stop"
            );
        }
    }
}
