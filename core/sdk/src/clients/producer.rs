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

use super::ORDERING;
use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::MAX_BATCH_LENGTH;
use crate::clients::client::HeartbeatOwner;
use crate::clients::producer_builder::SendMode;
use crate::clients::producer_config::DirectConfig;
use crate::clients::producer_dispatcher::ProducerDispatcher;
use crate::clients::producer_idempotence::{
    Idempotence, PendingChunk, RESENDS, Sequence, TopicProducer,
};
use crate::driver::operation_deadline;
use crate::http::http_client::track_http_write;
use crate::links::{RETRY_BACKOFF_BASE, RETRY_BACKOFF_MAX, backoff};
use bytes::Bytes;
use iggy_common::{
    BatchProducer, Durability, EncryptorKind, IdKind, Identifier, IggyError, IggyExpiry,
    IggyMessage, MaxTopicSize, Partitioner, Partitioning, PartitioningKind,
    SendMessagesConfirmationResponse, SendMessagesResponse, StreamDetails, TopicDetails,
    with_binary_lineage,
};
use iggy_common::{
    BinarySendPartitioning, Client, MessageClient, SendTransforms, StreamClient,
    StreamCreateOptions, TopicClient, TopicCreateOptions,
};
use last_refusals::LastRefusals;
use send_targets::CountLookups;
pub(crate) use send_targets::error_with_messages;
pub use send_targets::{PartitionBatch, PartitionSendError};
use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::atomic::Ordering;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use topic_orders::TopicOrders;
use tracing::{debug, error, info, trace, warn};

#[cfg(test)]
use mockall::automock;

mod last_refusals;
mod send_targets;
mod topic_orders;

/// The write path of a producer. The worker [`Shard`]s of a [`ProducerDispatcher`] send each
/// batch through it, and [`ProducerCore`] implements it.
///
/// A worker asks [`target_partition`](Self::target_partition) where a batch goes before it
/// writes it. It writes the batches of one partition of a topic one at a time, in order, and the
/// batches of different partitions independently, so a slow partition does not hold up the others. The
/// provided methods name no partition, and a backend that keeps them writes one batch of a topic at a
/// time.
///
/// [`Shard`]: crate::clients::producer_sharding::Shard
#[cfg_attr(test, automock)]
pub trait ProducerCoreBackend: Send + Sync + 'static {
    /// Sends `msgs`, returning the confirmations of every chunk the send was
    /// split into, concatenated in chunk order.
    fn send_internal(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: Vec<IggyMessage>,
        partitioning: Option<Arc<Partitioning>>,
    ) -> impl Future<Output = Result<SendMessagesResponse, IggyError>> + Send;

    /// The partition that a send of `msgs` with `partitioning` goes to, if the backend can tell
    /// before the send. The default is [`SendTarget::Unknown`].
    ///
    /// # Errors
    ///
    /// An error fails the batch without a send. The worker reports what
    /// [`fail_unsent`](Self::fail_unsent) makes of it to the error callback.
    #[expect(
        unused_variables,
        reason = "the default names no partition, whatever the send"
    )]
    fn target_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> impl Future<Output = Result<SendTarget, IggyError>> + Send {
        async { Ok(SendTarget::Unknown) }
    }

    /// [`target_partition`](Self::target_partition) for a batch whose partition was picked with a
    /// partition count that is out of date, after
    /// [`send_to_partition`](Self::send_to_partition) found a missing partition or a new history. A
    /// backend that caches the count must read it again. The default asks
    /// [`target_partition`](Self::target_partition).
    ///
    /// # Errors
    ///
    /// The errors of [`target_partition`](Self::target_partition).
    fn retarget_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> impl Future<Output = Result<SendTarget, IggyError>> + Send {
        self.target_partition(stream, topic, msgs, partitioning)
    }

    /// The partitions of a topic of `partitions_count` that the batches of [`SendTarget::Picked`]
    /// prefer, in id order, or none to take any. The worker writes such a batch to one of them,
    /// and one that finds them all busy waits for one of them, unless none of them takes a write
    /// any more. The default prefers none.
    #[expect(
        unused_variables,
        reason = "the default prefers no partition, whatever the topic"
    )]
    fn preferred_partitions(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitions_count: u32,
    ) -> impl Future<Output = Arc<[u32]>> + Send {
        async { Arc::from([]) }
    }

    /// Sends `batch` to `partition_id`, which [`target_partition`](Self::target_partition) named
    /// for it. The default sends its messages with [`Partitioning::partition_id`].
    ///
    /// # Errors
    ///
    /// [`PartitionSendError::Missing`] hands the batch back for another partition.
    /// [`PartitionSendError::Failed`] ends it.
    #[expect(
        unused_variables,
        reason = "the default sends to the named partition, whatever the partitioning"
    )]
    fn send_to_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        batch: PartitionBatch,
        partitioning: Option<Arc<Partitioning>>,
        partition_id: u32,
    ) -> impl Future<Output = Result<SendMessagesResponse, PartitionSendError>> + Send {
        let sent = self.send_internal(
            stream,
            topic,
            batch.into_messages(),
            Some(Arc::new(Partitioning::partition_id(partition_id))),
        );
        async { sent.await.map_err(PartitionSendError::Failed) }
    }

    /// The error of a `batch` that a worker never writes, with its messages as a failed send hands
    /// them back. The default puts them in place of the `failed` ones of an
    /// [`IggyError::ProducerSendFailed`]. A backend that transforms the messages of a send does the
    /// same to these.
    fn fail_unsent(
        &self,
        batch: PartitionBatch,
        error: IggyError,
    ) -> impl Future<Output = IggyError> + Send {
        async { error_with_messages(error, batch.into_messages()) }
    }

    /// Ends the retries of background writes: a write that fails from now on reports its error
    /// at once. A background worker calls it when it stops, so its last writes end within one
    /// operation deadline. The default does nothing.
    fn end_write_retries(&self) {}

    /// Whether the retries of background writes ended. A worker then writes none of the batches
    /// that wait behind a refused or uncertain write in its partition and reports them, so they
    /// do not take one operation deadline each. It still sends each batch of
    /// [`SendTarget::Unknown`], which can go to another partition. The default says no, and a
    /// worker that stops does the same without asking.
    fn write_retries_ended(&self) -> bool {
        false
    }

    /// The deadline by which waiting writes stop waiting for a write slot once retries ended.
    fn write_deadline(&self) -> Option<Instant> {
        None
    }

    /// Signals the shutdown deadline to workers already waiting for a write slot.
    fn write_deadline_updates(&self) -> Option<watch::Receiver<Option<Instant>>> {
        None
    }
}

/// Where a batch goes, as [`ProducerCoreBackend::target_partition`] tells a background worker
/// before the write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SendTarget {
    /// The partition is not known before the send. The worker writes such a batch alone in its
    /// topic: it waits for the writes of the topic in flight, and later batches of the topic wait
    /// for it.
    Unknown,
    /// Every batch with this destination goes to this partition, so the worker keeps their order.
    Partition(u32),
    /// A messages key picked this partition out of `partitions_count`. A key can pick another
    /// partition once the count changes, so a batch also waits for the keyed batches of its
    /// stream and topic before it that saw another count.
    Keyed {
        /// The partition of the key.
        partition_id: u32,
        /// The partition count of the topic that the key was mapped with.
        partitions_count: u32,
    },
    /// The backend picked this partition out of `partitions_count` for one batch of a destination
    /// without an order, such as [`Partitioning::balanced()`]. The worker writes the batch to the
    /// first partition from this one on that has no write in flight, among those that
    /// [`ProducerCoreBackend::preferred_partitions`] names.
    Picked {
        /// The partition that the backend picked.
        partition_id: u32,
        /// The partition count of the topic, from which the worker takes another partition.
        partitions_count: u32,
    },
}

/// Reply for a send that produced no confirmation: nothing was sent, or the
/// send is still queued on a background dispatcher.
pub(crate) const fn no_confirmations() -> SendMessagesResponse {
    SendMessagesResponse {
        confirmations: Vec::new(),
    }
}

#[cfg(test)]
impl MockProducerCoreBackend {
    /// A mock that names no partition, so a worker writes its batches one at a time.
    #[expect(
        unused_results,
        reason = "an expectation builder returns itself for chaining"
    )]
    pub(crate) fn sequential() -> Self {
        let mut mock = Self::new();
        mock.expect_target_partition()
            .returning(|_, _, _, _| Box::pin(async { Ok(SendTarget::Unknown) }));
        mock.expect_end_write_retries().returning(|| ());
        mock.expect_write_retries_ended().returning(|| false);
        mock.expect_write_deadline().returning(|| None);
        mock.expect_write_deadline_updates().returning(|| None);
        mock
    }
}

/// The state that the sends of an [`IggyProducer`] share: the client, the stream and the topic,
/// the send options and the idempotent mode. A background producer hands it to its
/// [`ProducerDispatcher`].
pub struct ProducerCore {
    initialized: AtomicBool,
    client: Arc<ClientWrapper>,
    stream_id: Arc<Identifier>,
    stream_name: String,
    topic_id: Arc<Identifier>,
    topic_name: String,
    partitioning: Option<Arc<Partitioning>>,
    encryptor: Option<Arc<EncryptorKind>>,
    partitioner: Option<Arc<dyn Partitioner>>,
    create_stream_if_not_exists: bool,
    create_topic_if_not_exists: bool,
    topic_partitions_count: u32,
    topic_message_expiry: IggyExpiry,
    topic_max_size: MaxTopicSize,
    topic_durability: Durability,
    default_partitioning: Arc<Partitioning>,
    linger_origin: Instant,
    /// Monotonic microseconds since `linger_origin` plus 1 (`0` means no send has finished yet).
    last_sent_at: Arc<AtomicU64>,
    uncertain_operations: Mutex<HashSet<u64>>,
    write_retries_ended: watch::Sender<Option<Instant>>,
    last_refusals: LastRefusals,
    count_lookups: CountLookups,
    topic_orders: TopicOrders,
    direct_config: Option<DirectConfig>,
    idempotence: Option<Idempotence>,
}

impl ProducerCore {
    /// Makes sure that the stream and the topic exist, creating them when the builder allows it,
    /// and takes a producer id for an idempotent producer. See [`IggyProducer::init`].
    ///
    /// # Errors
    ///
    /// - [`IggyError::StreamIdNotFound`] or [`IggyError::TopicIdNotFound`] when the stream or the
    ///   topic does not exist and is named by a numeric id, which cannot create it.
    /// - [`IggyError::StreamNameNotFound`] or [`IggyError::TopicNameNotFound`] when the stream or
    ///   the topic does not exist and its creation is off.
    /// - Any error of the server while it looks up or creates the stream or the topic, or while
    ///   it gives an idempotent producer its id.
    pub async fn init(&self) -> Result<(), IggyError> {
        if self.initialized.load(Ordering::SeqCst) {
            return Ok(());
        }

        let stream_id = self.stream_id.clone();
        let topic_id = self.topic_id.clone();
        info!("Initializing producer for stream: {stream_id} and topic: {topic_id}...");
        let client = &self.client;
        with_binary_lineage(client.operation_lineage(), async {
            if client.get_stream(&stream_id).await?.is_none() {
                let name = match stream_id.kind {
                    IdKind::String => stream_id.get_string_value()?,
                    IdKind::Numeric => {
                        error!(
                            "Stream: {stream_id} does not exist and cannot be created from a numeric identifier."
                        );
                        return Err(IggyError::StreamIdNotFound(Identifier::from_identifier(
                            &stream_id,
                        )));
                    }
                };

                if !self.create_stream_if_not_exists {
                    error!("Stream does not exist and auto-creation is disabled.");
                    return Err(IggyError::StreamNameNotFound(name));
                }

                info!("Creating stream: {name}");
                let _: StreamDetails = client
                    .create_stream(&name, &StreamCreateOptions::default())
                    .await?;
            }

            if client.get_topic(&stream_id, &topic_id).await?.is_none() {
                let name = match topic_id.kind {
                    IdKind::String => topic_id.get_string_value()?,
                    IdKind::Numeric => {
                        error!(
                            "Topic: {topic_id} does not exist and cannot be created from a numeric identifier."
                        );
                        return Err(IggyError::TopicIdNotFound(
                            Identifier::from_identifier(&topic_id),
                            Identifier::from_identifier(&stream_id),
                        ));
                    }
                };

                if !self.create_topic_if_not_exists {
                    error!("Topic does not exist and auto-creation is disabled.");
                    return Err(IggyError::TopicNameNotFound(name, stream_id.to_string()));
                }

                info!("Creating topic: {name} for stream: {stream_id}");
                let _: TopicDetails = client
                    .create_topic(
                        &stream_id,
                        &name,
                        &TopicCreateOptions {
                            partitions_count: Some(self.topic_partitions_count),
                            message_expiry: (self.topic_message_expiry != IggyExpiry::ServerDefault)
                                .then_some(self.topic_message_expiry),
                            max_topic_size: (self.topic_max_size != MaxTopicSize::ServerDefault)
                                .then_some(self.topic_max_size),
                            durability: self.topic_durability,
                            ..TopicCreateOptions::default()
                        },
                    )
                    .await?;
            }

            if let Some(idempotence) = &self.idempotence {
                self.ensure_producer_id(&idempotence.topic_producer(&stream_id, &topic_id))
                    .await?;
            }

            // A concurrent init that set the flag first leaves the same state.
            let _: Option<bool> = self
                .initialized
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .ok();
            info!("Producer has been initialized for stream: {stream_id} and topic: {topic_id}.");
            Ok(())
        })
        .await
    }

    /// Sends one chunk, in the idempotent mode when the producer has it, to the partition that
    /// `chunk` names when a background worker picked one.
    async fn send_chunk(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Arc<Partitioning>,
        chunk: &mut ChunkAttempts,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        if let Some(idempotence) = &self.idempotence {
            // Boxed, so the idempotent path does not grow the future of every send.
            return Box::pin(self.try_send_idempotent(
                idempotence,
                stream,
                topic,
                partitioning,
                chunk,
                messages,
            ))
            .await;
        }
        let mut partitioning =
            BinarySendPartitioning::new(partitioning).with_transforms(chunk.transforms);
        if let Some(partition_id) = chunk.selected {
            partitioning = partitioning.with_selected(partition_id);
        }
        let result = if self.direct_config.is_none() && self.client.is_http() {
            // Boxed, so a path that only HTTP takes does not grow the future of every send.
            Box::pin(self.send_over_http(stream, topic, &mut partitioning, messages)).await
        } else {
            self.try_send_messages(stream, topic, &mut partitioning, messages)
                .await
        };
        chunk.transforms = partitioning.transforms();
        result
    }

    /// Sends one chunk of a background write over HTTP, where a request without an answer has no
    /// deadline of its own. The outcome is unknown only when an attempt is in flight at the last
    /// deadline.
    async fn send_over_http(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &mut BinarySendPartitioning<'_>,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        track_http_write(
            self.try_send_messages(stream, topic, partitioning, messages),
            self.last_deadline(),
        )
        .await
    }

    /// Sends one chunk with the producer section of its partition. See
    /// [`producer_idempotence`](crate::clients::producer_idempotence).
    async fn try_send_idempotent(
        &self,
        idempotence: &Idempotence,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Partitioning,
        chunk: &mut ChunkAttempts,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        let mut partition_id = match chunk.selected {
            Some(partition_id) => partition_id,
            None => {
                self.select_partition(stream, topic, partitioning, false)
                    .await?
            }
        };
        // Only the worker that picked the partition can order the chunk in another one.
        let mut refreshed =
            chunk.selected.is_some() || partitioning.kind == PartitioningKind::PartitionId;
        loop {
            match self
                .send_idempotent_to(
                    idempotence,
                    stream,
                    topic,
                    (partitioning, partition_id),
                    chunk,
                    messages,
                )
                .await
            {
                Err(IggyError::PartitionNotFound(..) | IggyError::HistoryUnavailable)
                    if !refreshed && !chunk.uncertain && !self.retries_ended() =>
                {
                    refreshed = true;
                    partition_id = self
                        .select_partition(stream, topic, partitioning, true)
                        .await?;
                }
                result => return result,
            }
        }
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the sequence guard of the partition moves into the chunk, which holds it over \
                  every resend, so the chunks of one partition go one at a time and an unwritten \
                  chunk ends its epoch when it drops"
    )]
    async fn send_idempotent_to(
        &self,
        idempotence: &Idempotence,
        stream: &Identifier,
        topic: &Identifier,
        (original, partition_id): (&Partitioning, u32),
        chunk_attempts: &mut ChunkAttempts,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        let count = u32::try_from(messages.len()).map_err(|_| IggyError::InvalidMessagesCount)?;
        let topic_producer = idempotence.topic_producer(stream, topic);
        let lock = topic_producer.sequence(partition_id);
        // The chunk before this one can come from another worker, and at the shutdown each
        // would add its own deadline to the wait of the next.
        let mut sequence = tokio::select! {
            biased;
            sequence = lock.lock() => sequence,
            () = self.last_deadline() => return Err(IggyError::TransientNotAccepted),
        };
        // Every resend carries this section, also after a chunk of another
        // partition moved the producer to a new epoch.
        let producer = self
            .take_producer(idempotence, &topic_producer, &mut sequence)
            .await?;
        let mut chunk = PendingChunk::new(&topic_producer, sequence, producer);
        let mut resends = 0;
        let mut retry = 0;
        let mut warned = false;
        let mut partitioning = BinarySendPartitioning::new(original)
            .with_selected(partition_id)
            .with_transforms(chunk_attempts.transforms);
        loop {
            partitioning = partitioning.with_producer(chunk.producer());
            let sent = self
                .try_send_messages(stream, topic, &mut partitioning, messages)
                .await;
            chunk_attempts.transforms = partitioning.transforms();
            match sent {
                Ok(response) => {
                    chunk.written(count);
                    return Ok(response);
                }
                // The partition no longer holds the producer, so the chunk
                // starts the next epoch at sequence 0. Not after an uncertain
                // send: it can have landed before the partition dropped the
                // producer, and the new epoch would write it twice.
                Err(IggyError::ProducerUnknown)
                    if resends < RESENDS && !chunk_attempts.uncertain && !self.retries_ended() =>
                {
                    resends += 1;
                    topic_producer.next_epoch(chunk.producer());
                    if self.retries_ended() {
                        return Err(IggyError::ProducerUnknown);
                    }
                    self.renumber_chunk(idempotence, &topic_producer, &mut chunk)
                        .await?;
                }
                // The same producer section makes a resend safe, whether or
                // not the first send landed.
                Err(IggyError::OperationUncertain(op))
                    if resends < RESENDS && self.direct_config.is_some() =>
                {
                    resends += 1;
                    self.abandon_operation(op).await;
                    chunk_attempts.uncertain = true;
                }
                // A background chunk keeps its operation and its place in the
                // sequence until a replay proves the commit. Only a replaced
                // session drops the operation, and then the chunk goes out
                // again with the same producer section.
                Err(IggyError::OperationUncertain(op))
                    if self.direct_config.is_none() && !self.retries_ended() =>
                {
                    if self.resolve_uncertain(op).await.is_ok() {
                        chunk.written(count);
                        return Ok(no_confirmations());
                    }
                    if self.client.retains_operation(op) {
                        return Err(IggyError::OperationUncertain(op));
                    }
                    if !self.pause_before_rewrite(retry).await {
                        return Err(IggyError::TransientNotCommitted);
                    }
                    chunk_attempts.uncertain = true;
                    retry = retry.saturating_add(1);
                }
                Err(error)
                    if self.direct_config.is_none()
                        && self.wrote_nothing(&error)
                        && self.pause_before_rewrite(retry).await =>
                {
                    log_reserve_resend(&error, &mut warned, stream, topic);
                    retry = retry.saturating_add(1);
                }
                Err(error) => {
                    if error == IggyError::ProducerEpochFenced {
                        idempotence.fence();
                    }
                    // The chunk may have landed. Dropped unwritten, it starts
                    // a new epoch, so the next chunk never follows a hole.
                    // An abandoned operation is no longer retained, so return
                    // TransientNotCommitted unless a new retained op or foreign
                    // lane blocker superseded it.
                    return Err(
                        if matches!(
                            error,
                            IggyError::OperationUncertain(_) | IggyError::LaneBlocked(_)
                        ) || !chunk_attempts.uncertain
                        {
                            error
                        } else {
                            IggyError::TransientNotCommitted
                        },
                    );
                }
            }
        }
    }

    async fn take_producer(
        &self,
        idempotence: &Idempotence,
        topic_producer: &TopicProducer,
        sequence: &mut Sequence,
    ) -> Result<BatchProducer, IggyError> {
        loop {
            match idempotence.next_producer(topic_producer, sequence) {
                Err(IggyError::ProducerIdsExhausted) => {
                    self.ensure_producer_id(topic_producer).await?;
                }
                result => return result,
            }
        }
    }

    async fn renumber_chunk(
        &self,
        idempotence: &Idempotence,
        topic_producer: &TopicProducer,
        chunk: &mut PendingChunk<'_>,
    ) -> Result<(), IggyError> {
        loop {
            match chunk.renumber(idempotence) {
                Err(IggyError::ProducerIdsExhausted) => {
                    self.ensure_producer_id(topic_producer).await?;
                    if self.retries_ended() {
                        return Err(IggyError::ProducerUnknown);
                    }
                }
                result => return result,
            }
        }
    }

    /// Asks the client for a producer id, once and again after the last epoch.
    async fn ensure_producer_id(&self, topic_producer: &TopicProducer) -> Result<(), IggyError> {
        if topic_producer.producer_id().is_none() {
            let producer_id = super::with_client!(self, client => client.next_producer_id().await)?;
            topic_producer.set_producer_id(producer_id);
        }
        Ok(())
    }

    /// The partition of a chunk, picked as a plain send picks it.
    async fn select_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Partitioning,
        fresh: bool,
    ) -> Result<u32, IggyError> {
        super::with_client!(self, client => client.select_send_partition(stream, topic, partitioning, fresh).await)
    }

    /// Frees the lane of an uncertain chunk that this producer sends again.
    async fn abandon_operation(&self, op: u64) {
        let _: bool = self.uncertain_operations().remove(&op);
        if let Err(error) = self.client.abandon_operation(op).await {
            trace!("Uncertain operation {op} was already released: {error}");
        }
    }

    async fn try_send_messages(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &mut BinarySendPartitioning<'_>,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        super::with_client!(self, client => {
            let deadline = operation_deadline();
            self.prune_uncertain_operations();
            let send = client.send_messages_with_partitioning(stream, topic, partitioning, messages);
            let mut result = if self.direct_config.is_some() && client.is_http() {
                Box::pin(track_http_write(send, sleep_until(deadline))).await
            } else {
                send.await
            };
            let blocker = match &result {
                Err(IggyError::LaneBlocked(op)) if self.uncertain_operations().contains(op) => {
                    Some(*op)
                }
                _ => None,
            };
            if let Some(op) = blocker {
                // Once the retries end, every batch queued behind the blocker would wait
                // out a replay of its own.
                if self.retries_ended()
                    || matches!(
                        client.resolve_operation(op, deadline.into_std()).await,
                        Err(IggyError::OperationUncertain(_))
                    )
                {
                    return Err(IggyError::LaneBlocked(op));
                }
                // This call's chunk has not been sent. The earlier chunk is
                // resolved separately and is never submitted as a fresh request.
                result = client
                    .send_messages_with_partitioning(stream, topic, partitioning, messages)
                    .await;
            }
            if let Err(IggyError::OperationUncertain(op)) = &result {
                let _: bool = self.uncertain_operations().insert(*op);
            }
            result
        })
    }

    fn uncertain_operations(&self) -> MutexGuard<'_, HashSet<u64>> {
        self.uncertain_operations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn prune_uncertain_operations(&self) {
        // Each check scans every lane of the session, so it runs without the mutex,
        // which the sends to other partitions need too.
        let operations: Vec<_> = self.uncertain_operations().iter().copied().collect();
        for op in operations {
            if !self.client.retains_operation(op) {
                let _: bool = self.uncertain_operations().remove(&op);
            }
        }
    }

    fn encrypt_messages(&self, messages: &mut [IggyMessage]) -> Result<(), IggyError> {
        if let Some(encryptor) = &self.encryptor {
            for message in messages {
                message.payload = Bytes::from(encryptor.encrypt(&message.payload)?);
                message.header.payload_length = u32::try_from(message.payload.len())
                    .map_err(|_| IggyError::TooBigMessagePayload)?;

                if let Some(ref user_headers) = message.user_headers {
                    let encrypted_headers = encryptor.encrypt(user_headers)?;
                    message.header.user_headers_length = u32::try_from(encrypted_headers.len())
                        .map_err(|_| IggyError::TooBigUserHeaders)?;
                    message.user_headers = Some(Bytes::from(encrypted_headers));
                }
            }
        }
        Ok(())
    }

    /// Does to the messages what the client layers after `transforms` would do in a send.
    fn transform_unsent(
        &self,
        transforms: SendTransforms,
        messages: &mut [IggyMessage],
    ) -> Result<(), IggyError> {
        let mut partitioning =
            BinarySendPartitioning::new(&self.default_partitioning).with_transforms(transforms);
        self.client.transform_messages(&mut partitioning, messages)
    }

    fn get_partitioning(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        messages: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<Arc<Partitioning>, IggyError> {
        if let Some(partitioner) = &self.partitioner {
            trace!("Calculating partition id using custom partitioner.");
            let partition_id = partitioner.calculate_partition_id(stream, topic, messages)?;
            Ok(Arc::new(Partitioning::partition_id(partition_id)))
        } else {
            trace!("Using the provided partitioning.");
            Ok(self.configured_partitioning(partitioning))
        }
    }

    /// The partitioning of one send, else of the producer, else the default.
    fn configured_partitioning(
        &self,
        partitioning: Option<Arc<Partitioning>>,
    ) -> Arc<Partitioning> {
        partitioning.unwrap_or_else(|| {
            self.partitioning
                .clone()
                .unwrap_or_else(|| self.default_partitioning.clone())
        })
    }

    fn monotonic_tick(&self) -> u64 {
        u64::try_from(self.linger_origin.elapsed().as_micros())
            .unwrap_or(u64::MAX - 1)
            .saturating_add(1)
    }

    async fn wait_before_sending(&self, interval: u64, last_sent_at: u64) {
        if interval == 0 || last_sent_at == 0 {
            return;
        }

        let now = self.monotonic_tick();
        let elapsed = now.saturating_sub(last_sent_at);
        if elapsed >= interval {
            trace!("No need to wait before sending messages. {now} - {last_sent_at} = {elapsed}");
            return;
        }

        let remaining = interval - elapsed;
        trace!(
            "Waiting for {remaining} microseconds before sending messages... {interval} - {elapsed} = {remaining}"
        );
        sleep(Duration::from_micros(remaining)).await;
    }

    /// `sent` is the number of messages at the head of `failed` that the failed request carried.
    fn make_failed_error(
        &self,
        cause: IggyError,
        failed: Vec<IggyMessage>,
        sent: usize,
        committed: Vec<SendMessagesConfirmationResponse>,
    ) -> IggyError {
        self.make_failed_error_with_uncertainty(cause, failed, sent, committed, false)
    }

    fn make_failed_error_with_uncertainty(
        &self,
        cause: IggyError,
        failed: Vec<IggyMessage>,
        sent: usize,
        committed: Vec<SendMessagesConfirmationResponse>,
        prior_uncertain: bool,
    ) -> IggyError {
        let uncertain = if prior_uncertain || leaves_unknown(&cause) {
            sent
        } else {
            0
        };
        IggyError::ProducerSendFailed {
            cause: Box::new(cause),
            failed: Arc::new(failed),
            uncertain,
            committed: Arc::new(committed),
            stream_name: self.stream_name.as_str().into(),
            topic_name: self.topic_name.as_str().into(),
        }
    }
}

impl ProducerCoreBackend for ProducerCore {
    async fn send_internal(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: Vec<IggyMessage>,
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendMessagesResponse, IggyError> {
        self.send_selected(stream, topic, PartitionBatch::new(msgs), partitioning, None)
            .await
            .map_err(PartitionSendError::into_error)
    }

    async fn target_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendTarget, IggyError> {
        self.target(stream, topic, msgs, partitioning).await
    }

    async fn retarget_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        msgs: &[IggyMessage],
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendTarget, IggyError> {
        self.retarget(stream, topic, msgs, partitioning).await
    }

    async fn preferred_partitions(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitions_count: u32,
    ) -> Arc<[u32]> {
        self.preferred_send_partitions(stream, topic, partitions_count)
            .await
    }

    async fn send_to_partition(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        batch: PartitionBatch,
        partitioning: Option<Arc<Partitioning>>,
        partition_id: u32,
    ) -> Result<SendMessagesResponse, PartitionSendError> {
        self.send_selected(stream, topic, batch, partitioning, Some(partition_id))
            .await
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the method of the public trait returns a future"
    )]
    async fn fail_unsent(&self, batch: PartitionBatch, error: IggyError) -> IggyError {
        let (mut messages, transforms) = batch.into_parts();
        if transforms.is_none()
            && let Err(failure) = self.encrypt_messages(&mut messages)
        {
            return self.make_failed_error(failure, messages, 0, Vec::new());
        }
        let transforms = transforms.unwrap_or_default();
        match self.transform_unsent(transforms, &mut messages) {
            Ok(()) => {
                if matches!(error, IggyError::ProducerSendFailed { .. }) {
                    error_with_messages(error, messages)
                } else {
                    self.make_failed_error(error, messages, 0, Vec::new())
                }
            }
            Err(failure) => self.make_failed_error(failure, messages, 0, Vec::new()),
        }
    }

    fn end_write_retries(&self) {
        let _: bool = self.write_retries_ended.send_if_modified(|deadline| {
            if deadline.is_some() {
                return false;
            }
            *deadline = Some(operation_deadline());
            true
        });
    }

    fn write_retries_ended(&self) -> bool {
        self.retries_ended()
    }

    fn write_deadline_updates(&self) -> Option<watch::Receiver<Option<Instant>>> {
        Some(self.write_retries_ended.subscribe())
    }

    fn write_deadline(&self) -> Option<Instant> {
        *self.write_retries_ended.borrow()
    }
}

impl ProducerCore {
    /// Sends `batch` as [`ProducerCoreBackend::send_internal`] does, to the `selected` partition
    /// when [`ProducerCoreBackend::target_partition`] named one.
    async fn send_selected(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        batch: PartitionBatch,
        partitioning: Option<Arc<Partitioning>>,
        selected: Option<u32>,
    ) -> Result<SendMessagesResponse, PartitionSendError> {
        let (mut msgs, transforms) = batch.into_parts();
        let lineage = self.client.operation_lineage();
        with_binary_lineage(lineage, async {
            if msgs.is_empty() {
                return Ok(no_confirmations());
            }

            if transforms.is_none()
                && let Err(err) = self.encrypt_messages(&mut msgs)
            {
                return Err(self.make_failed_error(err, msgs, 0, Vec::new()).into());
            }

            // The partitioner already picked `selected`, and a second call could pick another.
            let part = match selected {
                Some(partition_id) if self.partitioner.is_some() => {
                    Ok(Arc::new(Partitioning::partition_id(partition_id)))
                }
                _ => self.get_partitioning(stream, topic, &msgs, partitioning.clone()),
            };
            let part = match part {
                Ok(p) => p,
                Err(err) => {
                    return Err(self.make_failed_error(err, msgs, 0, Vec::new()).into());
                }
            };

            if let Some(cfg) = &self.direct_config {
                return self
                    .send_direct_chunks(stream, topic, &part, selected, cfg, msgs)
                    .await;
            }
            let mut attempts = ChunkAttempts {
                selected,
                transforms: transforms.unwrap_or_default(),
                uncertain: false,
            };
            let result = if selected.is_some() {
                self.send_until_settled(stream, topic, &part, &mut attempts, &mut msgs)
                    .await
            } else {
                self.send_unrouted(stream, topic, &part, &mut attempts, &mut msgs)
                    .await
            };
            match result {
                Ok(response) => {
                    self.last_sent_at.store(self.monotonic_tick(), ORDERING);
                    Ok(response)
                }
                // The worker orders the batch in the partition that replaces this one.
                Err(error @ (IggyError::PartitionNotFound(..) | IggyError::HistoryUnavailable))
                    if selected.is_some()
                        && part.kind != PartitioningKind::PartitionId
                        && !attempts.uncertain
                        && !self.retries_ended() =>
                {
                    self.topic_orders.invalidate(stream, topic);
                    Err(PartitionSendError::Missing {
                        batch: PartitionBatch::resumed(msgs, Some(attempts.transforms)),
                        error: self.make_failed_error(error, Vec::new(), 0, Vec::new()),
                    })
                }
                Err(mut error) => {
                    if matches!(
                        error,
                        IggyError::PartitionNotFound(..)
                            | IggyError::HistoryUnavailable
                            | IggyError::StreamIdNotFound(..)
                            | IggyError::StreamNameNotFound(..)
                            | IggyError::TopicIdNotFound(..)
                            | IggyError::TopicNameNotFound(..)
                    ) {
                        self.topic_orders.invalidate(stream, topic);
                    }
                    // A batch that failed before the client took it still owes the transforms.
                    if !attempts.uncertain
                        && !leaves_unknown(&error)
                        && let Err(transform_err) =
                            self.transform_unsent(attempts.transforms, &mut msgs)
                    {
                        error = transform_err;
                    }
                    let sent = msgs.len();
                    Err(self
                        .make_failed_error_with_uncertainty(
                            error,
                            msgs,
                            sent,
                            Vec::new(),
                            attempts.uncertain,
                        )
                        .into())
                }
            }
        })
        .await
    }

    async fn send_direct_chunks(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        part: &Arc<Partitioning>,
        selected: Option<u32>,
        cfg: &DirectConfig,
        mut msgs: Vec<IggyMessage>,
    ) -> Result<SendMessagesResponse, PartitionSendError> {
        let linger_time_micros = cfg.linger_time.as_micros();
        if linger_time_micros > 0 {
            self.wait_before_sending(linger_time_micros, self.last_sent_at.load(ORDERING))
                .await;
        }

        let max = NonZeroU32::new(cfg.batch_length)
            .unwrap_or(MAX_BATCH_LENGTH)
            .get() as usize;
        let mut index = 0;
        let mut confirmations = Vec::with_capacity(msgs.len().div_ceil(max));
        let mut confirmations_complete = true;
        while index < msgs.len() {
            let end = (index + max).min(msgs.len());
            let chunk = &mut msgs[index..end];

            let mut attempts = ChunkAttempts {
                selected,
                ..ChunkAttempts::default()
            };
            match self
                .send_chunk(stream, topic, part, &mut attempts, chunk)
                .await
            {
                Ok(response) => {
                    if response.confirmations.is_empty() {
                        confirmations_complete = false;
                    } else if confirmations_complete {
                        confirmations.extend(response.confirmations);
                    }
                }
                Err(mut err) => {
                    let mut failed_tail = msgs.split_off(index);
                    let sent = end - index;
                    let unknown = attempts.uncertain || leaves_unknown(&err);
                    if !unknown
                        && let Err(transform_err) =
                            self.transform_unsent(attempts.transforms, &mut failed_tail[..sent])
                    {
                        err = transform_err;
                    }
                    if failed_tail.len() > sent
                        && let Err(transform_err) = self
                            .transform_unsent(SendTransforms::default(), &mut failed_tail[sent..])
                        && !unknown
                    {
                        err = transform_err;
                    }
                    return Err(self
                        .make_failed_error_with_uncertainty(
                            err,
                            failed_tail,
                            sent,
                            confirmations,
                            attempts.uncertain,
                        )
                        .into());
                }
            }
            self.last_sent_at.store(self.monotonic_tick(), ORDERING);
            index = end;
        }
        Ok(SendMessagesResponse { confirmations })
    }

    /// Sends one chunk of a background write until it commits. A partition committed nothing of
    /// a refused chunk, so it goes out again after a pause. A chunk with an unknown outcome
    /// is replayed until its commit is proved. Only an idempotent chunk goes out as a new
    /// request after that, once its session and the retained request are gone. All of it stops
    /// once [`ProducerCoreBackend::end_write_retries`] is called.
    async fn send_until_settled(
        &self,
        stream: &Identifier,
        topic: &Identifier,
        partitioning: &Arc<Partitioning>,
        chunk: &mut ChunkAttempts,
        messages: &mut [IggyMessage],
    ) -> Result<SendMessagesResponse, IggyError> {
        let mut retry = 0_u32;
        let mut warned = false;
        loop {
            match self
                .send_chunk(stream, topic, partitioning, chunk, messages)
                .await
            {
                // An idempotent chunk replayed its operation already.
                Err(IggyError::OperationUncertain(op)) if self.idempotence.is_none() => {
                    return self
                        .resolve_uncertain(op)
                        .await
                        .map(|()| no_confirmations());
                }
                Err(error)
                    if !chunk.uncertain
                        && self.wrote_nothing(&error)
                        && self.pause_before_rewrite(retry).await =>
                {
                    log_reserve_resend(&error, &mut warned, stream, topic);
                    retry = retry.saturating_add(1);
                }
                result => return result,
            }
        }
    }

    /// Whether `error` proves that a write reached no partition and can go out again: the
    /// partition refused it, or an earlier write of this producer still blocks it.
    fn wrote_nothing(&self, error: &IggyError) -> bool {
        if let IggyError::LaneBlocked(op) = error {
            self.uncertain_operations().contains(op)
        } else {
            matches!(
                error,
                IggyError::TransientNotAccepted | IggyError::FreeSpaceReserveReached
            )
        }
    }

    /// Whether [`ProducerCoreBackend::end_write_retries`] was called, after which a write sends
    /// nothing again.
    fn retries_ended(&self) -> bool {
        self.write_retries_ended.borrow().is_some()
    }

    /// Returns one operation deadline after the retries end, or at the deadline in force when they
    /// ended before the call.
    async fn last_deadline(&self) {
        let mut ended = self.write_retries_ended.subscribe();
        if ended.wait_for(Option::is_some).await.is_ok() {
            sleep_until(operation_deadline()).await;
        }
    }

    /// Waits before retry `retry` of a background write. Returns false as soon as the retries
    /// end, and then the write must not go out again.
    async fn pause_before_rewrite(&self, retry: u32) -> bool {
        let mut ended = self.write_retries_ended.subscribe();
        timeout(write_retry_pause(retry), ended.wait_for(Option::is_some))
            .await
            .is_err()
            && !self.retries_ended()
    }

    /// Replays the uncertain chunk `op` until a replay proves its commit. A commit is the only
    /// outcome a replay of a send proves, so the outcome stays unknown once the retries end, the
    /// client no longer holds `op`, or the server refuses it for good. A chunk refused for good
    /// keeps its partition blocked until the application resolves or abandons `op`.
    async fn resolve_uncertain(&self, op: u64) -> Result<(), IggyError> {
        let mut retry = 0_u32;
        let mut retrying = !self.retries_ended();
        while retrying {
            let resolved = super::with_client!(self, client => {
                // Boxed, so the replay does not grow the future of every send.
                Box::pin(client.replay_operation(op, operation_deadline().into_std())).await
            });
            match resolved {
                Ok(()) => {
                    let _: bool = self.uncertain_operations().remove(&op);
                    return Ok(());
                }
                Err(ref failure) if let Some(refusal) = failure.refusal() => {
                    if *refusal == IggyError::ProducerEpochFenced
                        && let Some(idempotence) = &self.idempotence
                    {
                        idempotence.fence();
                    }
                    let _: bool = self.uncertain_operations().remove(&op);
                    break;
                }
                Err(ref failure) if failure.error == IggyError::OperationNotRetained(op) => break,
                Err(_) => {}
            }
            retrying = self.pause_before_rewrite(retry).await;
            retry = retry.saturating_add(1);
        }
        Err(IggyError::OperationUncertain(op))
    }
}

/// What the attempts to send one chunk carry from one to the next.
#[derive(Debug, Default)]
struct ChunkAttempts {
    /// The partition that a background worker picked for the chunk.
    selected: Option<u32>,
    /// What the client layers did to the messages in an earlier attempt.
    transforms: SendTransforms,
    /// Whether an earlier attempt of this chunk ended uncertain and was abandoned or dropped.
    uncertain: bool,
}

/// Whether a request that failed with `cause` may have been written.
const fn leaves_unknown(cause: &IggyError) -> bool {
    matches!(
        cause,
        IggyError::OperationUncertain(_) | IggyError::TransientNotCommitted
    )
}

/// The pause before retry `retry` of a background write, as a request pauses between its
/// attempts.
fn write_retry_pause(retry: u32) -> Duration {
    backoff(retry, RETRY_BACKOFF_BASE, RETRY_BACKOFF_MAX, rand::random())
}

/// Logs a background write that goes out again after its partition refused it below the
/// free-space reserve. Only the first such resend of a write warns, because the refusal lasts
/// until the data disk of the partition primary has room again.
fn log_reserve_resend(
    error: &IggyError,
    warned: &mut bool,
    stream: &Identifier,
    topic: &Identifier,
) {
    if *error != IggyError::FreeSpaceReserveReached {
        return;
    }
    if *warned {
        debug!(
            "Sending again a background write to topic: {topic} in stream: {stream}, which its partition refused below the free-space reserve."
        );
    } else {
        *warned = true;
        warn!(
            "A partition of topic: {topic} in stream: {stream} refused a background write below its free-space reserve. The producer sends the write again until the partition accepts it or the producer shuts down."
        );
    }
}

/// Appends messages to one topic of one stream.
///
/// A topic is split into partitions, and a partition is an ordered log that producers append to.
/// `IggyProducer` lets you configure [where](#where-messages-land-and-ordering) and
/// [how](#how-messages-are-sent) messages are sent.
///
/// # Creating a producer
///
/// The easiest way to create a producer is through an [`IggyClient`] with a configured connection.
/// [`IggyClient::producer()`] returns an [`IggyProducerBuilder`] that uses that client's connection.
///
/// Building never talks to the server. [`init()`](Self::init) must be awaited before the first send.
///
/// # Examples
///
/// A producer with the defaults, sending one batch and reading the confirmations:
///
/// ```rust,no_run
/// use iggy::prelude::*;
/// use std::str::FromStr;
///
/// # async fn example() -> Result<(), IggyError> {
/// let client = IggyClient::from_connection_string("iggy://iggy:iggy@localhost:8090")?;
/// client.connect().await?;
///
/// let producer = client.producer("my-stream", "my-topic")?
///     .topic_durability(Durability::Persisted)
///     .build();
/// producer.init().await?;
///
/// let messages = vec![IggyMessage::from_str("hello")?, IggyMessage::from_str("world")?];
/// let response = producer.send(messages).await?;
/// for confirmation in &response.confirmations {
///     println!(
///         "Partition: {}, base offset: {}",
///         confirmation.partition_id, confirmation.base_offset
///     );
/// }
/// # Ok(())
/// # }
/// ```
///
/// A `background` producer, which queues a batch and sends it later, and shuts down cleanly:
///
/// ```rust,no_run
/// use iggy::prelude::*;
/// use std::str::FromStr;
///
/// # async fn example() -> Result<(), IggyError> {
/// let client = IggyClient::from_connection_string("iggy://iggy:iggy@localhost:8090")?;
/// client.connect().await?;
///
/// let producer = client
///     .producer("my-stream", "my-topic")?
///     .topic_durability(Durability::Persisted)
///     .background(
///         BackgroundConfig::builder()
///             .linger_time(IggyDuration::new_from_secs(1))
///             .batch_size(64 * 1024)
///             .build(),
///     )
///     .build();
/// producer.init().await?;
///
/// // Returns once the batch is queued. The send itself happens on a background worker.
/// producer.send_one(IggyMessage::from_str("hello")?).await?;
///
/// // Without graceful shutdown, buffered messages have no completion guarantee and may be lost.
/// producer.shutdown().await;
/// # Ok(())
/// # }
/// ```
///
/// Keying messages to a partition and separating confirmed chunks from the unconfirmed tail:
///
/// ```rust,no_run
/// use iggy::prelude::*;
/// use std::str::FromStr;
///
/// # async fn example() -> Result<(), IggyError> {
/// let client = IggyClient::from_connection_string("iggy://iggy:iggy@localhost:8090")?;
/// client.connect().await?;
///
/// let producer = client
///     .producer("my-stream", "my-topic")?
///     .topic_durability(Durability::Persisted)
///     // Every message of this producer goes to the partition the server derives from the key.
///     .partitioning(Partitioning::messages_key_str("my-key")?)
///     .build();
/// producer.init().await?;
///
/// let messages = vec![IggyMessage::from_str("hello")?];
/// if let Err(IggyError::ProducerSendFailed { cause, failed, committed, .. }) =
///     producer.send(messages).await
/// {
///     // `committed` holds confirmations for earlier chunks, `failed` the unconfirmed tail. See
///     // "Retrying and what a failure means" before resending `failed`.
///     eprintln!("{} messages have no usable confirmation: {cause}", failed.len());
///     eprintln!("{} chunk(s) were confirmed before the failure", committed.len());
/// }
/// # Ok(())
/// # }
/// ```
///
/// # How messages are sent
///
/// There are two options: [`direct()`] and [`background()`]. You will pick one of the two modes,
/// and a producer stays in that mode for its lifetime.
///
/// A **direct** producer (the default) sends from the calling task. [`send()`](Self::send) awaits
/// the server and returns its [confirmations](#confirmations). A batch longer than
/// [`DirectConfig::batch_length`] is split into that many messages per request, and the requests are
/// awaited one after another, so a failure in the middle leaves confirmations for the successful
/// prefix. [`DirectConfig::linger_time`] requests a minimum gap between sequential send calls. It
/// does not space out chunks within one call and does not serialize concurrent callers.
///
/// A **background** producer hands the batch to a [`ProducerDispatcher`] and returns after queueing
/// it without waiting for the write. A worker may already have started or completed the write by
/// then, but [`send()`](Self::send) reports no write result and returns no confirmations. The
/// dispatcher runs [`BackgroundConfig::num_shards`] workers, each buffering the batches routed to it
/// and flushing them when one of three limits is hit: [`BackgroundConfig::batch_length`] queued
/// sends, [`BackgroundConfig::batch_size`] bytes, or [`BackgroundConfig::linger_time`] since the
/// first of them was buffered. Adjacent buffered sends that share a stream, topic, and partitioning
/// are merged into one request. A worker writes the requests of one partition one at a time and
/// those of different partitions independently, so a partition that answers late, for example
/// because its primary runs on an overloaded node, holds up only the batches that go to it. A
/// batch with [`Partitioning::balanced()`] goes to the next partition without a write in flight.
/// When the partition of a balanced or keyed batch is removed, the batch moves to another one,
/// ahead of the later batches that wait there.
///
/// The sharding strategy decides how background dispatch affects message order:
/// - [`BackgroundConfig::sharding`] routes a batch to a worker. The default [`OrderedSharding`] picks
///   it from the stream and the topic, so everything going to one topic stays on one worker and keeps
///   its order per partition. [`BalancedSharding`] spreads batches round-robin and gives up
///   ordering, which can improve throughput when multiple shards are allowed to write
///   concurrently.
/// - [`BackgroundConfig::max_in_flight`] bounds concurrent writes across workers, with no bound by
///   default. A worker writes one request at a time per partition and awaits its retries before it
///   starts the next request to that partition, so the per-partition order of [`OrderedSharding`]
///   holds for every value. Strategies that spread one topic across workers can write to one
///   partition from several workers at once.
///
/// Since a background send is queued rather than written, the dispatcher charges queued and
/// in-flight sends against [`BackgroundConfig::max_buffer_size`] over all workers. The default is
/// bounded, while a value of zero disables the byte budget.
/// [`BackgroundConfig::failure_mode`] decides what a send does when that budget is exhausted. You can block
/// until it frees up (the default), block with a timeout and fail with
/// [`IggyError::BackgroundSendTimeout`], or fail right away with
/// [`IggyError::BackgroundSendBufferOverflow`]. A single send larger than the whole budget always
/// fails with [`IggyError::BackgroundSendBufferOverflow`], whatever the mode.
///
/// In contrast to the direct mode, which awaits the confirmations from the server, a background send
/// has no caller left to return to. Write failures are reported to
/// [`BackgroundConfig::error_callback`] instead. It receives the cause, the unconfirmed tail, and
/// confirmations returned for earlier chunks, see
/// [Retrying and what a failure means](#retrying-and-what-a-failure-means). The default callback
/// logs the context and drops it. A custom [`ErrorCallback`] can retain or persist failed sends
/// according to the application's at-least-once policy.
///
/// # Where messages land and ordering
///
/// The partition is the unit of order in Iggy. Inside one partition, messages receive increasing
/// offsets in the server's append order. Between partitions there is no global order, so a consumer
/// reading several partitions can observe their messages interleaved.
///
/// Two messages therefore stay in order only if both of these hold:
/// 1. they are appended to the **same partition**, and
/// 2. their requests reach the server **one after another**, rather than at the same time.
///
/// Point 1 is what the partitioning strategy and point 2 is what the send mode and the client's own
/// concurrency decide.
///
/// | Setting | Order | What happens |
/// | --- | --- | --- |
/// | [`Partitioning::balanced()`], the default | not guaranteed with multiple partitions | the binary SDK or HTTP server chooses a partition per request, so consecutive sends and chunks may land in different logs |
/// | [`Partitioning::partition_id()`], [`Partitioning::messages_key()`] with a stable key, [`partitioner()`] returning a stable id | same partition | every batch is routed to the same log, satisfying the first ordering requirement |
/// | one task, awaiting each [`send()`](Self::send) before the next | sequential | requests reach a partition in call order |
/// | several tasks sharing the producer, or overlapping sends | not guaranteed | requests race, so call order does not determine append order |
/// | `direct` producer | sequential within one call | the calling task writes that call's chunks one after another |
/// | `background` producer with [`OrderedSharding`], the default | sequential per partition | one stream/topic pair is bound to one worker, which writes the batches of each partition in order and different partitions independently |
/// | `background` producer with [`BalancedSharding`] and multiple shards | not guaranteed | consecutive batches can reach different workers, so a later batch may be written first |
/// | [`BackgroundConfig::max_in_flight`] | depends on sharding | it bounds concurrent writes, while each worker writes one request at a time per partition |
///
/// In short, per-partition order survives if you name the partition and let one sequential writer
/// write to it, for example keyed or fixed partitioning from one task, or a background producer with
/// ordered sharding. [`Partitioning::messages_key()`] maps the same key consistently to a partition
/// for a fixed topic layout. Different keys can share a partition, so this does not create a
/// separate physical log per key.
///
/// Application resends use new identities and can append the same messages twice, see
/// [Retrying and what a failure means](#retrying-and-what-a-failure-means).
///
/// # Confirmations
///
/// A successful direct send returns [`SendMessagesResponse`], normally holding one
/// [`SendMessagesConfirmationResponse`] per chunk. Each confirmation records a partition and the
/// `base_offset` assigned to the first message in that chunk. The list can be empty when the
/// server supplies no offsets, and a background producer always returns an empty list.
///
/// Confirmed sends follow the topic's durability policy. Persisted durability also
/// provides recoverable storage and crash-safe retry receipts on a quorum.
///
/// # Retrying and what a failure means
///
/// Each binary chunk uses one operation deadline. Transport retries preserve its
/// request identity, body and partition context. The producer does not create a
/// new identity to retry a chunk that might already have committed.
///
/// A chunk returned with [`IggyError::OperationUncertain`] stays retained by the
/// client and blocks its partition lane. A later producer call blocked by one
/// of this producer's uncertain chunks resolves that earlier operation first,
/// then sends the new call's chunk within the same deadline. A blocker owned by
/// another producer remains [`IggyError::LaneBlocked`] for the caller to handle.
/// An [`IggyConsumer`](crate::clients::consumer::IggyConsumer) on the same client
/// resolves any blocker, including an uncertain chunk owned by this producer.
///
/// The first `uncertain` messages of `failed` may already have committed.
/// `OperationUncertain(op)` identifies a retained operation for that chunk.
/// `LaneBlocked(op)` identifies the operation that blocked the latest attempt.
/// Check `uncertain` before retrying because an earlier attempt may have committed.
/// HTTP retains no operation and returns [`IggyError::TransientNotCommitted`] for an unknown outcome.
/// Resolving the blocker never resubmits the earlier failed chunk as a new write.
/// [`Client::resolve_operation`] tells the caller that got `OperationUncertain(op)`
/// the outcome of that chunk, also after a later producer or consumer call
/// resolved `op` first. That call only frees the lane, and the client keeps the
/// proved outcome for its owner. A chunk carries no committed rejection, so
/// `Ok(())` is its only proved outcome, and then only the messages after the
/// first `uncertain` still need a send.
/// A session reset or explicit abandonment can destroy the retained result
/// before a replay proves it.
/// [`IggyError::OperationNotRetained`] does not prove the earlier chunk failed,
/// so resubmitting its payload as a new call can duplicate messages.
///
/// A committed chunk whose confirmation cannot be decoded succeeds with no
/// offset information. Missing confirmation or an aged-out request does not
/// prove that no messages were appended.
///
/// HTTP has no retained-operation recovery. Its configured transport retries
/// may resend a failed POST under a new identity. An ambiguous HTTP failure can
/// therefore leave duplicate messages; the producer adds no further retry.
///
/// Where a failure surfaces is the main difference between the two modes. Either way it names the
/// same three pieces: the `cause`, the unconfirmed tail, and confirmations returned for earlier
/// chunks.
///
/// - A **direct** send returns them to the caller as [`IggyError::ProducerSendFailed`]. `committed`
///   contains confirmations returned for earlier chunks, while `failed` is the unconfirmed tail.
///   Inspect `cause` before resending it. Encryption mutates messages before sending or
///   partitioning, so `failed` contains encrypted messages when an encryptor is configured. Passing
///   them back to the same producer would encrypt them again.
/// - A **background** send returned to its caller long before the write, so they go to
///   [`BackgroundConfig::error_callback`] as an
///   [`ErrorCtx`](crate::clients::producer_error_callback::ErrorCtx) instead, once no further
///   automatic retry will be attempted. The default callback logs the failure and drops the context.
///   Implement [`ErrorCallback`] when failed sends must be retained. Until
///   [`shutdown()`](Self::shutdown) starts, a worker sends a refused write again, which no
///   partition committed, and replays a write with an unknown outcome until a replay proves its
///   commit or the server refuses the replay for good. Its partition stays busy meanwhile, so the
///   later sends of that partition keep their order. Once the retries end, the sends that wait in
///   a partition whose write was refused fail with `TransientNotAccepted`, and the ones behind a
///   write that is still uncertain fail with `LaneBlocked(op)`. None of them was sent.
///
/// # Idempotent sends
///
/// [`idempotent()`] turns on the idempotent mode. Each chunk then carries this producer's id, an
/// epoch and the sequence of its first message, and the partition writes a chunk once. After
/// [`IggyError::OperationUncertain`], a direct producer abandons that retained operation and sends
/// the chunk again with the same producer section, up to three times. So a resend after a lost
/// reply or a lost session writes nothing new, and the confirmation names the offset of the first
/// write. If the last attempt loses its reply, [`IggyError::OperationUncertain`] names that
/// retained operation. If another operation blocks the retry, [`IggyError::LaneBlocked`] names
/// the blocker. A refusal after the producer abandoned its own uncertain operation leaves
/// [`IggyError::TransientNotCommitted`] when there is no operation to resolve. A background
/// producer replays the request as [above](#retrying-and-what-a-failure-means), and sends the
/// chunk again with the same producer section only when a lost session took the request with it.
///
/// The sequence counts per partition, so the producer picks the partition of every chunk itself,
/// as a plain send picks it: round-robin for [`Partitioning::balanced()`], and by the hash of the
/// key for a messages key. It sends the chunks of one partition one at a time, also from a
/// background producer with [`BalancedSharding`].
///
/// When a partition no longer holds the producer, for example after a day without a write, the
/// producer moves to its next epoch and sends the chunk again from sequence 0. If an earlier send
/// of the chunk was uncertain, the send fails with [`IggyError::TransientNotCommitted`] instead,
/// because that send can have landed before the partition dropped the producer. When a chunk fails
/// for good, the next chunk also starts a new epoch, so it never follows a hole.
/// [`IggyError::ProducerEpochFenced`] means that another copy of this producer took over, and the
/// producer refuses every later send.
///
/// Each stream and topic, as you spell them, gets its own producer id, so a topic named by number
/// and by name never shares a sequence.
///
/// The id comes from [`next_producer_id`], so the mode needs a binary client. Released builds of
/// this SDK refuse a polled batch with a producer section. So do the Python, C++ and PHP SDKs, the
/// CLI, the Kafka gateway and the connectors runtime, which embed it, and the Swift SDK. Upgrade
/// every consumer of the topic before you turn the mode on.
///
/// # Options and defaults
///
/// Everything is configured on the [`IggyProducerBuilder`] before [`build()`] and is fixed
/// afterwards.
///
/// | Option | Default | Controls |
/// | --- | --- | --- |
/// | [`stream()`], [`topic()`] | the values passed to [`IggyClient::producer()`] | where messages are appended |
/// | [`direct()`] / [`background()`] | [`direct()`] with the [`DirectConfig`] defaults, 1000 messages per request and no linger time | whether a send waits for the write |
/// | [`partitioning()`] | [`Partitioning::balanced()`] | which partition a batch lands in |
/// | [`partitioner()`] | none | computing the partition on the client instead |
/// | [`topic_durability()`](crate::clients::producer_builder::IggyProducerBuilder::topic_durability) | `Durability::Replicated` | crash-safe retry receipts require `Durability::Persisted` |
/// | [`create_stream_if_not_exists()`] | on | creating the stream during [`init()`](Self::init) |
/// | [`create_topic_if_not_exists()`] | on, one partition, server defaults for expiry and max size | creating the topic during [`init()`](Self::init) |
/// | [`encryptor()`] | inherited from the client | encrypting payloads and user headers |
/// | [`idempotent()`] | off | writing each chunk once, also when it is sent again |
///
/// There are inverse setters as well, such as [`without_partitioning()`],
/// [`without_partitioner()`], [`without_encryptor()`], [`do_not_create_stream_if_not_exists()`] and
/// [`do_not_create_topic_if_not_exists()`].
///
/// # Encryption
///
/// When the [`IggyClient`] was created with an encryptor, a producer built from that client inherits
/// it and encrypts payloads and user headers before a batch leaves the producer. A consumer must use
/// a matching key to decrypt them. Producers and consumers built from the same client inherit the
/// same encryptor unless either builder overrides or clears it. An encryption failure fails the
/// whole send before any request leaves the producer. Encryption runs before a custom
/// [`partitioner()`], so that partitioner observes the encrypted payload and user headers.
///
/// # Concurrency
///
/// `IggyProducer` is `Send` and `Sync` but not `Clone`, and every send method takes `&self`. An
/// `Arc<IggyProducer>` can therefore be shared across tasks without further wrapping. A background
/// dispatcher routes those calls into worker queues and preserves order only per partition within
/// each worker.
///
/// Concurrent direct sends are independent requests, so nothing orders them against each other. The
/// chunk order described above holds within one call to [`send()`](Self::send) only.
///
/// # Shutting down
///
/// Call [`shutdown()`](Self::shutdown) when production is complete. It takes the producer by value,
/// drains a background producer's queues, flushes its remaining buffers, and waits for the worker
/// and error tasks. Dropping a background producer provides no completion guarantee and can lose
/// buffered messages. A direct producer has nothing buffered, so shutdown is a no-op.
///
/// [`IggyClient`]: crate::clients::client::IggyClient
/// [`IggyClient::producer()`]: crate::clients::client::IggyClient::producer
/// [`IggyProducerBuilder`]: crate::clients::producer_builder::IggyProducerBuilder
/// [`BackgroundConfig`]: crate::clients::producer_config::BackgroundConfig
/// [`BackgroundConfig::batch_length`]: crate::clients::producer_config::BackgroundConfig::batch_length
/// [`BackgroundConfig::batch_size`]: crate::clients::producer_config::BackgroundConfig::batch_size
/// [`BackgroundConfig::error_callback`]: crate::clients::producer_config::BackgroundConfig::error_callback
/// [`BackgroundConfig::failure_mode`]: crate::clients::producer_config::BackgroundConfig::failure_mode
/// [`BackgroundConfig::linger_time`]: crate::clients::producer_config::BackgroundConfig::linger_time
/// [`BackgroundConfig::max_buffer_size`]: crate::clients::producer_config::BackgroundConfig::max_buffer_size
/// [`BackgroundConfig::max_in_flight`]: crate::clients::producer_config::BackgroundConfig::max_in_flight
/// [`BackgroundConfig::num_shards`]: crate::clients::producer_config::BackgroundConfig::num_shards
/// [`BackgroundConfig::sharding`]: crate::clients::producer_config::BackgroundConfig::sharding
/// [`BalancedSharding`]: crate::clients::producer_sharding::BalancedSharding
/// [`ErrorCallback`]: crate::clients::producer_error_callback::ErrorCallback
/// [`OrderedSharding`]: crate::clients::producer_sharding::OrderedSharding
/// [`background()`]: crate::clients::producer_builder::IggyProducerBuilder::background
/// [`build()`]: crate::clients::producer_builder::IggyProducerBuilder::build
/// [`create_stream_if_not_exists()`]: crate::clients::producer_builder::IggyProducerBuilder::create_stream_if_not_exists
/// [`create_topic_if_not_exists()`]: crate::clients::producer_builder::IggyProducerBuilder::create_topic_if_not_exists
/// [`direct()`]: crate::clients::producer_builder::IggyProducerBuilder::direct
/// [`do_not_create_stream_if_not_exists()`]: crate::clients::producer_builder::IggyProducerBuilder::do_not_create_stream_if_not_exists
/// [`do_not_create_topic_if_not_exists()`]: crate::clients::producer_builder::IggyProducerBuilder::do_not_create_topic_if_not_exists
/// [`encryptor()`]: crate::clients::producer_builder::IggyProducerBuilder::encryptor
/// [`idempotent()`]: crate::clients::producer_builder::IggyProducerBuilder::idempotent
/// [`next_producer_id`]: iggy_common::MessageClient::next_producer_id
/// [`partitioner()`]: crate::clients::producer_builder::IggyProducerBuilder::partitioner
/// [`partitioning()`]: crate::clients::producer_builder::IggyProducerBuilder::partitioning
/// [`stream()`]: crate::clients::producer_builder::IggyProducerBuilder::stream
/// [`topic()`]: crate::clients::producer_builder::IggyProducerBuilder::topic
/// [`without_encryptor()`]: crate::clients::producer_builder::IggyProducerBuilder::without_encryptor
/// [`without_partitioner()`]: crate::clients::producer_builder::IggyProducerBuilder::without_partitioner
/// [`without_partitioning()`]: crate::clients::producer_builder::IggyProducerBuilder::without_partitioning
pub struct IggyProducer {
    core: Arc<ProducerCore>,
    dispatcher: Option<ProducerDispatcher>,
    _heartbeat: Option<Arc<HeartbeatOwner>>,
}

// Callers move a producer into spawned tasks, so a new field must not take Send or Sync away.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<IggyProducer>();
};

impl Drop for IggyProducer {
    fn drop(&mut self) {
        self.core.topic_orders.cancel_refresh();
    }
}

impl IggyProducer {
    #[expect(
        clippy::too_many_arguments,
        reason = "the only caller is IggyProducerBuilder::build, which passes each of its \
                  options once, so a params struct would repeat the builder"
    )]
    pub(crate) fn new(
        client: Arc<ClientWrapper>,
        stream: Identifier,
        stream_name: String,
        topic: Identifier,
        topic_name: String,
        partitioning: Option<Partitioning>,
        encryptor: Option<Arc<EncryptorKind>>,
        partitioner: Option<Arc<dyn Partitioner>>,
        create_stream_if_not_exists: bool,
        create_topic_if_not_exists: bool,
        topic_partitions_count: u32,
        topic_message_expiry: IggyExpiry,
        topic_max_size: MaxTopicSize,
        topic_durability: Durability,
        mode: SendMode,
        idempotent: bool,
        heartbeat: Option<Arc<HeartbeatOwner>>,
    ) -> Self {
        let core = Arc::new(ProducerCore {
            initialized: AtomicBool::new(false),
            client,
            stream_id: Arc::new(stream),
            stream_name,
            topic_id: Arc::new(topic),
            topic_name,
            partitioning: partitioning.map(Arc::new),
            encryptor,
            partitioner,
            create_stream_if_not_exists,
            create_topic_if_not_exists,
            topic_partitions_count,
            topic_message_expiry,
            topic_max_size,
            topic_durability,
            default_partitioning: Arc::new(Partitioning::balanced()),
            linger_origin: Instant::now(),
            last_sent_at: Arc::new(AtomicU64::new(0)),
            uncertain_operations: Mutex::default(),
            write_retries_ended: watch::Sender::new(None),
            last_refusals: LastRefusals::default(),
            count_lookups: CountLookups::default(),
            topic_orders: TopicOrders::default(),
            direct_config: match mode {
                SendMode::Direct(ref cfg) => Some(cfg.clone()),
                SendMode::Background(_) => None,
            },
            idempotence: idempotent.then(Idempotence::default),
        });
        let dispatcher = match mode {
            SendMode::Background(cfg) => Some(ProducerDispatcher::new(core.clone(), cfg)),
            SendMode::Direct(_) => None,
        };

        Self {
            core,
            dispatcher,
            _heartbeat: heartbeat,
        }
    }

    /// Returns the identifier of the stream this producer appends to.
    pub fn stream(&self) -> &Identifier {
        &self.core.stream_id
    }

    /// Returns the identifier of the topic this producer appends to.
    pub fn topic(&self) -> &Identifier {
        &self.core.topic_id
    }

    /// Initializes the producer and makes it ready to send messages.
    ///
    /// This must be called before the first send. Calling it again after successful initialization
    /// does nothing and returns immediately.
    ///
    /// Initialization ensures that:
    /// - the stream exists, creating it when `create_stream_if_not_exists` is set (the default).
    /// - the topic exists, creating it when `create_topic_if_not_exists` is set (the default), with
    ///   the partitions count, message expiry and max size passed to
    ///   [`IggyProducerBuilder::create_topic_if_not_exists`](crate::clients::producer_builder::IggyProducerBuilder::create_topic_if_not_exists).
    ///   Message durability comes from
    ///   [`IggyProducerBuilder::topic_durability`](crate::clients::producer_builder::IggyProducerBuilder::topic_durability).
    ///   `Durability::Persisted` also provides crash-safe retry receipts. Other settings come from
    ///   [`TopicCreateOptions::default`].
    ///
    /// # Errors
    ///
    /// - [`IggyError::StreamNameNotFound`], [`IggyError::StreamIdNotFound`] or [`IggyError::TopicNameNotFound`],
    ///   [`IggyError::TopicIdNotFound`] when the stream or the topic still does not exist once the retries are
    ///   exhausted.
    /// - Any other error the server raised while looking up or creating the stream or the topic.
    pub async fn init(&self) -> Result<(), IggyError> {
        self.core.init().await
    }

    /// Sends `messages` to the stream and topic this producer was built for, with the partitioning it
    /// was built with.
    ///
    /// What a returned `Ok` tells you depends on the send mode:
    ///
    /// | | `direct` producer | `background` producer |
    /// | --- | --- | --- |
    /// | the call returns | once the server has answered every request the batch was split into | once the batch is queued on a worker |
    /// | `Ok` means | the server returned success for every request | the messages were accepted into a worker queue, nothing more |
    /// | confirmations | normally one per request, in order, but legacy servers may return none | always empty |
    /// | a write that fails | comes back as [`IggyError::ProducerSendFailed`] | goes to [`error_callback`] later |
    ///
    /// An empty `messages` vector is a no-op in both modes and returns an empty confirmation list.
    ///
    /// A binary send keeps the caller sign-in it started with across every chunk. Background
    /// sends capture it before waiting for buffer capacity. A later caller sign-in, sign-out, or
    /// disconnect fails unsent work with [`IggyError::Unauthenticated`], through the error callback
    /// for queued batches. Automatic session recovery keeps that work eligible to send. A request
    /// that may already have applied keeps its uncertain outcome.
    ///
    /// # Confirmations
    ///
    /// A [`SendMessagesConfirmationResponse`] names the partition a chunk of the batch landed in and
    /// the `base_offset` its first message was given.
    /// An offset is a position, not an identity. An application resend may
    /// commit the same messages at another offset, see
    /// [Retrying and what a failure means](IggyProducer#retrying-and-what-a-failure-means).
    /// Confirmed sends follow the topic's durability policy; Persisted also waits
    /// for recoverable storage on a quorum.
    ///
    /// # How long the call takes
    ///
    /// Both modes can wait:
    ///
    /// - A `direct` send first waits out whatever is left of [`DirectConfig::linger_time`] since the
    ///   previous send, then awaits its requests one after another, so it returns no earlier than the
    ///   last one is written.
    /// - A `background` send waits when the dispatcher has no room for the batch, which
    ///   [`failure_mode`] configures. The default [`BackpressureMode::Block`] waits for as long as it
    ///   takes. It can wait on the queue of the worker it was routed to as well, which holds 256
    ///   queued sends.
    ///
    /// # Errors
    ///
    /// A `direct` producer wraps a send failure in [`IggyError::ProducerSendFailed`]. The cause can be
    /// an encryption or partitioning failure before sending, a server rejection,
    /// or [`IggyError::OperationUncertain`] when a binary chunk may have committed.
    /// [`IggyError::LaneBlocked`] identifies the operation that blocked the latest attempt.
    /// Check `uncertain` for messages that an earlier attempt may have committed.
    ///
    /// A `background` producer only reports what queueing the batch ran into:
    /// [`IggyError::ProducerClosed`] after [`shutdown()`](Self::shutdown),
    /// [`IggyError::BackgroundSendBufferOverflow`] or [`IggyError::BackgroundSendTimeout`] under
    /// back pressure, and [`IggyError::BackgroundSendError`] when a worker is gone. A batch larger
    /// than [`max_buffer_size`] always fails with [`IggyError::BackgroundSendBufferOverflow`],
    /// however idle the producer is. Failures of the write itself reach [`error_callback`] instead,
    /// which drops the messages unless it is implemented to keep them.
    ///
    /// [`BackpressureMode::Block`]: crate::clients::producer_config::BackpressureMode::Block
    /// [`error_callback`]: crate::clients::producer_config::BackgroundConfig::error_callback
    /// [`failure_mode`]: crate::clients::producer_config::BackgroundConfig::failure_mode
    /// [`max_buffer_size`]: crate::clients::producer_config::BackgroundConfig::max_buffer_size
    pub async fn send(
        &self,
        messages: Vec<IggyMessage>,
    ) -> Result<SendMessagesResponse, IggyError> {
        self.send_with_partitioning(messages, None).await
    }

    /// Sends one message.
    ///
    /// This has the same mode-dependent confirmation, backpressure, retry, and error semantics as
    /// [`IggyProducer::send`].
    ///
    /// # Errors
    ///
    /// The errors of [`Self::send`].
    pub async fn send_one(&self, message: IggyMessage) -> Result<SendMessagesResponse, IggyError> {
        self.send(vec![message]).await
    }

    /// Sends `messages` to the partition `partitioning` selects, overriding the partitioning this
    /// producer was built with for this call only. `None` falls back to that configured
    /// partitioning.
    ///
    /// A [`partitioner()`](crate::clients::producer_builder::IggyProducerBuilder::partitioner) still
    /// wins over the argument, since it computes the partition from the messages themselves.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::send`].
    pub async fn send_with_partitioning(
        &self,
        messages: Vec<IggyMessage>,
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendMessagesResponse, IggyError> {
        self.send_to(
            self.core.stream_id.clone(),
            self.core.topic_id.clone(),
            messages,
            partitioning,
        )
        .await
    }

    /// Sends `messages` to any stream and topic, not only the pair this producer was built for.
    ///
    /// The target has to exist, since [`init()`](Self::init) only creates the producer's own stream
    /// and topic. Everything else stays in force: encryption, partitioning, retries, and for a
    /// `background` producer the routing to a worker [`Shard`].
    ///
    /// With `OrderedSharding`, sends by name and ID share a queue for the same topic. `BalancedSharding` can reorder them. After five seconds the next send starts a background identity check. Existing queues remain usable if that check fails, so a rename can go undetected until a lookup succeeds. A route change forces a fresh check. A verified separate queue can survive that check timing out, but a shared queue must still match the route epoch.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::send`]. A missing target fails the write. If a new spelling could
    /// refer to a topic with pending batches and the server cannot confirm it before the
    /// deadline, the producer returns the lookup error without queuing the messages. When a rename joins separate queues or splits a shared queue, a timeout waiting for the affected batches to drain returns [`IggyError::TransientNotAccepted`].
    ///
    /// [`Shard`]: crate::clients::producer_sharding::Shard
    pub async fn send_to(
        &self,
        stream: Arc<Identifier>,
        topic: Arc<Identifier>,
        messages: Vec<IggyMessage>,
        partitioning: Option<Arc<Partitioning>>,
    ) -> Result<SendMessagesResponse, IggyError> {
        if messages.is_empty() {
            trace!("No messages to send.");
            return Ok(no_confirmations());
        }

        let lineage = self.core.client.operation_lineage();
        with_binary_lineage(lineage, async {
            // A background send that finds room in the queue waits for nothing, and neither does a
            // direct send whose encryption or partitioner fails. A caller that sends in a loop
            // would never yield, and a `timeout` around the loop would never fire.
            tokio::task::coop::consume_budget().await;
            match &self.dispatcher {
                Some(disp) => {
                    let topic_order = self.core.topic_order(&stream, &topic).await?;
                    disp.dispatch_in_order_of(topic_order, messages, stream, topic, partitioning)
                        .await
                        .map(|()| no_confirmations())
                }
                None => {
                    self.core
                        .send_internal(&stream, &topic, messages, partitioning)
                        .await
                }
            }
        })
        .await
    }

    /// Ends the retries of background writes, as [`shutdown()`](Self::shutdown) does first: a
    /// write that fails from then on goes to the error callback at once, with the sends that wait
    /// behind it in its partition. A refused write keeps
    /// its buffer space while it retries, so a send that waits for that space can wait until the
    /// partition accepts. A caller that shares the producer calls this before it waits for its
    /// other senders to finish. A direct producer has no background writes, so this does
    /// nothing for it.
    pub fn end_write_retries(&self) {
        if self.dispatcher.is_some() {
            self.core.end_write_retries();
        }
    }

    /// Shuts the producer down.
    ///
    /// For a background producer, this drains the dispatcher queues, flushes the remaining shard
    /// buffers, waits for writes and error callbacks to finish, and then returns. Stop every sender
    /// first: a send racing the shutdown can be queued after the drain and is lost without an error.
    /// Dropping a background producer instead provides no such guarantee and can lose buffered
    /// messages.
    ///
    /// A direct producer has nothing buffered, so calling `shutdown()` is a no-op.
    pub async fn shutdown(mut self) {
        self.core.topic_orders.cancel_refresh();
        if let Some(dispatcher) = self.dispatcher.take() {
            dispatcher.shutdown().await;
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    reason = "test code discards the results that it does not assert on, reuses names for each step and holds guards until its last check"
)]
mod tests {
    use super::{
        IggyProducer, PartitionBatch, PartitionSendError, ProducerCoreBackend, SendTarget,
    };
    use crate::client_wrappers::client_wrapper::ClientWrapper;
    use crate::clients::client::IggyClient;
    use crate::clients::producer_builder::IggyProducerBuilder;
    use crate::clients::producer_config::{BackgroundConfig, DirectConfig};
    use crate::clients::producer_error_callback::{ErrorCallback, ErrorCtx};
    use crate::clients::producer_idempotence::RESENDS;
    use crate::clients::producer_sharding::ShardMessage;
    use crate::driver::with_deadline;
    use crate::http::http_client::HttpClient;
    use crate::links::OPERATION_TIMEOUT;
    use crate::links::fake_cluster::{
        Answer, FakeCluster, connected, endpoint, eventually, topic_body,
    };
    use crate::tcp::tcp_client::TcpClient;
    use bytes::Bytes;
    use iggy_binary_protocol::batch::BatchHeader;
    use iggy_binary_protocol::codes::{
        CREATE_STREAM_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_STREAM_CODE, GET_TOPIC_CODE,
        LOGIN_REGISTER_CODE, SEND_MESSAGES_CODE,
    };
    use iggy_binary_protocol::requests::messages::SendMessagesHeader;
    use iggy_binary_protocol::responses::messages::{
        PartitionEpochRouteResponse, SendMessagesConfirmationResponse,
        SendMessagesResponse as WireSendMessagesResponse,
    };
    use iggy_binary_protocol::responses::streams::StreamResponse;
    use iggy_binary_protocol::{WireDecode, WireEncode, WireName, WireOptions, WirePartitioning};
    use iggy_common::{
        Aes256GcmEncryptor, BatchProducer, Client, EncryptorKind, HttpClientConfig, Identifier,
        IggyDuration, IggyError, IggyMessage, PartitionContext, Partitioner, Partitioning,
        PartitioningKind, Sizeable, UserClient,
    };
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::{Instant, sleep};

    async fn connected_producer() -> (Arc<FakeCluster>, IggyProducer) {
        let cluster = FakeCluster::new(1);
        *cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
            incarnation: 7,
            configuration_epoch: 0,
            metadata_op: 11,
            view: 0,
            partitions_count: 1,
            primary_replica: 0,
        });
        let client = TcpClient::from_links(connected(&cluster, 1).await);
        let producer = producer_on(Arc::new(ClientWrapper::Tcp(client)));
        (cluster, producer)
    }

    fn producer_on(client: Arc<ClientWrapper>) -> IggyProducer {
        producer_batching(client, 1)
    }

    fn producer_batching(client: Arc<ClientWrapper>, batch_length: u32) -> IggyProducer {
        IggyProducerBuilder::new(
            client,
            Identifier::numeric(1).unwrap(),
            "stream".to_owned(),
            Identifier::numeric(1).unwrap(),
            "topic".to_owned(),
            None,
            None,
        )
        .partitioning(Partitioning::partition_id(0))
        .direct(DirectConfig::builder().batch_length(batch_length).build())
        .build()
    }

    fn message(payload: &'static [u8]) -> IggyMessage {
        IggyMessage::builder()
            .payload(Bytes::from_static(payload))
            .build()
            .unwrap()
    }

    fn confirmation(base_offset: u64) -> Answer {
        confirmation_on(0, base_offset)
    }

    fn confirmation_on(partition_id: u32, base_offset: u64) -> Answer {
        let body = WireSendMessagesResponse {
            confirmations: vec![SendMessagesConfirmationResponse {
                stream_id: 1,
                topic_id: 1,
                partition_id,
                base_offset,
            }],
        }
        .to_bytes()
        .to_vec();
        Answer::CommitBody(base_offset + 1, body)
    }

    /// Resolves `op` the way an application does, through the producer's client.
    async fn resolve(producer: &IggyProducer, op: u64) -> Result<(), IggyError> {
        producer
            .core
            .client
            .resolve_operation(op, (Instant::now() + OPERATION_TIMEOUT).into_std())
            .await
    }

    #[derive(Debug)]
    struct FailedBatches(flume::Sender<ErrorCtx>);

    impl ErrorCallback for FailedBatches {
        fn call(&self, ctx: ErrorCtx) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
            let sender = self.0.clone();
            Box::pin(async move {
                sender.send(ctx).unwrap();
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_confirmed_chunk_when_signing_in_should_end_the_unsent_tail_lineage() {
        let (cluster, producer) = connected_producer().await;
        let producer = Arc::new(producer);
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [confirmation(0), confirmation(1)],
        );
        cluster.hold(SEND_MESSAGES_CODE);
        let pending = tokio::spawn({
            let producer = Arc::clone(&producer);
            async move {
                producer
                    .send(vec![message(b"first"), message(b"tail")])
                    .await
            }
        });
        eventually("the first chunk arrives", || {
            cluster.count(SEND_MESSAGES_CODE) == 1
        })
        .await;
        producer
            .core
            .client
            .login_user("iggy", "iggy")
            .await
            .unwrap();
        cluster.release(SEND_MESSAGES_CODE);

        let Err(IggyError::ProducerSendFailed {
            cause,
            failed,
            uncertain,
            committed,
            ..
        }) = pending.await.unwrap()
        else {
            panic!("the old operation must return its unsent tail");
        };
        assert_eq!(*cause, IggyError::Unauthenticated);
        assert_eq!(uncertain, 0);
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].payload, Bytes::from_static(b"tail"));
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].base_offset, 0);
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_initialization_when_signing_in_should_end_the_creation_lineage() {
        let (cluster, mut producer) = connected_producer().await;
        Arc::get_mut(&mut producer.core).unwrap().stream_id =
            Arc::new(Identifier::named("stream").unwrap());
        cluster.script(
            &endpoint(0),
            CREATE_STREAM_CODE,
            [Answer::CommitBody(
                1,
                StreamResponse {
                    id: 1,
                    created_at: 0,
                    topics_count: 0,
                    size_bytes: 0,
                    messages_count: 0,
                    name: WireName::new("stream").unwrap(),
                    options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                }
                .to_bytes()
                .to_vec(),
            )],
        );
        cluster.script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(1))]);
        cluster.hold(GET_STREAM_CODE);
        let producer = Arc::new(producer);
        let pending = tokio::spawn({
            let producer = Arc::clone(&producer);
            async move { producer.init().await }
        });
        eventually("the stream lookup arrives", || {
            cluster.count(GET_STREAM_CODE) == 1
        })
        .await;
        producer
            .core
            .client
            .login_user("iggy", "iggy")
            .await
            .unwrap();
        cluster.release(GET_STREAM_CODE);

        assert_eq!(
            pending.await.unwrap().unwrap_err(),
            IggyError::Unauthenticated
        );
        assert_eq!(cluster.count(CREATE_STREAM_CODE), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn given_queued_batches_when_signing_in_should_never_merge_different_lineages() {
        let (cluster, mut producer) = connected_producer().await;
        Arc::get_mut(&mut producer.core).unwrap().direct_config = None;
        let (failures, received) = flume::unbounded();
        producer.dispatcher = Some(super::ProducerDispatcher::new(
            Arc::clone(&producer.core),
            BackgroundConfig::builder()
                .batch_length(2)
                .batch_size(0)
                .linger_time(IggyDuration::new(Duration::from_secs(60)))
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        ));
        cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [confirmation(0)]);
        producer.send(vec![message(b"old")]).await.unwrap();
        producer
            .core
            .client
            .login_user("iggy", "iggy")
            .await
            .unwrap();
        producer.send(vec![message(b"new")]).await.unwrap();
        producer.shutdown().await;

        let failure = received.try_recv().expect("the old queued batch must fail");
        assert_eq!(*failure.cause, IggyError::Unauthenticated);
        assert_eq!(failure.messages.len(), 1);
        assert_eq!(failure.messages[0].payload, Bytes::from_static(b"old"));
        assert!(received.try_recv().is_err());
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 1);
        let (size, body) = sends[0].body.split_first_chunk().unwrap();
        assert_eq!(
            SendMessagesHeader::decode_from(&body[..u32::from_le_bytes(*size) as usize])
                .unwrap()
                .messages_count,
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_backpressure_when_signing_in_should_keep_the_waiting_batch_lineage() {
        let (cluster, mut producer) = connected_producer().await;
        Arc::get_mut(&mut producer.core).unwrap().direct_config = None;
        let batch = ShardMessage {
            stream: Arc::clone(&producer.core.stream_id),
            topic: Arc::clone(&producer.core.topic_id),
            messages: vec![message(b"old")],
            partitioning: None,
        };
        let (failures, received) = flume::unbounded();
        producer.dispatcher = Some(super::ProducerDispatcher::new(
            Arc::clone(&producer.core),
            BackgroundConfig::builder()
                .batch_length(1)
                .max_buffer_size(batch.get_size_bytes())
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        ));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [confirmation(0), confirmation(1)],
        );
        cluster.hold(SEND_MESSAGES_CODE);
        producer.send(vec![message(b"old")]).await.unwrap();
        eventually("the charged batch arrives", || {
            cluster.count(SEND_MESSAGES_CODE) == 1
        })
        .await;
        let waiting = producer.send(vec![message(b"old")]);
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        producer
            .core
            .client
            .login_user("iggy", "iggy")
            .await
            .unwrap();
        cluster.release(SEND_MESSAGES_CODE);
        waiting.await.unwrap();
        let failure = tokio::time::timeout(
            crate::links::fake_cluster::TEST_BUDGET,
            received.recv_async(),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(*failure.cause, IggyError::Unauthenticated);
        assert_eq!(failure.messages.len(), 1);
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_queued_batches_when_recovering_should_preserve_their_lineage() {
        let (cluster, mut producer) = connected_producer().await;
        Arc::get_mut(&mut producer.core).unwrap().direct_config = None;
        let (failures, received) = flume::unbounded();
        producer.dispatcher = Some(super::ProducerDispatcher::new(
            Arc::clone(&producer.core),
            BackgroundConfig::builder()
                .batch_length(2)
                .batch_size(0)
                .linger_time(IggyDuration::new(crate::links::fake_cluster::TEST_BUDGET))
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        ));
        producer.send(vec![message(b"old")]).await.unwrap();
        *cluster.session.lock().unwrap() = None;
        cluster.drop_connections(&endpoint(0));
        eventually("automatic sign-in restores the session", || {
            cluster.count(LOGIN_REGISTER_CODE) == 2
        })
        .await;
        producer.send(vec![message(b"new")]).await.unwrap();
        producer.shutdown().await;

        assert!(received.try_recv().is_err());
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 1);
        let (size, body) = sends[0].body.split_first_chunk().unwrap();
        assert_eq!(
            SendMessagesHeader::decode_from(&body[..u32::from_le_bytes(*size) as usize])
                .unwrap()
                .messages_count,
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_unanswered_background_batch_when_signing_in_should_keep_its_lineage_uncertain()
     {
        let (cluster, mut producer) = connected_producer().await;
        Arc::get_mut(&mut producer.core).unwrap().direct_config = None;
        let (failures, received) = flume::unbounded();
        producer.dispatcher = Some(super::ProducerDispatcher::new(
            Arc::clone(&producer.core),
            BackgroundConfig::builder()
                .batch_length(1)
                .error_callback(Arc::new(Box::new(FailedBatches(failures))))
                .build(),
        ));
        cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [Answer::Silence]);
        producer.send(vec![message(b"old")]).await.unwrap();
        eventually("the batch may have applied", || {
            cluster.count(SEND_MESSAGES_CODE) == 1
        })
        .await;
        producer
            .core
            .client
            .login_user("iggy", "iggy")
            .await
            .unwrap();
        producer.shutdown().await;

        let failure = received.try_recv().unwrap();
        assert!(
            matches!(*failure.cause, IggyError::OperationUncertain(_)),
            "{failure:?}"
        );
        assert_eq!(failure.messages.len(), 1);
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
    }

    fn sent_partition(body: &[u8]) -> WirePartitioning {
        let (metadata_length, body) = body.split_first_chunk().unwrap();
        SendMessagesHeader::decode_from(&body[..u32::from_le_bytes(*metadata_length) as usize])
            .unwrap()
            .partitioning
    }

    fn sent_producer(body: &[u8]) -> Option<BatchProducer> {
        let (metadata_length, body) = body.split_first_chunk().unwrap();
        BatchHeader::decode(&body[u32::from_le_bytes(*metadata_length) as usize..])
            .unwrap()
            .producer
    }

    fn sent_producers(cluster: &FakeCluster) -> Vec<BatchProducer> {
        cluster
            .received(SEND_MESSAGES_CODE)
            .iter()
            .map(|received| sent_producer(&received.body).expect("a producer section"))
            .collect()
    }

    fn idempotent_producer(client: Arc<ClientWrapper>, partitioning: Partitioning) -> IggyProducer {
        IggyProducerBuilder::new(
            client,
            Identifier::numeric(1).unwrap(),
            "stream".to_owned(),
            Identifier::numeric(1).unwrap(),
            "topic".to_owned(),
            None,
            None,
        )
        .partitioning(partitioning)
        .direct(DirectConfig::builder().batch_length(1).build())
        .idempotent()
        .build()
    }

    fn producer(producer_id: u64, epoch: u16, base_sequence: u32) -> BatchProducer {
        BatchProducer::new(producer_id, epoch, base_sequence).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_idempotent_producer_when_sending_chunks_should_number_them_in_order() {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [confirmation(0), confirmation(1), confirmation(2)],
        );

        producer_under_test
            .send(vec![message(b"1"), message(b"2")])
            .await
            .unwrap();
        producer_under_test.send(vec![message(b"3")]).await.unwrap();

        let sent = sent_producers(&cluster);
        let id = sent[0].producer_id();
        assert_eq!(
            sent,
            [producer(id, 0, 0), producer(id, 0, 1), producer(id, 0, 2)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_topic_named_by_number_and_by_name_when_sending_idempotently_should_use_two_producer_ids()
     {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [confirmation(0), confirmation(1)],
        );

        producer_under_test.send(vec![message(b"1")]).await.unwrap();
        producer_under_test
            .send_to(
                Arc::new(Identifier::named("stream").unwrap()),
                Arc::new(Identifier::named("topic").unwrap()),
                vec![message(b"2")],
                None,
            )
            .await
            .unwrap();

        // One id for both would send sequence 0 twice, and the partition would
        // answer the second chunk with the offset of the first.
        let sent = sent_producers(&cluster);
        assert_eq!(sent.len(), 2);
        assert_ne!(sent[0].producer_id(), sent[1].producer_id());
        assert_eq!(
            sent,
            [
                producer(sent[0].producer_id(), 0, 0),
                producer(sent[1].producer_id(), 0, 0)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_idempotent_producer_when_its_session_is_replaced_should_keep_its_producer_id()
    {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                confirmation(0),
                Answer::Refuse(IggyError::StaleClient),
                confirmation(1),
            ],
        );

        producer_under_test.send(vec![message(b"1")]).await.unwrap();
        let first_session = *cluster.session.lock().unwrap();
        assert!(producer_under_test.send(vec![message(b"2")]).await.is_err());
        producer_under_test.send(vec![message(b"3")]).await.unwrap();

        assert_ne!(*cluster.session.lock().unwrap(), first_session);
        let sent = sent_producers(&cluster);
        assert_eq!(sent.len(), 3);
        assert!(
            sent.iter()
                .all(|section| section.producer_id() == sent[0].producer_id()),
            "{sent:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_partition_that_lost_the_producer_when_sending_should_start_the_next_epoch() {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                confirmation(0),
                Answer::Refuse(IggyError::ProducerUnknown),
                confirmation(1),
            ],
        );

        producer_under_test
            .send(vec![message(b"1"), message(b"2")])
            .await
            .unwrap();

        let sent = sent_producers(&cluster);
        let id = sent[0].producer_id();
        assert_eq!(
            sent,
            [producer(id, 0, 0), producer(id, 0, 1), producer(id, 1, 0)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_send_dropped_before_its_outcome_when_sending_the_next_chunk_should_start_the_next_epoch()
     {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [Answer::Silence]);

        let dropped = tokio::time::timeout(
            Duration::from_secs(1),
            producer_under_test.send(vec![message(b"old")]),
        )
        .await;
        assert!(dropped.is_err(), "the app timeout drops the send");
        // A new session no longer holds the dropped send, so nothing blocks the next one.
        let client = &plain.core.client;
        client.disconnect().await.unwrap();
        client.connect().await.unwrap();
        cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [confirmation(0)]);

        producer_under_test
            .send(vec![message(b"new")])
            .await
            .unwrap();

        // The old section would make the partition answer the new chunk with
        // the offset of the dropped one.
        let sent = sent_producers(&cluster);
        let id = sent[0].producer_id();
        assert_eq!(sent, [producer(id, 0, 0), producer(id, 1, 0)]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_uncertain_chunk_when_sending_idempotently_should_resend_the_same_producer() {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Silence, confirmation(0), confirmation(1)],
        );

        let response = producer_under_test
            .send(vec![message(b"1"), message(b"2")])
            .await
            .unwrap();

        assert_eq!(response.confirmations.len(), 2);
        let sent = sent_producers(&cluster);
        let id = sent[0].producer_id();
        let (resends, rest) = sent.split_at(sent.len() - 1);
        assert!(resends.len() >= 2, "{sent:?}");
        assert!(
            resends.iter().all(|sent| *sent == producer(id, 0, 0)),
            "{sent:?}"
        );
        assert_eq!(rest, [producer(id, 0, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_chunk_that_no_resend_answers_when_sending_idempotently_should_return_the_unknown_outcome()
     {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            std::iter::repeat_with(|| Answer::Silence).take(1000),
        );

        let sent = tokio::time::timeout(
            (u32::try_from(RESENDS).unwrap() + 2) * OPERATION_TIMEOUT,
            producer_under_test.send(vec![message(b"1")]),
        )
        .await
        .expect("a direct send ends with its last resend");

        let Err(IggyError::ProducerSendFailed {
            cause, uncertain, ..
        }) = sent
        else {
            panic!("no answer proves the commit: {sent:?}");
        };
        let IggyError::OperationUncertain(op) = *cause else {
            panic!("{cause:?}");
        };
        assert_eq!(uncertain, 1);
        assert!(
            producer_under_test.core.client.retains_operation(op),
            "the caller can still resolve the last resend"
        );
        let sent = sent_producers(&cluster);
        let id = sent[0].producer_id();
        assert!(
            sent.iter().all(|sent| *sent == producer(id, 0, 0)),
            "{sent:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_fenced_producer_when_sending_again_should_refuse_without_a_request() {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Refuse(IggyError::ProducerEpochFenced)],
        );

        for _ in 0..2 {
            let Err(IggyError::ProducerSendFailed { cause, .. }) =
                producer_under_test.send(vec![message(b"1")]).await
            else {
                panic!("a fenced producer must fail");
            };
            assert_eq!(*cause, IggyError::ProducerEpochFenced);
        }
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_uncertain_chunk_when_another_partition_moves_the_epoch_should_resend_the_same_producer()
     {
        let (cluster, plain) = connected_producer().await;
        cluster
            .route
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .partitions_count = 2;
        let producer_under_test = Arc::new(idempotent_producer(
            plain.core.client.clone(),
            Partitioning::partition_id(0),
        ));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                Answer::Silence,
                Answer::Refuse(IggyError::ProducerSequenceOutOfOrder),
                confirmation(0),
            ],
        );
        let uncertain = tokio::spawn({
            let producer = Arc::clone(&producer_under_test);
            async move { producer.send(vec![message(b"uncertain")]).await }
        });
        eventually("the first chunk arrives", || {
            cluster.count(SEND_MESSAGES_CODE) == 1
        })
        .await;

        let refused = producer_under_test
            .send_with_partitioning(
                vec![message(b"refused")],
                Some(Arc::new(Partitioning::partition_id(1))),
            )
            .await;

        assert!(refused.is_err(), "{refused:?}");
        uncertain.await.unwrap().unwrap();
        let sends = cluster.received(SEND_MESSAGES_CODE);
        let id = sent_producer(&sends[0].body).unwrap().producer_id();
        let first_partition: Vec<_> = sends
            .iter()
            .filter(|sent| sent_partition(&sent.body) == WirePartitioning::PartitionId(0))
            .map(|sent| sent_producer(&sent.body).unwrap())
            .collect();
        assert!(first_partition.len() >= 2, "{first_partition:?}");
        assert!(
            first_partition
                .iter()
                .all(|sent| *sent == producer(id, 0, 0)),
            "{first_partition:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_uncertain_chunk_when_its_resend_is_refused_should_report_an_unknown_outcome()
    {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                Answer::Silence,
                Answer::Refuse(IggyError::ProducerEpochFenced),
            ],
        );

        let Err(IggyError::ProducerSendFailed {
            cause, uncertain, ..
        }) = producer_under_test.send(vec![message(b"1")]).await
        else {
            panic!("the resend must fail");
        };

        assert_eq!(*cause, IggyError::TransientNotCommitted);
        assert_eq!(uncertain, 1);
        assert!(producer_under_test.send(vec![message(b"2")]).await.is_err());
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 2, "the fence holds");
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_uncertain_chunk_when_the_partition_lost_the_producer_should_report_an_unknown_outcome()
     {
        let (cluster, plain) = connected_producer().await;
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::partition_id(0));
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                Answer::Silence,
                Answer::Refuse(IggyError::ProducerUnknown),
                confirmation(0),
            ],
        );

        let Err(IggyError::ProducerSendFailed { cause, .. }) =
            producer_under_test.send(vec![message(b"1")]).await
        else {
            panic!("the resend must fail");
        };
        producer_under_test.send(vec![message(b"2")]).await.unwrap();

        // The first send can have landed, so the chunk never goes at a new
        // epoch. The next chunk starts one, so it never follows a hole.
        assert_eq!(*cause, IggyError::TransientNotCommitted);
        let sent = sent_producers(&cluster);
        let id = sent[0].producer_id();
        assert_eq!(
            sent,
            [producer(id, 0, 0), producer(id, 0, 0), producer(id, 1, 0)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_balanced_partitioning_when_sending_idempotently_should_pick_each_partition_first()
     {
        let (cluster, plain) = connected_producer().await;
        cluster
            .route
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .partitions_count = 2;
        cluster.script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(2))]);
        let producer_under_test =
            idempotent_producer(plain.core.client.clone(), Partitioning::balanced());
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                confirmation_on(0, 0),
                confirmation_on(1, 0),
                confirmation_on(0, 1),
            ],
        );

        producer_under_test
            .send(vec![message(b"1"), message(b"2"), message(b"3")])
            .await
            .unwrap();

        let sends = cluster.received(SEND_MESSAGES_CODE);
        let partitions: Vec<WirePartitioning> = sends
            .iter()
            .map(|sent| sent_partition(&sent.body))
            .collect();
        assert_eq!(
            partitions,
            [
                WirePartitioning::PartitionId(0),
                WirePartitioning::PartitionId(1),
                WirePartitioning::PartitionId(0),
            ]
        );
        let sent = sent_producers(&cluster);
        let id = sent[0].producer_id();
        assert_eq!(
            sent,
            [producer(id, 0, 0), producer(id, 0, 0), producer(id, 0, 1)]
        );
        assert_eq!(cluster.count(GET_TOPIC_CODE), 1, "the count is read once");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_balanced_send_blocked_by_its_producer_when_resolving_should_keep_the_chosen_partition()
     {
        let (cluster, producer) = connected_producer().await;
        cluster
            .route
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .partitions_count = 2;
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                Answer::Silence,
                confirmation(0),
                confirmation(1),
                confirmation_on(1, 0),
            ],
        );
        assert!(producer.send(vec![message(b"old")]).await.is_err());
        cluster.script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(2))]);

        for payload in [b"new".as_slice(), b"next".as_slice()] {
            producer
                .send_with_partitioning(
                    vec![message(payload)],
                    Some(Arc::new(Partitioning::balanced())),
                )
                .await
                .unwrap();
        }

        let sends = cluster.received(SEND_MESSAGES_CODE);
        let partitions: Vec<_> = sends
            .iter()
            .map(|sent| sent_partition(&sent.body))
            .collect();
        assert_eq!(
            partitions,
            [
                WirePartitioning::PartitionId(0),
                WirePartitioning::PartitionId(0),
                WirePartitioning::PartitionId(0),
                WirePartitioning::PartitionId(1)
            ]
        );
        assert_eq!(sends[0].header.request, sends[1].header.request);
        assert_ne!(sends[1].header.request, sends[2].header.request);
    }

    #[tokio::test(start_paused = true)]
    async fn test_aged_out_request_stops_producer_retries_without_minting_another_request() {
        let (cluster, producer) = connected_producer().await;
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Refuse(IggyError::RequestTooOld)],
        );

        let Err(IggyError::ProducerSendFailed {
            cause,
            failed,
            uncertain,
            ..
        }) = producer.send(vec![message(b"old")]).await
        else {
            panic!("the producer must return the unconfirmed chunk");
        };

        assert_eq!(*cause, IggyError::RequestTooOld);
        assert_eq!(failed.len(), 1);
        assert_eq!(uncertain, 0);
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
    }

    /// HTTP reports a send that may have committed as `TransientNotCommitted`.
    #[tokio::test(start_paused = true)]
    async fn given_a_chunk_with_an_unknown_outcome_when_it_fails_should_count_it_as_uncertain() {
        let (_cluster, producer) = connected_producer().await;

        let IggyError::ProducerSendFailed { uncertain, .. } = producer.core.make_failed_error(
            IggyError::TransientNotCommitted,
            vec![message(b"sent"), message(b"sent"), message(b"unsent")],
            2,
            Vec::new(),
        ) else {
            panic!("the producer must return the failed messages");
        };

        assert_eq!(uncertain, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_uncertain_tail_chunk_when_a_send_fails_should_count_only_that_chunk_as_uncertain()
     {
        const BATCH_LENGTH: u32 = 3;
        let (cluster, producer) = connected_producer().await;
        let producer = producer_batching(producer.core.client.clone(), BATCH_LENGTH);
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [confirmation(0), Answer::Silence],
        );

        let Err(IggyError::ProducerSendFailed {
            cause,
            failed,
            uncertain,
            committed,
            stream_name,
            topic_name,
        }) = producer
            .send(vec![
                message(b"1"),
                message(b"2"),
                message(b"3"),
                message(b"4"),
                message(b"5"),
            ])
            .await
        else {
            panic!("the producer must return the uncertain tail chunk");
        };

        assert!(
            matches!(*cause, IggyError::OperationUncertain(_)),
            "{cause:?}"
        );
        assert_eq!(failed.len(), 2);
        assert_eq!(uncertain, 2);
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].base_offset, 0);
        assert_eq!(stream_name.as_ref(), "stream");
        assert_eq!(topic_name.as_ref(), "topic");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_partial_send_when_a_new_call_recovers_should_replay_only_the_uncertain_chunk()
    {
        let (cluster, producer) = connected_producer().await;
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [
                confirmation(0),
                Answer::Silence,
                confirmation(1),
                confirmation(2),
            ],
        );
        let Err(IggyError::ProducerSendFailed {
            cause,
            failed,
            uncertain,
            committed,
            ..
        }) = producer
            .send(vec![
                message(b"first"),
                message(b"uncertain"),
                message(b"unsent"),
            ])
            .await
        else {
            panic!("the producer must preserve the failed tail and prior confirmation");
        };
        let op = cluster.received(SEND_MESSAGES_CODE)[1].header.request;
        assert_eq!(*cause, IggyError::OperationUncertain(op));
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].base_offset, 0);
        assert_eq!(failed.len(), 2);
        assert_eq!(uncertain, 1);
        assert_eq!(failed[0].payload, Bytes::from_static(b"uncertain"));
        assert_eq!(failed[1].payload, Bytes::from_static(b"unsent"));

        let response = producer.send(vec![message(b"later")]).await.unwrap();

        assert_eq!(resolve(&producer, op).await, Ok(()));
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 4);
        assert_eq!(sends[1].header.request, sends[2].header.request);
        assert_eq!(sends[1].body, sends[2].body);
        assert_ne!(sends[2].header.request, sends[3].header.request);
        assert_ne!(sends[2].body, sends[3].body);
        assert_eq!(response.confirmations.len(), 1);
        assert_eq!(response.confirmations[0].base_offset, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_new_call_and_the_owner_resolving_one_chunk_when_they_race_should_replay_once_and_share_the_outcome()
     {
        let (cluster, producer) = connected_producer().await;
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Silence, confirmation(0), confirmation(1)],
        );
        assert!(producer.send(vec![message(b"old")]).await.is_err());
        let op = cluster.received(SEND_MESSAGES_CODE)[0].header.request;

        // The new call is polled first, so its replay holds the lane while
        // the owner's resolve waits for it.
        let (sent, resolved) =
            tokio::join!(producer.send(vec![message(b"new")]), resolve(&producer, op));

        sent.unwrap();
        assert_eq!(resolved, Ok(()));
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 3);
        assert_eq!(sends[0].header.request, sends[1].header.request);
        assert_ne!(sends[1].header.request, sends[2].header.request);
        assert_eq!(resolve(&producer, op).await, Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn given_another_producers_blocker_when_sending_should_return_it_without_resolving() {
        let (cluster, producer) = connected_producer().await;
        let other = producer_on(producer.core.client.clone());
        cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [Answer::Silence]);
        assert!(producer.send(vec![message(b"old")]).await.is_err());
        let op = cluster.received(SEND_MESSAGES_CODE)[0].header.request;

        let Err(IggyError::ProducerSendFailed { cause, .. }) =
            other.send(vec![message(b"new")]).await
        else {
            panic!("another producer's blocker must be returned");
        };

        assert_eq!(*cause, IggyError::LaneBlocked(op));
        assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_stopped_producer_when_rebuilt_should_recover_its_previous_operation() {
        for abort_send in [false, true] {
            let (cluster, producer) = connected_producer().await;
            let client = producer.core.client.clone();
            cluster.script(
                &endpoint(0),
                SEND_MESSAGES_CODE,
                [
                    Answer::Silence,
                    confirmation(0),
                    confirmation(1),
                    confirmation(2),
                ],
            );
            let sending = tokio::spawn(async move { producer.send(vec![message(b"old")]).await });
            eventually("the stopped producer's frame should leave", || {
                cluster.count(SEND_MESSAGES_CODE) == 1
            })
            .await;
            let op = cluster.received(SEND_MESSAGES_CODE)[0].header.request;
            if abort_send {
                sending.abort();
                assert!(sending.await.unwrap_err().is_cancelled());
            } else {
                let Err(IggyError::ProducerSendFailed { cause, .. }) = sending.await.unwrap()
                else {
                    panic!("the unanswered send should stay uncertain");
                };
                assert_eq!(*cause, IggyError::OperationUncertain(op));
            }

            let restarted = producer_on(client);
            let Err(IggyError::ProducerSendFailed { cause, failed, .. }) = restarted
                .send(vec![message(b"new-first"), message(b"new-last")])
                .await
            else {
                panic!("the restarted producer must preserve its predecessor's blocker");
            };
            assert_eq!(*cause, IggyError::LaneBlocked(op));
            assert_eq!(cluster.count(SEND_MESSAGES_CODE), 1);

            resolve(&restarted, op).await.unwrap();
            let response = restarted
                .send(Arc::try_unwrap(failed).unwrap())
                .await
                .unwrap();
            assert_eq!(response.confirmations.len(), 2);
            let sends = cluster.received(SEND_MESSAGES_CODE);
            assert_eq!(sends.len(), 4);
            assert_eq!(sends[0].header.request, sends[1].header.request);
            assert_eq!(sends[0].body, sends[1].body);
            assert_ne!(sends[1].header.request, sends[2].header.request);
            assert_ne!(sends[2].header.request, sends[3].header.request);
            assert_eq!(resolve(&restarted, op).await, Ok(()));
            assert_eq!(cluster.count(SEND_MESSAGES_CODE), 4);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_still_uncertain_owned_chunk_when_sending_again_should_preserve_its_blocker() {
        let (cluster, producer) = connected_producer().await;
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Silence, Answer::Silence],
        );
        assert!(producer.send(vec![message(b"old")]).await.is_err());
        let op = cluster.received(SEND_MESSAGES_CODE)[0].header.request;
        let started = Instant::now();

        let Err(IggyError::ProducerSendFailed { cause, .. }) =
            producer.send(vec![message(b"new")]).await
        else {
            panic!("the new chunk must remain unsent");
        };

        assert_eq!(*cause, IggyError::LaneBlocked(op));
        assert!(started.elapsed() <= OPERATION_TIMEOUT);
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0].body, sends[1].body);
        assert!(producer.core.uncertain_operations().contains(&op));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_slow_resolve_of_a_blocker_when_the_resend_is_unanswered_should_end_by_one_deadline()
     {
        const RESOLVED_AFTER: Duration = Duration::from_secs(20);
        let (cluster, producer) = connected_producer().await;
        cluster.script(
            &endpoint(0),
            SEND_MESSAGES_CODE,
            [Answer::Silence, confirmation(0), Answer::Silence],
        );
        assert!(producer.send(vec![message(b"old")]).await.is_err());
        cluster.hold(SEND_MESSAGES_CODE);
        let started = Instant::now();

        let (sent, ()) = tokio::join!(producer.send(vec![message(b"new")]), async {
            sleep(RESOLVED_AFTER).await;
            cluster.release(SEND_MESSAGES_CODE);
        });

        let Err(IggyError::ProducerSendFailed { cause, .. }) = sent else {
            panic!("the unanswered resend must fail");
        };
        let sends = cluster.received(SEND_MESSAGES_CODE);
        assert_eq!(sends.len(), 3, "old chunk, its replay, new chunk");
        assert_eq!(
            *cause,
            IggyError::OperationUncertain(sends[2].header.request)
        );
        assert_eq!(started.elapsed(), OPERATION_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_outer_deadline_past_the_default_budget_when_a_send_is_unanswered_should_end_at_the_outer_deadline()
     {
        const OUTER_DEADLINE: Duration = OPERATION_TIMEOUT.saturating_mul(2);
        let (cluster, producer) = connected_producer().await;
        cluster.script(&endpoint(0), SEND_MESSAGES_CODE, [Answer::Silence]);
        let started = Instant::now();

        let result = with_deadline(
            started + OUTER_DEADLINE,
            producer.send(vec![message(b"unanswered")]),
        )
        .await;

        let Err(IggyError::ProducerSendFailed { cause, .. }) = result else {
            panic!("an unanswered send must fail");
        };
        let op = cluster.received(SEND_MESSAGES_CODE)[0].header.request;
        assert_eq!(*cause, IggyError::OperationUncertain(op));
        assert_eq!(started.elapsed(), OUTER_DEADLINE);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_no_longer_retained_chunk_when_sending_new_data_should_never_resubmit_the_old_chunk()
     {
        for reset_session in [false, true] {
            let (cluster, producer) = connected_producer().await;
            cluster.script(
                &endpoint(0),
                SEND_MESSAGES_CODE,
                [Answer::Silence, confirmation(8)],
            );
            assert!(producer.send(vec![message(b"old")]).await.is_err());
            let op = cluster.received(SEND_MESSAGES_CODE)[0].header.request;
            let client = &producer.core.client;
            if reset_session {
                client.disconnect().await.unwrap();
                client.connect().await.unwrap();
            } else {
                client.abandon_operation(op).await.unwrap();
            }
            assert_eq!(
                client
                    .resolve_operation(op, (Instant::now() + OPERATION_TIMEOUT).into_std())
                    .await,
                Err(IggyError::OperationNotRetained(op))
            );

            producer.send(vec![message(b"new")]).await.unwrap();

            let sends = cluster.received(SEND_MESSAGES_CODE);
            assert_eq!(sends.len(), 2);
            assert_ne!(sends[0].header.request, sends[1].header.request);
            assert_ne!(sends[0].body, sends[1].body);
            assert_eq!(
                sends[0].header.session != sends[1].header.session,
                reset_session
            );
            assert!(producer.core.uncertain_operations().is_empty());
        }
    }

    /// A caller holds the send future in its own state, so a large one costs every caller.
    #[test]
    fn given_a_direct_producer_when_a_send_is_created_should_hold_at_most_four_kibibytes() {
        const MAX_SEND_FUTURE_BYTES: usize = 4096;
        let producer = producer_on(Arc::new(ClientWrapper::Tcp(TcpClient::default())));

        let send = producer.send_with_partitioning(Vec::new(), None);

        let bytes = std::mem::size_of_val(&send);
        assert!(
            bytes <= MAX_SEND_FUTURE_BYTES,
            "the send future holds {bytes} bytes"
        );
    }

    #[tokio::test]
    async fn test_aged_out_request_over_http_stops_producer_retries() {
        const SEND_REQUEST_LINE: &str = "POST /streams/1/topics/1/messages ";
        const TOPIC_REQUEST_LINE: &str = "GET /streams/1/topics/1 ";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_url = format!("http://{}", listener.local_addr().unwrap());
        let request_lines = Arc::new(Mutex::new(Vec::new()));
        let server_request_lines = Arc::clone(&request_lines);
        let server = tokio::spawn(async move {
            let too_old = format!(
                r#"{{"id":{},"code":"request_too_old","reason":"Request too old","field":null}}"#,
                IggyError::RequestTooOld.as_code()
            );
            // The send to an explicit partition first reads its context from the topic details.
            let topic = crate::http::scripted_server::topic_details_json(&[(
                0,
                iggy_common::PartitionContext {
                    incarnation: 7,
                    owner_generation: 0,
                    metadata_op: 11,
                },
            )]);
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request_line = read_http_request(&mut stream).await;
                let (status, body) = if request_line.starts_with(TOPIC_REQUEST_LINE) {
                    ("200 OK", &topic)
                } else {
                    ("400 Bad Request", &too_old)
                };
                server_request_lines.lock().unwrap().push(request_line);
                let response = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = HttpClient::create(Arc::new(HttpClientConfig {
            api_url,
            jwt: Some("token".to_owned()),
            ..Default::default()
        }))
        .unwrap();
        assert_send_stops_on_request_too_old(ClientWrapper::Http(client)).await;
        server.abort();
        let request_lines = request_lines.lock().unwrap();
        assert_eq!(
            request_lines
                .iter()
                .filter(|line| line.starts_with(SEND_REQUEST_LINE))
                .count(),
            1,
            "unknown outcome must not be sent again: {request_lines:?}"
        );
        assert_eq!(request_lines.len(), 2, "{request_lines:?}");
        assert!(request_lines[0].starts_with(TOPIC_REQUEST_LINE));
    }

    /// Sends one message through a producer and asserts the
    /// send fails at once with `RequestTooOld`. Shuts the client down
    /// afterwards so a peer serving its binary connection sees it close.
    async fn assert_send_stops_on_request_too_old(client: ClientWrapper) {
        const SEND_TIMEOUT: Duration = Duration::from_secs(1);
        let producer = IggyProducerBuilder::new(
            Arc::new(client),
            Identifier::numeric(1).unwrap(),
            "stream".to_owned(),
            Identifier::numeric(1).unwrap(),
            "topic".to_owned(),
            None,
            None,
        )
        .partitioning(Partitioning::partition_id(0))
        .direct(DirectConfig::builder().build())
        .build();
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"unknown-outcome"))
            .build()
            .unwrap();
        let result = tokio::time::timeout(SEND_TIMEOUT, producer.send(vec![message]))
            .await
            .unwrap();
        let Err(IggyError::ProducerSendFailed { cause, failed, .. }) = result else {
            panic!("the producer must return an unconfirmed batch");
        };
        assert!(
            matches!(*cause, IggyError::RequestTooOld),
            "unexpected producer error: {cause:?}"
        );
        assert_eq!(failed.len(), 1);
        Client::shutdown(&*producer.core.client).await.unwrap();
    }

    /// Reads one HTTP/1.1 request whose body has a `content-length` and returns
    /// its request line.
    async fn read_http_request(stream: &mut TcpStream) -> String {
        const HEAD_END: &[u8] = b"\r\n\r\n";
        let mut request = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "the client closed the connection mid-request");
            request.extend_from_slice(&chunk[..read]);
            let Some(head_len) = request
                .windows(HEAD_END.len())
                .position(|window| window == HEAD_END)
            else {
                continue;
            };
            let head = String::from_utf8_lossy(&request[..head_len]).into_owned();
            let body_len = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
            if request.len() >= head_len + HEAD_END.len() + body_len {
                return head.lines().next().unwrap_or_default().to_owned();
            }
        }
    }

    mod background;
    mod direct;
}
