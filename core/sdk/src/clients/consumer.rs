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

use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::client::HeartbeatOwner;
use crate::clients::reader::membership::{Membership, RejoinCheck};
use crate::clients::reader::progress::{Progress, same_incarnation_and_owner};
use crate::clients::reader::{
    Config, Hold, PartitionReader, PartitionReaderState, ReadError, Shared,
};
use crate::clients::reader_builder::ReaderBuilder;
use futures::Stream;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    Checkpoint, CommitAfter, CommitPolicy, Consumer, ConsumerKind, EncryptorKind, IdKind,
    Identifier, IggyDuration, IggyError, IggyMessage, NonZeroIggyDuration, PollOptions,
    PolledMessages, PollingKind, PollingStrategy, ReaderStamp, StreamDetails, TopicDetails,
};
use iggy_common::{StreamClient, TopicClient};
use std::fmt::{self, Debug, Formatter};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32};
use std::task::{Context, Poll};
use std::time::Duration;
use std::vec;
use tokio::time;
use tracing::{error, info, warn};

const ORDERING: std::sync::atomic::Ordering = std::sync::atomic::Ordering::SeqCst;

/// A cheap, cloneable view of the state shared with an [`IggyConsumer`].
///
/// Consuming borrows the consumer as `&mut` for the whole run, so reading its getters or
/// committing an offset concurrently means sharing it behind a lock and then waiting on
/// that lock. This view carries the same shared state and needs neither.
///
/// Every getter is an independent load rather than part of one snapshot, so the partition
/// ID can already have moved on by the time an offset is read for it.
#[derive(Clone)]
pub struct IggyConsumerState {
    /// The record of the reader of the consumer, so all commits of a consumer share one path.
    progress: Arc<Progress>,
    consumer: Arc<Consumer>,
    stream_id: Arc<Identifier>,
    topic_id: Arc<Identifier>,
    is_consumer_group: bool,
    commit: CommitPolicy,
    current_partition_id: Arc<AtomicU32>,
}

impl Debug for IggyConsumerState {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("IggyConsumerState")
            .field("consumer", &self.consumer)
            .field("stream_id", &self.stream_id)
            .field("topic_id", &self.topic_id)
            .field("is_consumer_group", &self.is_consumer_group)
            .field("commit", &self.commit)
            .field("current_partition_id", &self.partition_id())
            .finish_non_exhaustive()
    }
}

impl IggyConsumerState {
    fn new(
        client: IggyRwLock<ClientWrapper>,
        consumer: Arc<Consumer>,
        stream_id: Arc<Identifier>,
        topic_id: Arc<Identifier>,
        commit: CommitPolicy,
        retry_interval: Duration,
    ) -> Self {
        let progress = Arc::new(Progress::new(
            client,
            Arc::clone(&consumer),
            Arc::clone(&stream_id),
            Arc::clone(&topic_id),
            commit,
            retry_interval,
        ));
        Self {
            progress,
            is_consumer_group: consumer.kind == ConsumerKind::ConsumerGroup,
            consumer,
            stream_id,
            topic_id,
            commit,
            current_partition_id: Arc::new(AtomicU32::new(0)),
        }
    }

    /// The commit policy of the [`PollOptions`] of the consumer.
    #[must_use]
    pub const fn commit_policy(&self) -> CommitPolicy {
        self.commit
    }

    /// Returns the current partition ID of the consumer.
    #[must_use]
    pub fn partition_id(&self) -> u32 {
        self.current_partition_id.load(ORDERING)
    }

    /// Returns the last offset handed over for this partition, or `None` until
    /// a message from the partition has been consumed.
    /// To get the current partition ID use `partition_id()`
    #[must_use]
    pub fn get_last_consumed_offset(&self, partition_id: u32) -> Option<u64> {
        self.progress
            .last_delivered(partition_id)
            .map(|checkpoint| checkpoint.offset())
    }

    /// Returns the last offset successfully stored for this partition, or
    /// `None` until this consumer has stored one.
    /// To get the current partition ID use `partition_id()`
    #[must_use]
    pub fn get_last_stored_offset(&self, partition_id: u32) -> Option<u64> {
        self.progress
            .last_committed(partition_id)
            .map(|checkpoint| checkpoint.offset())
    }

    /// Stores an offset either for the current partition or the provided partition ID, see
    /// [`IggyConsumer::store_offset`].
    ///
    /// # Errors
    ///
    /// The errors of [`IggyConsumer::store_offset`].
    pub async fn store_offset(
        &self,
        offset: u64,
        partition_id: Option<u32>,
    ) -> Result<(), IggyError> {
        let partition_id = partition_id.unwrap_or_else(|| self.partition_id());
        let progress = &self.progress;
        if self.commit == CommitPolicy::OnRead {
            let hold = progress.hold(partition_id).await?;
            let context = progress
                .last_delivered(partition_id)
                .filter(|last| progress.is_current(last))
                .map(|last| last.context());
            return hold.store(offset, context, None).await;
        }
        if let Some(last) = progress.last_delivered(partition_id) {
            progress
                .store(Checkpoint::new(partition_id, offset, last.context()))
                .await
        } else {
            progress.store_offset(partition_id, offset).await
        }
    }

    /// Deletes the stored offset either for the current partition or the provided partition ID,
    /// see [`IggyConsumer::delete_offset`].
    ///
    /// # Errors
    ///
    /// The errors of [`IggyConsumer::delete_offset`].
    pub async fn delete_offset(&self, mut partition_id: Option<u32>) -> Result<(), IggyError> {
        // `None` is only resolved server-side for consumer groups. For a standalone consumer
        // explicitly assign the current partition_id.
        if partition_id.is_none() && !self.is_consumer_group {
            partition_id = Some(self.partition_id());
        }
        self.progress.delete_offset(partition_id).await
    }

    /// Stores the offset of a checkpoint that the consumer yielded, see [`IggyConsumer::commit`].
    ///
    /// # Errors
    ///
    /// The errors of [`IggyConsumer::commit`].
    pub async fn commit(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        if self.commit == CommitPolicy::OnRead {
            return Err(IggyError::InvalidCommand);
        }
        self.progress.commit(checkpoint).await
    }

    /// Counts a checkpoint that the consumer yielded, see [`IggyConsumer::mark`].
    ///
    /// # Errors
    ///
    /// The errors of [`IggyConsumer::mark`].
    pub fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        self.progress.mark(checkpoint)
    }
}

/// Reads a topic as a stream of messages through one [`PartitionReader`], with its commit
/// policy, group create, init retries and a replay filter.
///
/// Call [`Self::init`] before reading and [`Self::shutdown`] before dropping the consumer.
/// A standalone consumer reads the partitions of
/// [`partitions`](crate::prelude::IggyConsumerBuilder::partitions). A group member reads its
/// assignment: the reader joins the group, joins again after a session loss, and leaves the group
/// in [`shutdown`](Self::shutdown). [`PartitionReader`] describes the routing, the prefetch
/// budget, the errors and the guarantees. The batch that the consumer yields from stays in the
/// budget until the consumer yields its last message.
///
/// # Positions and commits
///
/// [`polling_strategy`](crate::prelude::IggyConsumerBuilder::polling_strategy) is the start of
/// a partition without a position. `Next` starts after the stored offset, or at zero when no
/// offset exists. A partition that a rebalance leaves with its group member continues after the
/// last message that the consumer yielded. Messages already yielded are filtered unless replay is
/// enabled, or a [`seek`](Self::seek) of their partition asked for them again. Delivery and
/// durable processing progress are separate.
///
/// The [`CommitPolicy`] of [`poll_options`](crate::prelude::IggyConsumerBuilder::poll_options)
/// decides who stores offsets:
///
/// - `Manual`, the default, stores nothing. Commit [`ReceivedMessage::checkpoint`] with
///   [`commit`](Self::commit) after processing, in partition order.
/// - `OnRead` has the server store the offset of each batch that it reads, so the reader reads
///   only when the application asks for a message and nothing is queued, and then fills its
///   prefetch budget: one fetch per primary that may wait for messages, and the partitions with
///   messages left behind spread over the other slots. The start of the builder applies only to
///   a partition without a stored offset. A partition with one resumes after it.
///   [`shutdown`](Self::shutdown) moves the offset back to the last message that the consumer
///   yielded. The consumer still yields the messages that the server stored for a partition
///   that left the assignment. `shutdown` does not move the offset back over them, also when
///   the partition comes back, so the ones that the consumer did not yield before `shutdown`
///   are lost for the group.
/// - `Auto` stores the latest counted message of each partition at the interval or the event of
///   the policy, before a rebalance takes a partition away, and at shutdown. It never stores
///   the end of a prefetched batch. With [`CommitAfter::Processing`], a message that the stream
///   yields counts when the stream is polled again or shuts down, and one that
///   [`consume_messages`](crate::prelude::IggyConsumerMessageExt::consume_messages) hands to its
///   handler counts once the handler succeeds. With [`CommitAfter::Delivery`] it counts when it
///   is handed over, and with [`CommitAfter::Marked`] only [`mark`](Self::mark) counts.
///
/// ```rust,no_run
/// use futures_util::StreamExt;
/// use iggy::prelude::*;
///
/// # async fn handle(message: &IggyMessage) -> Result<(), IggyError> { Ok(()) }
/// # async fn example() -> Result<(), IggyError> {
/// let client = IggyClient::from_connection_string("iggy://iggy:iggy@localhost:8090")?;
/// client.connect().await?;
/// let mut consumer = client
///     .consumer("reader", "stream", "topic")?
///     .partitions(0..8)
///     .build();
/// consumer.init().await?;
/// while let Some(received) = consumer.next().await {
///     let received = match received {
///         Ok(received) => received,
///         Err(error) => {
///             eprintln!("Failed to read a message: {error}");
///             continue;
///         }
///     };
///     // Leaving a failed message uncommitted is what brings it back on the next run.
///     if handle(&received.message).await.is_err() {
///         break;
///     }
///     consumer.commit(received.checkpoint()).await?;
/// }
/// consumer.shutdown().await?;
/// # Ok(())
/// # }
/// ```
///
/// # Encryption
///
/// A message that does not decrypt comes out as a [`ReadError`] with the continuation after it in
/// [`skip`](ReadError::skip). The reader reads the message again until [`seek`](Self::seek)
/// moves past it. `OnRead` with an encryptor is refused, because the server would store the
/// offset of a batch before it decrypts.
pub struct IggyConsumer {
    client: IggyRwLock<ClientWrapper>,
    consumer_name: String,
    consumer: Arc<Consumer>,
    stream_id: Arc<Identifier>,
    topic_id: Arc<Identifier>,
    partitions: Option<Vec<u32>>,
    polling_strategy: PollingStrategy,
    poll_options: PollOptions,
    prefetch_bytes: u32,
    prefetch_messages: u32,
    /// The membership of a group consumer, which creates a missing group.
    membership: Option<Arc<Membership>>,
    encryptor: Option<Arc<EncryptorKind>>,
    polling_retry_interval: NonZeroIggyDuration,
    init_retries: Option<u32>,
    init_retry_interval: NonZeroIggyDuration,
    allow_replay: bool,
    offset_drain_timeout: IggyDuration,
    state: IggyConsumerState,
    reader: Option<PartitionReader>,
    current: Option<CurrentBatch>,
    initialized: bool,
    uninitialized_poll_warned: bool,
    shutdown: AtomicBool,
    /// Under `CommitAfter::Processing`: the message that the stream yielded last, with whether
    /// it ends its batch. It counts when the stream is polled again or shuts down.
    uncounted: Option<(Checkpoint, bool)>,
    /// Keeps the client's heartbeat task alive until this consumer shuts down or drops.
    heartbeat: Option<Arc<HeartbeatOwner>>,
}

/// The rest of the batch that the consumer yields one message at a time.
struct CurrentBatch {
    messages: vec::IntoIter<IggyMessage>,
    partition_id: u32,
    context: PartitionContext,
    stamp: Option<ReaderStamp>,
    current_offset: u64,
    hold: Hold,
}

impl CurrentBatch {
    /// `delivered` is the last message that the application took from the partition, `None`
    /// to hand over every message again.
    fn new(batch: PolledMessages, hold: Hold, delivered: Option<Checkpoint>) -> Self {
        let context = batch.context();
        let stamp = batch.stamp();
        let mut messages = batch.messages.into_iter();
        // Offsets rise within one batch. Skip the replayed prefix once, before any probe.
        if let Some(floor) =
            delivered.filter(|last| same_incarnation_and_owner(last.context(), context))
        {
            while messages
                .as_slice()
                .first()
                .is_some_and(|msg| msg.header.offset <= floor.offset())
            {
                let _skipped = messages.next();
            }
        }
        Self {
            partition_id: batch.partition_id,
            context,
            stamp,
            current_offset: batch.current_offset,
            messages,
            hold,
        }
    }
}

impl IggyConsumer {
    #[expect(
        clippy::too_many_arguments,
        reason = "the only caller is IggyConsumerBuilder::build, which passes each of its \
                  options once, so a params struct would repeat the builder"
    )]
    pub(crate) fn new(
        client: IggyRwLock<ClientWrapper>,
        consumer_name: String,
        consumer: Consumer,
        stream_id: Identifier,
        topic_id: Identifier,
        partitions: Option<Vec<u32>>,
        polling_strategy: PollingStrategy,
        poll_options: PollOptions,
        prefetch_bytes: u32,
        prefetch_messages: u32,
        create_consumer_group_if_not_exists: bool,
        encryptor: Option<Arc<EncryptorKind>>,
        polling_retry_interval: NonZeroIggyDuration,
        init_retries: Option<u32>,
        init_retry_interval: NonZeroIggyDuration,
        allow_replay: bool,
        offset_drain_timeout: IggyDuration,
        heartbeat: Option<Arc<HeartbeatOwner>>,
    ) -> Self {
        let consumer = Arc::new(consumer);
        let stream_id = Arc::new(stream_id);
        let topic_id = Arc::new(topic_id);
        let state = IggyConsumerState::new(
            client.clone(),
            Arc::clone(&consumer),
            Arc::clone(&stream_id),
            Arc::clone(&topic_id),
            poll_options.commit,
            polling_retry_interval.get_duration(),
        );
        let membership = (consumer.kind == ConsumerKind::ConsumerGroup).then(|| {
            Arc::new(Membership::new(
                client.clone(),
                Arc::clone(&stream_id),
                Arc::clone(&topic_id),
                consumer.id.clone(),
                create_consumer_group_if_not_exists,
            ))
        });
        Self {
            client,
            consumer_name,
            consumer,
            stream_id,
            topic_id,
            partitions,
            polling_strategy,
            poll_options,
            prefetch_bytes,
            prefetch_messages,
            membership,
            encryptor,
            polling_retry_interval,
            init_retries,
            init_retry_interval,
            allow_replay,
            offset_drain_timeout,
            state,
            reader: None,
            current: None,
            initialized: false,
            uninitialized_poll_warned: false,
            shutdown: AtomicBool::new(false),
            uncounted: None,
            heartbeat,
        }
    }

    /// Whether the consumer resumes after its stored offsets but never stores one itself.
    pub(crate) fn relies_on_manual_commits(&self) -> bool {
        self.poll_options.commit == CommitPolicy::Manual
            && self.polling_strategy.kind == PollingKind::Next
    }

    /// When a message counts under `CommitPolicy::Auto`.
    pub(crate) const fn counts_after(&self) -> Option<CommitAfter> {
        match self.poll_options.commit {
            CommitPolicy::Auto(auto) => Some(auto.after),
            CommitPolicy::Manual | CommitPolicy::OnRead => None,
        }
    }

    /// Counts the message at `checkpoint` under `CommitPolicy::Auto`.
    pub(crate) fn count(&self, checkpoint: Checkpoint, ends_batch: bool) {
        self.state.progress.count(checkpoint, 1, ends_batch);
    }

    /// The id of the reader whose stamp the checkpoints of this consumer carry.
    pub(crate) fn reader_id(&self) -> u64 {
        self.state.progress.reader()
    }

    /// For language bindings: returns the underlying reader's lock-free state handle so
    /// timeout cleanup can end `OnRead` demand without acquiring exclusive access to the consumer.
    #[doc(hidden)]
    #[must_use]
    pub fn reader_state(&self) -> Option<PartitionReaderState> {
        self.reader.as_ref().map(PartitionReader::state)
    }

    /// Clears `OnRead` demand without cancelling already-parked committing reads.
    pub(crate) fn pause_demand(&self) -> bool {
        self.reader
            .as_ref()
            .is_some_and(PartitionReader::pause_demand)
    }

    /// For language bindings: the caller stopped waiting without a result. With
    /// `CommitPolicy::OnRead`, no read starts until the next poll.
    #[doc(hidden)]
    pub fn end_wait(&self) -> bool {
        self.reader.as_ref().is_some_and(PartitionReader::end_wait)
    }

    /// For language bindings: yields the next already-buffered message synchronously without
    /// entering the async runtime or allocating a waker. Returns `None` when the current batch
    /// is empty, the consumer is not initialized, or shutdown has started.
    #[doc(hidden)]
    pub fn try_next_buffered(&mut self) -> Option<ReceivedMessage> {
        if !self.initialized || self.shutdown.load(ORDERING) || self.current.is_none() {
            return None;
        }
        self.count_uncounted();
        let (received, ends_batch) = self.yield_current()?;
        self.record_yield(received.checkpoint, ends_batch);
        Some(received)
    }

    /// Checks the current batch without handing a message to the application.
    #[doc(hidden)]
    pub fn has_buffered_message(&mut self) -> bool {
        if let Some(current) = &mut self.current
            && current.hold.is_current()
            && !current.messages.as_slice().is_empty()
        {
            return true;
        }
        self.current = None;
        false
    }

    /// Waits for an iterator item without recording delivery or advancing the batch.
    #[doc(hidden)]
    pub async fn has_next_message(&mut self) -> Option<Result<(), ReadError>> {
        std::future::poll_fn(|cx| self.poll_available(cx)).await
    }

    /// Counts only the message this iterator advanced past, even when iterators share a consumer.
    #[doc(hidden)]
    pub fn finish_message(&mut self, checkpoint: Checkpoint) {
        if self
            .uncounted
            .is_some_and(|(pending, _)| pending == checkpoint)
        {
            self.count_uncounted();
        }
    }

    fn record_yield(&mut self, checkpoint: Checkpoint, ends_batch: bool) {
        match self.counts_after() {
            Some(CommitAfter::Delivery) => self.count(checkpoint, ends_batch),
            Some(CommitAfter::Processing) => self.uncounted = Some((checkpoint, ends_batch)),
            Some(CommitAfter::Marked) | None => {}
        }
    }

    /// For language bindings: logs the manual-commit warning once at the start of a callback
    /// consumption loop.
    #[doc(hidden)]
    pub fn warn_if_manual_commits(&self) {
        if self.relies_on_manual_commits() {
            warn!(
                "Consumer: {name} on topic: {topic} and stream: {stream} runs with CommitPolicy::Manual, so it stores no offsets unless the handler commits them through consumer.state(). With PollingStrategy::next(), each restart reads the uncommitted messages again. Set CommitPolicy::Auto in the poll options to store them.",
                name = self.consumer_name,
                topic = self.topic_id,
                stream = self.stream_id
            );
        }
    }

    /// For language bindings: takes the next already-buffered message for a callback run without
    /// entering the async runtime. This leaves the message uncounted. Pair it with
    /// [`before_consume_callback`](Self::before_consume_callback) and
    /// [`after_consume_callback`](Self::after_consume_callback).
    #[doc(hidden)]
    pub fn try_take_buffered_message(&mut self) -> Option<(ReceivedMessage, bool)> {
        if !self.initialized || self.shutdown.load(ORDERING) || self.current.is_none() {
            return None;
        }
        self.yield_current()
    }

    /// For language bindings: waits for the next message of a callback run, retrying transient
    /// read errors and returning `Err` only when an error ends consumption.
    ///
    /// # Errors
    ///
    /// Returns the first [`ReadError`] for which
    /// [`read_error_ends_consumption`](Self::read_error_ends_consumption) is true.
    #[doc(hidden)]
    pub async fn next_consume_message(
        &mut self,
    ) -> Result<Option<(ReceivedMessage, bool)>, Box<ReadError>> {
        loop {
            match std::future::poll_fn(|cx| self.poll_message(cx)).await {
                Some(Ok(message)) => return Ok(Some(message)),
                None => return Ok(None),
                Some(Err(err)) => {
                    if self.read_error_ends_consumption(&err).await {
                        error!(
                            "Client error: {err} for consumer: {name} on topic: {topic} and stream: {stream}",
                            name = self.consumer_name,
                            topic = self.topic_id,
                            stream = self.stream_id
                        );
                        return Err(Box::new(err));
                    }
                    error!(
                        "Error while handling message: {err} for consumer: {name} on topic: {topic} and stream: {stream}",
                        name = self.consumer_name,
                        topic = self.topic_id,
                        stream = self.stream_id
                    );
                }
            }
        }
    }

    /// For language bindings: counts a message before its callback under `CommitAfter::Delivery`.
    #[doc(hidden)]
    pub fn before_consume_callback(&self, checkpoint: Checkpoint, ends_batch: bool) {
        if self.counts_after() == Some(CommitAfter::Delivery) {
            self.count(checkpoint, ends_batch);
        }
    }

    /// For language bindings: counts a message after its callback succeeds under
    /// `CommitAfter::Processing`.
    #[doc(hidden)]
    pub fn after_consume_callback(&self, checkpoint: Checkpoint, ends_batch: bool) {
        if self.counts_after() == Some(CommitAfter::Processing) {
            self.count(checkpoint, ends_batch);
        }
    }

    /// As [`Membership::check_rejoins`].
    pub(crate) fn check_rejoins(&self, check: RejoinCheck) {
        if let Some(membership) = &self.membership {
            membership.check_rejoins(check);
        }
    }

    /// Whether the client is up or comes back without the caller.
    pub(crate) async fn client_can_recover(&self) -> bool {
        self.client.read().await.can_recover().await
    }

    /// Whether a read error ends consumption. Any other error is logged and reading goes on.
    /// See `consume_messages` for the full rules.
    pub async fn read_error_ends_consumption(&self, error: &ReadError) -> bool {
        error.skip.is_some()
            || matches!(
                error.error,
                IggyError::InvalidServerAddress
                    | IggyError::InvalidClientAddress
                    | IggyError::InvalidConfiguration
                    | IggyError::LaneBlocked(_)
                    | IggyError::PartitionLaneBlocked(..)
                    | IggyError::FetchProgressUncertain(_)
                    | IggyError::HistoryUnavailable
                    | IggyError::InvalidNumberEncoding
                    | IggyError::CannotReadMessagePayload
                    | IggyError::InvalidMessagesCount
                    | IggyError::ClientShutdown
            )
            || error.is_lasting_refusal()
            || !self.client_can_recover().await
    }

    /// Returns the name of the consumer.
    ///
    /// For a consumer group this is also the name of the group.
    pub fn name(&self) -> &str {
        &self.consumer_name
    }

    /// Returns the identifier of the topic this consumer reads from.
    pub fn topic(&self) -> &Identifier {
        &self.topic_id
    }

    /// Returns the identifier of the stream this consumer reads from.
    pub fn stream(&self) -> &Identifier {
        &self.stream_id
    }

    /// Returns the partition of the batch that the consumer yields from, or `0` before the
    /// first one.
    ///
    /// The value changes over time when the consumer reads several partitions. To commit for the
    /// partition a message came from, pass [`ReceivedMessage::checkpoint`] to
    /// [`commit()`](Self::commit) instead.
    pub fn partition_id(&self) -> u32 {
        self.state.partition_id()
    }

    /// Returns a view of the consumer state that can be read without exclusive access.
    pub fn state(&self) -> IggyConsumerState {
        self.state.clone()
    }

    /// Stores an offset on the server, marking every message up to and including it as consumed.
    /// It is the raw counterpart to [`commit()`](Self::commit): it always sends, also an offset
    /// below the stored one, and it needs no checkpoint.
    ///
    /// Pass `None` as `partition_id` to use [`partition_id()`](Self::partition_id), which can
    /// already point at another partition. Prefer passing [`ReceivedMessage::partition_id`].
    ///
    /// The offset is stored under the context of the latest message consumed from that
    /// partition, or without a context when nothing was consumed from it. An offset taken from a
    /// message of an older incarnation or owner is therefore stored under the newer context. A
    /// refusal of the captured context, such as [`IggyError::HistoryUnavailable`] after the
    /// partition was recreated, repeats until a message is consumed under the new context.
    ///
    /// With [`CommitPolicy::OnRead`], a stored offset also moves the reading position. The store
    /// holds the reads of the partition as a [`seek`](Self::seek) does: it waits for the read of
    /// the partition in flight, and no read of it starts until the store ends. On success the
    /// consumer drops the messages of the partition that it holds and reads on from the message
    /// after `offset`, and the offset counts as the last consumed message, so
    /// [`shutdown()`](Self::shutdown) keeps it. A skip past a message is therefore never
    /// delivered again. A failed store moves nothing, and a dropped store finishes as a dropped
    /// seek does. A store that starts after [`shutdown()`](Self::shutdown) started fails with
    /// [`IggyError::InvalidConfiguration`], and so does a store whose write did not start by
    /// then. So none lands beside the close, and `shutdown()` waits only for a write that
    /// started.
    ///
    /// On binary transports, a retained operation blocking this partition is resolved before
    /// the requested store. Recovery and the new store share one operation deadline. The store
    /// goes on after a proved commit or committed rejection of that operation, and the client keeps
    /// the proved outcome for the caller that owns the operation, see
    /// [`Client::resolve_operation`](crate::prelude::Client::resolve_operation).
    ///
    /// # Errors
    ///
    /// [`IggyError::OperationUncertain`] means this store may have committed and the client
    /// retains its operation ID for resolution or abandonment, except with
    /// [`CommitPolicy::OnRead`], where the consumer abandons it and returns
    /// [`IggyError::TransientNotCommitted`], as a [`seek`](Self::seek) does. [`IggyError::LaneBlocked`]
    /// means the earlier operation is still unresolved and this store was not sent. Other failures
    /// include connection, permission, history and ownership errors.
    pub async fn store_offset(
        &self,
        offset: u64,
        partition_id: Option<u32>,
    ) -> Result<(), IggyError> {
        self.state.store_offset(offset, partition_id).await
    }

    /// Stores a checkpoint from this consumer, covering all earlier messages in its partition.
    /// A recreated partition rejects the old checkpoint. If ownership changes, the consumer
    /// checks the stored offset against its starting position, confirmed progress and writes
    /// or reads that may have committed. If the offset is consistent, the consumer can retry
    /// under the installed owner. Conflicting progress ends the assignment.
    ///
    /// A checkpoint of an older generation of its partition, after a [`seek`](Self::seek) or a
    /// new assignment, or at or below the last commit of its generation, stores nothing.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] with [`CommitPolicy::OnRead`], and for a checkpoint that
    /// this consumer did not yield. Otherwise the recovery and error contract of
    /// [`Self::store_offset`], except that the consumer abandons a commit with an unknown
    /// outcome on the client and returns [`IggyError::TransientNotCommitted`] (without an
    /// operation ID), so a later commit of the partition goes out.
    pub async fn commit(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        self.state.commit(checkpoint).await
    }

    /// Counts a checkpoint that this consumer yielded, under [`CommitPolicy::Auto`]. It stores
    /// nothing now: the policy stores the latest counted position of the partition. With
    /// [`CommitAfter::Marked`] only marks count, so messages processed concurrently count once
    /// they are done. [`IggyConsumerState::mark`] does the same from another task.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] without `CommitPolicy::Auto`, and for a checkpoint that
    /// this consumer did not yield.
    pub fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        self.state.mark(checkpoint)
    }

    /// Returns the offset of the last message this consumer handed over for the given partition,
    /// or `None` until a message from that partition has been handed over.
    ///
    /// This is the local reading position, which can be ahead of what has been stored on the
    /// server.
    pub fn get_last_consumed_offset(&self, partition_id: u32) -> Option<u64> {
        self.state.get_last_consumed_offset(partition_id)
    }

    /// Deletes the offset stored on the server, so that the next consumer polling with
    /// [`PollingStrategy::next()`] starts at the first message.
    ///
    /// `None` as `partition_id` means [`partition_id()`](Self::partition_id) for a standalone
    /// consumer. A binary consumer group requires an explicit partition. Starting a delete
    /// clears this consumer's stored-offset record, while retaining its consumed position, so
    /// a commit policy or [`shutdown()`](Self::shutdown) can store that position again. When
    /// starting over, call it after [`shutdown()`](Self::shutdown).
    ///
    /// # Errors
    ///
    /// Returns [`IggyError::ConsumerOffsetNotFound`] when nothing is stored for that partition, or
    /// any other error the server raised. Uses the recovery contract of [`Self::store_offset`].
    /// The client retains a delete with an unknown outcome, also with [`CommitPolicy::OnRead`].
    pub async fn delete_offset(&self, partition_id: Option<u32>) -> Result<(), IggyError> {
        self.state.delete_offset(partition_id).await
    }

    /// Returns the offset this consumer last stored on the server for the given partition, or
    /// `None` until this consumer observes a successful commit for the partition.
    ///
    /// The value is this consumer's own record of what it committed, kept in memory rather than
    /// read back from the server. With [`CommitPolicy::OnRead`], it is the end of the last
    /// batch that the consumer took from its reader.
    pub fn get_last_stored_offset(&self, partition_id: u32) -> Option<u64> {
        self.state.get_last_stored_offset(partition_id)
    }

    /// Sets the next read position of `partition`, as [`PartitionReader::seek`] does, and drops
    /// the rest of the batch of `partition` that the consumer yields from. With
    /// [`CommitPolicy::OnRead`], a seek to an offset above 0 first stores the offset before it,
    /// so a restart resumes at the new position. A seek to offset 0 or `First` deletes the stored
    /// offset when the server holds one. A seek to a timestamp moves the stored offset before the
    /// first message at the timestamp.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] before [`init()`](Self::init) and after
    /// [`shutdown()`](Self::shutdown). Otherwise the errors of [`PartitionReader::seek`].
    pub async fn seek(&mut self, partition: u32, start: PollingStrategy) -> Result<(), IggyError> {
        let Some(reader) = self.reader.as_mut() else {
            return Err(IggyError::InvalidConfiguration);
        };
        reader.seek(partition, start).await?;
        if self
            .current
            .as_ref()
            .is_some_and(|current| current.partition_id == partition)
        {
            self.current = None;
        }
        Ok(())
    }

    /// Initializes the consumer and makes it ready to poll messages.
    ///
    /// This must be called before the consumer can start polling messages. Calling it again on an
    /// initialized consumer does nothing and returns immediately.
    ///
    /// Initialization ensures that:
    /// - the configuration can run, checked before anything is sent.
    /// - the consumer's `stream_id` and `topic_id` exist on the server.
    ///   It retries for a number of `init_retries` (defaults to `None`, which is treated as no
    ///   retry) with `init_retry_interval` (defaults to one
    ///   second) time in between retries. Both can be set together through
    ///   [`IggyConsumerBuilder::init_retries`](crate::prelude::IggyConsumerBuilder::init_retries).
    /// - the [`PartitionReader`] of the consumer starts. A group member creates its group if it
    ///   does not exist yet and
    ///   [`create_consumer_group_if_not_exists`](crate::prelude::IggyConsumerBuilder::create_consumer_group_if_not_exists)
    ///   is on, and joins it.
    /// - under [`CommitPolicy::Auto`], the reader runs the task that stores the counted
    ///   positions, see [Positions and commits](IggyConsumer#positions-and-commits).
    ///
    /// # Errors
    ///
    /// - The errors of [`ReaderBuilder::build`]: the refusals of the configuration, and of a
    ///   consumer group over HTTP. They are checked before anything is sent, except the
    ///   transport check of a group and the join.
    /// - [`IggyError::StreamNameNotFound`], [`IggyError::StreamIdNotFound`] or [`IggyError::TopicNameNotFound`],
    ///   [`IggyError::TopicIdNotFound`] when the stream or the topic still does not exist once the retries are
    ///   exhausted.
    /// - [`IggyError::ConsumerGroupNameNotFound`] when the consumer group does not exist
    ///   and its auto creation is disabled.
    /// - Any error returned by the server while looking up the stream or the topic, or
    ///   while creating or joining the consumer group. Such an error ends initialization
    ///   immediately instead of consuming a retry.
    /// - [`IggyError::OperationUncertain`] for a create or a join of the group with an unknown
    ///   outcome. The consumer abandons that operation on the client at once, so a new `init()`
    ///   joins again. A join that landed keeps the member in the group until its session ends.
    pub async fn init(&mut self) -> Result<(), IggyError> {
        if self.initialized {
            return Ok(());
        }
        self.validate()?;
        info!(
            "Initializing consumer: {} for stream: {}, topic: {}...",
            self.consumer_name, self.stream_id, self.topic_id
        );
        let _: (StreamDetails, TopicDetails) = self.find().await?;
        self.start_reader().await
    }

    /// Initializes a consumer whose stream and topic the caller has just found, as
    /// [`init`](Self::init) does without looking them up again.
    pub(crate) async fn init_found(&mut self) -> Result<(), IggyError> {
        if self.initialized {
            return Ok(());
        }
        self.validate()?;
        self.start_reader().await
    }

    /// Looks up the stream and the topic of the consumer, with the init retries of its builder.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "every lookup and retry reads through this client guard, and a read guard \
                  blocks only a caller that takes the write side of the shared client lock"
    )]
    pub(crate) async fn find(&self) -> Result<(StreamDetails, TopicDetails), IggyError> {
        let stream_id = &self.stream_id;
        let topic_id = &self.topic_id;
        let mut retries = 0;
        let init_retries = self.init_retries.unwrap_or_default();
        let interval = self.init_retry_interval;

        let client = self.client.read().await;
        let mut stream = client.get_stream(stream_id).await?;
        let mut topic = client.get_topic(stream_id, topic_id).await?;

        // Absent streams or topics are not necessarily permanent failures.
        // It may happen that get_stream/ get_topic races the initial setup of the stream/ topic.
        // Retry for init_retries times, while waiting interval between retries.
        loop {
            if stream.is_some() && topic.is_some() {
                info!(
                    "Stream: {stream_id} and topic: {topic_id} were found. Initializing consumer...",
                );
                break;
            }

            if retries >= init_retries {
                break;
            }

            retries += 1;
            if stream.is_none() {
                warn!(
                    "Stream: {stream_id} does not exist. Retrying ({retries}/{init_retries}) in {interval}...",
                );
            } else {
                warn!(
                    "Topic: {topic_id} does not exist in stream: {stream_id}. Retrying ({retries}/{init_retries}) in {interval}...",
                );
            }
            // A sleep, not an interval timer, which would fire the ticks that a slow lookup
            // missed back to back.
            time::sleep(interval.get_duration()).await;

            if stream.is_none() {
                stream = client.get_stream(stream_id).await?;
            }
            if stream.is_some() {
                topic = client.get_topic(stream_id, topic_id).await?;
            }
        }

        let Some(stream) = stream else {
            error!("Stream: {stream_id} was not found.");
            return Err(match stream_id.kind {
                IdKind::String => IggyError::StreamNameNotFound(stream_id.get_string_value()?),
                IdKind::Numeric => {
                    IggyError::StreamIdNotFound(Identifier::from_identifier(stream_id))
                }
            });
        };

        let Some(topic) = topic else {
            error!("Topic: {topic_id} was not found in stream: {stream_id}.");
            return Err(match topic_id.kind {
                IdKind::String => IggyError::TopicNameNotFound(
                    topic_id.get_string_value()?,
                    stream_id.to_string(),
                ),
                IdKind::Numeric => IggyError::TopicIdNotFound(
                    Identifier::from_identifier(topic_id),
                    Identifier::from_identifier(stream_id),
                ),
            });
        };
        Ok((stream, topic))
    }

    async fn start_reader(&mut self) -> Result<(), IggyError> {
        self.reader = Some(self.reader_builder().build().await?);
        self.initialized = true;
        info!(
            "Consumer: {} has been initialized for stream: {}, topic: {}.",
            self.consumer_name, self.stream_id, self.topic_id
        );
        Ok(())
    }

    /// The checks that need no I/O, so a configuration that cannot run fails before the lookups.
    pub(crate) fn validate(&self) -> Result<(), IggyError> {
        let _: (Config, Shared) = self.reader_builder().into_parts()?;
        Ok(())
    }

    fn reader_builder(&self) -> ReaderBuilder {
        let mut builder = ReaderBuilder::new(
            self.client.clone(),
            Identifier::clone(&self.stream_id),
            Identifier::clone(&self.topic_id),
            Consumer::clone(&self.consumer),
            self.encryptor.clone(),
        )
        .start(self.polling_strategy)
        .options(self.poll_options)
        .prefetch_bytes(self.prefetch_bytes)
        .prefetch_messages(self.prefetch_messages)
        .progress(Arc::clone(&self.state.progress))
        .retry_interval(self.polling_retry_interval.get_duration());
        if let Some(membership) = &self.membership {
            builder = builder.membership(Arc::clone(membership));
        }
        if let Some(partitions) = &self.partitions {
            builder = builder.partitions(partitions.iter().copied());
        }
        builder
    }

    /// The next message, with whether it ends its batch. It counts nothing: the stream and
    /// `consume_messages` count each message as their commit policy says.
    pub(crate) fn poll_message(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<(ReceivedMessage, bool), ReadError>>> {
        loop {
            match self.poll_available(cx) {
                Poll::Ready(Some(Ok(()))) => {
                    if let Some(message) = self.yield_current() {
                        return Poll::Ready(Some(Ok(message)));
                    }
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    pub(crate) fn poll_available(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<(), ReadError>>> {
        if self.shutdown.load(ORDERING) {
            return Poll::Ready(None);
        }
        if !self.initialized {
            // A loop that continues on errors would otherwise spin without a trace.
            if !self.uninitialized_poll_warned {
                self.uninitialized_poll_warned = true;
                warn!(
                    "Consumer: {} was polled before init(). Every poll fails until init() runs.",
                    self.consumer_name
                );
            }
            return Poll::Ready(Some(Err(ReadError::new(
                None,
                IggyError::InvalidConfiguration,
            ))));
        }
        loop {
            if self.has_buffered_message() {
                return Poll::Ready(Some(Ok(())));
            }
            let Some(reader) = self.reader.as_mut() else {
                return Poll::Ready(None);
            };
            match reader.poll_held(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(Ok((batch, hold))) => {
                    let delivered = if self.allow_replay {
                        None
                    } else {
                        self.state.progress.replay_floor(batch.partition_id)
                    };
                    self.current = Some(CurrentBatch::new(batch, hold, delivered));
                }
            }
        }
    }

    /// The next message of the current batch past the replay filter, recorded as delivered. The
    /// batch leaves the budget with its last message.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "current borrows the batch in place, so it drops nothing, and the batch with its \
                  hold leaves only when it is done or stale"
    )]
    fn yield_current(&mut self) -> Option<(ReceivedMessage, bool)> {
        let current = self.current.as_mut()?;
        // The server stored the offset of an `OnRead` batch, so only a seek drops it, which
        // the hold also tells.
        if !current.hold.is_current() {
            self.current = None;
            return None;
        }
        let message = current.messages.next()?;
        self.state
            .current_partition_id
            .store(current.partition_id, ORDERING);
        let received = ReceivedMessage {
            checkpoint: Checkpoint::stamped(
                current.partition_id,
                message.header.offset,
                current.context,
                current.stamp,
            ),
            message,
            current_offset: current.current_offset,
            partition_id: current.partition_id,
        };
        let ends_batch = current.messages.as_slice().is_empty();
        if ends_batch {
            self.current = None;
        }
        if let Some(reader) = &self.reader {
            reader.delivered(&received.checkpoint);
        }
        Some((received, ends_batch))
    }
}

/// A single message handed over by an [`IggyConsumer`].
#[derive(Debug)]
pub struct ReceivedMessage {
    /// The message itself, with its payload already decrypted when the client uses an encryptor.
    ///
    /// Commit [`Self::checkpoint`] with [`IggyConsumer::commit`] to retain the incarnation and
    /// owner even if another poll observes a newer context.
    pub message: IggyMessage,
    /// The offset of the newest message in the partition at the time it was polled.
    ///
    /// Comparing it with `message.header.offset` shows how far this consumer lags behind the end
    /// of the partition. It is a snapshot taken per request, so it does not change while the
    /// messages of that request are handed over.
    pub current_offset: u64,
    /// The partition this message was read from.
    ///
    /// For a consumer that reads several partitions this varies between messages.
    pub partition_id: u32,
    checkpoint: Checkpoint,
}

impl ReceivedMessage {
    /// The position after this message, to commit it and every earlier message of its partition
    /// with [`IggyConsumer::commit`]. The checkpoint keeps the partition incarnation and owner.
    /// It cannot commit to a recreated partition. If the owner changes, the consumer checks
    /// the stored offset before retrying under the installed owner.
    #[must_use]
    pub const fn checkpoint(&self) -> Checkpoint {
        self.checkpoint
    }

    /// Creates a received message from a message, the partition head at poll time, the
    /// partition it was read from and the context of its partition history. No consumer yielded
    /// it, so [`IggyConsumer::commit`] refuses its checkpoint.
    pub const fn new(
        message: IggyMessage,
        current_offset: u64,
        partition_id: u32,
        context: PartitionContext,
    ) -> Self {
        let checkpoint = Checkpoint::new(partition_id, message.header.offset, context);
        Self {
            message,
            current_offset,
            partition_id,
            checkpoint,
        }
    }

    /// A message that the reader of the stamp of `checkpoint` yielded.
    #[cfg(test)]
    pub(crate) const fn yielded(
        message: IggyMessage,
        current_offset: u64,
        checkpoint: Checkpoint,
    ) -> Self {
        Self {
            message,
            current_offset,
            partition_id: checkpoint.partition_id(),
            checkpoint,
        }
    }
}

/// Yields messages one at a time, from the current batch first and from the reader once it is
/// empty.
///
/// See [`IggyConsumer`] for how the reader reads, and [`PartitionReader`] for where reading
/// continues after an error.
impl Stream for IggyConsumer {
    type Item = Result<ReceivedMessage, ReadError>;

    #[expect(
        clippy::significant_drop_tightening,
        reason = "consumer is a borrow of the pinned consumer, so it drops nothing"
    )]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let consumer = self.get_mut();
        consumer.count_uncounted();
        let polled = consumer.poll_message(cx);
        if let Poll::Ready(Some(Ok((received, ends_batch)))) = &polled {
            consumer.record_yield(received.checkpoint, *ends_batch);
        }
        polled.map_ok(|(received, _)| received)
    }
}

impl IggyConsumer {
    /// Shuts the consumer down. Await it before dropping the consumer: a dropped consumer
    /// stops its reader without storing or rewinding anything and stays in its group until the
    /// session ends.
    ///
    /// - Under [`CommitPolicy::Auto`], the message that the stream yielded last counts under
    ///   [`CommitAfter::Processing`], and the latest counted position of each partition is
    ///   stored. The stores wait at most
    ///   [`offset_drain_timeout`](crate::prelude::IggyConsumerBuilder::offset_drain_timeout);
    ///   zero skips that wait and returns `Ok(())` for the drain. Any store left uncertain at
    ///   a non-zero deadline is abandoned on the client so the partition is not left blocked,
    ///   and a failure is logged and returned.
    /// - The reader closes with [`PartitionReader::close`]: with [`CommitPolicy::OnRead`] it
    ///   moves the offset back to the last message that the consumer yielded, and a group
    ///   member leaves its group, so the server gives its partitions to the remaining members
    ///   at once instead of after the connection times out. The offset of a partition does not
    ///   move back over the messages that the server stored before the partition left the
    ///   assignment, so the ones that the consumer did not yield are lost for the group. The
    ///   close cancels each `OnRead` read in flight and takes its one reply, which tells
    ///   whether the server stored, so a read that waits on the server ends at once. Over HTTP,
    ///   which has no cancel, it waits until the deadline of that read.
    ///
    /// # Errors
    ///
    /// Returns the first failed auto-commit drain store if one occurred, or the errors of
    /// [`PartitionReader::close`]: the first failed store of the `OnRead` close,
    /// `FetchProgressUncertain` when an `OnRead` lost read cannot be separated from a retention
    /// trim after an owner change, or else `PartitionLaneBlocked` for a partition that another
    /// call on the client left with an unknown outcome. Resolve a retained offset write or abandon a blocked committing poll before starting a replacement consumer. Group-leave failures are logged.
    pub async fn shutdown(&mut self) -> Result<(), IggyError> {
        if self.shutdown.swap(true, ORDERING) {
            return Ok(());
        }
        if let Some(current) = self.current.take()
            && let Some(reader) = self.reader.as_mut()
            && self.poll_options.commit == CommitPolicy::OnRead
        {
            // A binding can probe a batch before anyone takes its first message.
            let messages: Vec<_> = current.messages.collect();
            let mut batch = PolledMessages::new(
                current.context,
                current.partition_id,
                current.current_offset,
                u32::try_from(messages.len()).unwrap_or(u32::MAX),
                messages,
            );
            if let Some(stamp) = current.stamp {
                batch.set_stamp(stamp);
            }
            reader.return_held(batch, current.hold);
        }
        info!("Shutting down consumer: {}...", self.consumer_name);
        if !self.offset_drain_timeout.is_zero() {
            self.count_uncounted();
        }

        let progress = &self.state.progress;
        let unstored = progress.unstored_delivered(None);
        if self.relies_on_manual_commits()
            && !unstored.is_empty()
            && unstored
                .iter()
                .all(|delivered| progress.last_committed(delivered.partition_id()).is_none())
        {
            warn!(
                "Consumer: {} delivered messages but stored no offset, so the next run reads them again. Commit checkpoints after processing, or set CommitPolicy::Auto in the poll options.",
                self.consumer_name
            );
        }

        let Some(mut reader) = self.reader.take() else {
            self.heartbeat = None;
            return Ok(());
        };
        let shutdown_start = time::Instant::now();
        let close_deadline = shutdown_start
            .checked_add(super::reader::CLOSE_BUDGET.max(self.offset_drain_timeout.get_duration()))
            .unwrap_or_else(|| shutdown_start + super::reader::CLOSE_BUDGET);
        let deadlines = progress.close_deadlines(Some(close_deadline));
        // The stores go out while the member still owns its partitions, before the close leaves
        // the group. A zero drain timeout skips the final flush wait while still stopping the
        // background committer cleanly.
        let flush_result = if self.offset_drain_timeout.is_zero() {
            reader.skip_flush().await;
            Ok(())
        } else if let Some(drain_deadline) =
            shutdown_start.checked_add(self.offset_drain_timeout.get_duration())
        {
            let result = reader
                .flush_until(drain_deadline.min(deadlines.writes))
                .await;
            if let Err(error) = &result {
                warn!(
                    "Failed to store the counted offsets of consumer: {}. {error}",
                    self.consumer_name
                );
            }
            result
        } else {
            Ok(())
        };
        let close_result = reader.close().await;
        self.heartbeat = None;
        info!("Consumer: {} has been shut down.", self.consumer_name);
        flush_result.and(close_result)
    }

    /// For language bindings: whether [`shutdown`](Self::shutdown) or a drop flush already ran.
    #[doc(hidden)]
    #[must_use]
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(ORDERING)
    }

    /// For language bindings: flushes already-counted `CommitPolicy::Auto` offsets within
    /// `deadline` without counting an in-progress uncounted message, then leaves the consumer
    /// group within the same deadline. Does nothing if the consumer already shut down.
    #[doc(hidden)]
    pub async fn flush_counted_and_leave(&mut self, deadline: time::Instant) {
        if self.shutdown.swap(true, ORDERING) {
            return;
        }
        self.current = None;
        let Some(mut reader) = self.reader.take() else {
            self.heartbeat = None;
            return;
        };
        // A slow partition must leave the metadata connection time to release the member.
        let now = time::Instant::now();
        let flush_by = if self.state.is_consumer_group {
            deadline - (deadline.saturating_duration_since(now) / 4)
        } else {
            deadline
        };
        if self.offset_drain_timeout.is_zero() {
            reader.skip_flush().await;
        } else {
            let drain_deadline = now
                .checked_add(self.offset_drain_timeout.get_duration())
                .map_or(flush_by, |configured| configured.min(flush_by));
            let _result = reader.flush_until(drain_deadline).await;
        }
        reader.leave_until(deadline).await;
        self.heartbeat = None;
    }

    /// Under `CommitAfter::Processing`, the message that the stream yielded last counts once the
    /// stream is polled again or shuts down.
    pub(crate) fn count_uncounted(&mut self) {
        if let Some((checkpoint, ends_batch)) = self.uncounted.take() {
            self.count(checkpoint, ends_batch);
        }
    }
}

#[cfg(test)]
mod tests;
