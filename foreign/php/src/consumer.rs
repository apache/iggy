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

use std::sync::Arc;
use std::time::Duration;

use ext_php_rs::{
    exception::PhpResult,
    php_class, php_impl,
    types::{ZendCallable, Zval},
    zend::BailoutGuard,
};
use iggy::prelude::{IggyConsumer as RustIggyConsumer, IggyConsumerState};
use tokio::sync::{Mutex, MutexGuard, OwnedMutexGuard};
use tokio::time::{Instant, timeout};

use crate::client::optional_unsigned;
use crate::error::to_php_exception;
use crate::message_iterator::MessageIterator;
use crate::reader::block_on_write;
use crate::receive_message::{Checkpoint, PollingStrategy, ReceiveMessage};
use crate::runtime::runtime;

/// Time budget for flushing already-counted auto-commit offsets and leaving the consumer group
/// when a consumer is destroyed without calling `shutdown()`.
const DROP_TIMEOUT: Duration = Duration::from_secs(2);

/// Shared handle held by `IggyConsumer` and its iterators so drop cleanup runs only once the
/// last reference is gone.
pub struct ConsumerHandle {
    pub(crate) inner: Arc<Mutex<RustIggyConsumer>>,
    owner_pid: u32,
}

impl ConsumerHandle {
    pub(crate) fn new(consumer: RustIggyConsumer) -> Self {
        Self {
            inner: Arc::new(Mutex::new(consumer)),
            owner_pid: std::process::id(),
        }
    }
}

impl Drop for ConsumerHandle {
    fn drop(&mut self) {
        // Never touch inherited runtime sockets in a forked child or re-enter Tokio from inside
        // an active runtime context.
        if std::process::id() != self.owner_pid || tokio::runtime::Handle::try_current().is_ok() {
            return;
        }
        let Ok(mut consumer) = self.inner.try_lock() else {
            return;
        };
        if consumer.is_shutdown() {
            return;
        }
        let deadline = Instant::now() + DROP_TIMEOUT;
        runtime().block_on(consumer.flush_counted_and_leave(deadline));
    }
}

/// A PHP class representing the Iggy consumer.
#[php_class]
#[php(name = "Iggy\\Consumer")]
pub struct IggyConsumer {
    pub(crate) handle: Arc<ConsumerHandle>,
    /// Reads and commits without `inner`, which a `consumeMessages()` run holds while its callback
    /// runs.
    pub(crate) state: IggyConsumerState,
    pub(crate) name: String,
    pub(crate) stream: String,
    pub(crate) topic: String,
}

#[php_impl]
impl IggyConsumer {
    /// Get the last consumed offset or null if no offset has been consumed yet.
    pub fn get_last_consumed_offset(&self, partition_id: u32) -> Option<u64> {
        self.state.get_last_consumed_offset(partition_id)
    }

    /// Get the last stored offset or null if no offset has been stored yet.
    pub fn get_last_stored_offset(&self, partition_id: u32) -> Option<u64> {
        self.state.get_last_stored_offset(partition_id)
    }

    /// Gets the name of the consumer group.
    pub fn name(&self) -> String {
        self.name.clone()
    }

    /// Gets the current partition id or 0 if no messages have been polled yet.
    pub fn partition_id(&self) -> u32 {
        self.state.partition_id()
    }

    /// Gets the stream identifier this consumer is configured for.
    pub fn stream(&self) -> String {
        self.stream.clone()
    }

    /// Gets the topic identifier this consumer is configured for.
    pub fn topic(&self) -> String {
        self.topic.clone()
    }

    /// Stores the provided offset for the provided partition id.
    ///
    /// If `partition_id` is null, at least one message must have been polled first.
    ///
    /// It always sends, also an offset below the stored one. The offset is committed under the
    /// partition context of the latest message consumed from that partition. After the
    /// partition was recreated or changed owner, that context can be newer than the message's,
    /// and the offset then lands on the newer partition. Use commit($message->checkpoint()) to
    /// commit under the context that delivered the message.
    ///
    /// When nothing was consumed from that partition, the store uses the context of its route
    /// and can fail once with `HistoryUnavailable` (87), or `ConsumerGroupPartitionNotOwned`
    /// (5009), after another client deleted and recreated the partition. The failed route is
    /// dropped, and the next call routes again.
    ///
    /// The call ends at a deadline 10 s after its start, as `commit()` does.
    pub fn store_offset(&self, offset: u64, partition_id: Option<u32>) -> PhpResult {
        let partition_id = self.partition_id_or_current_after_poll(partition_id)?;
        block_on_write(self.state.store_offset(offset, partition_id)).map_err(to_php_exception)
    }

    /// Stores the offset of a checkpoint that this consumer delivered, which covers every
    /// earlier message of its partition.
    ///
    /// Pass $`message->checkpoint()` to commit a message after later polls or a rebalance. A
    /// checkpoint of an older generation of its partition, after `seek()` or a new assignment, or
    /// at or below the last commit of its generation, stores nothing. One from a deleted or
    /// recreated partition fails with `HistoryUnavailable` (87). If the consumer group owner
    /// changes while the partition stays assigned, the consumer checks the server's stored offset
    /// against its starting position, confirmed progress, and writes or reads that may have
    /// committed. If the offset is consistent, it retries under the installed owner; otherwise,
    /// conflicting progress ends the assignment and fails with `ConsumerGroupPartitionNotOwned`
    /// (5009). A checkpoint that this consumer did not
    /// deliver, and every commit under `CommitPolicy::onRead()`, fail with `InvalidCommand` (3).
    /// The call ends at a deadline 10 s after its start, as `PartitionReader::commit()` does.
    pub fn commit(&self, checkpoint: &Checkpoint) -> PhpResult {
        block_on_write(self.state.commit(checkpoint.inner)).map_err(to_php_exception)
    }

    /// Counts a checkpoint that this consumer delivered under `CommitPolicy::auto()` and stores
    /// nothing now: the policy stores the latest counted position of its partition. With
    /// `CommitAfter::Marked` only marks count. It works also in a `consumeMessages()` callback.
    /// Without `CommitPolicy::auto()`, and for a checkpoint that this consumer did not deliver,
    /// it throws `InvalidCommand` (3).
    pub fn mark(&self, checkpoint: &Checkpoint) -> PhpResult {
        self.state.mark(checkpoint.inner).map_err(to_php_exception)
    }

    /// Sets the next read position of a partition and drops the rest of its current batch. Under
    /// `CommitPolicy::onRead()`, a seek to an offset above 0 first stores the offset before it, so
    /// a restart resumes at the new position. A seek to offset 0 or `PollingStrategy::first()`
    /// deletes the stored offset, and a seek to a timestamp stores the offset before the first
    /// message at the timestamp, if there is one. A failed read, lookup, store or delete fails
    /// the seek with its exception and moves nothing. Every other seek stores nothing. The call
    /// ends at a deadline 10 s after its start, as `commit()` does.
    ///
    /// It also resumes a partition that stopped, for example after `HistoryUnavailable` (87), or
    /// after a message that does not decode: seek to the `skip` of its `ReadException`. A
    /// partition that the consumer does not read, and a continuation of another partition, fail
    /// with `InvalidCommand` (3). A partition that left its group assignment or whose stored
    /// offset another member advanced fails with `ConsumerGroupPartitionNotOwned` (5009; VSR
    /// client ID `0` means a local ownership check). Under `CommitPolicy::onRead()`, a lost read
    /// that cannot be separated from a retention trim after an owner change fails with
    /// `FetchProgressUncertain` (14010), and a read of the partition with an unknown outcome
    /// fails with `PartitionLaneBlocked` (14009). Resolve any offset write with `resolveOperation()` first. Use `abandonOperation()` for an unresolved poll.
    pub fn seek(&self, partition_id: u32, start: &PollingStrategy) -> PhpResult {
        let result = {
            let mut consumer = lock_consumer(&self.handle.inner, "seek()")?;
            block_on_write(consumer.seek(partition_id, start.into()))
        };
        result.map_err(to_php_exception)
    }

    /// Deletes the stored offset for the provided partition id.
    ///
    /// If `partition_id` is null, at least one message must have been polled first.
    ///
    /// The delete uses the context of its route. It can fail once with `HistoryUnavailable`
    /// (87), or `ConsumerGroupPartitionNotOwned` (5009), after another client deleted and
    /// recreated the partition. The failed route is dropped, and the next call routes again.
    /// The call ends at a deadline 10 s after its start, as `commit()` does.
    pub fn delete_offset(&self, partition_id: Option<u32>) -> PhpResult {
        let partition_id = self.partition_id_or_current_after_poll(partition_id)?;
        block_on_write(self.state.delete_offset(partition_id)).map_err(to_php_exception)
    }

    /// Consumes messages with a PHP callback, and returns how many it consumed.
    ///
    /// The callback is called as callback(ReceiveMessage $message). A finite limit is required.
    /// The run ends after `limit` messages, after `shutdown()`, or with an exception.
    ///
    /// Under `CommitPolicy::auto()`, a message counts before its callback with
    /// `CommitAfter::Delivery`, and after its callback returns with `CommitAfter::Processing`. An
    /// exception of the callback ends the run, and `consumeMessages()` throws it. Its message
    /// stays uncounted under `CommitAfter::Processing`. Continuing on the same consumer can commit past it. To replay it, seek to its offset or start a new consumer with `Next` in the same group before any later commit.
    ///
    /// The consumer retries temporary read failures. An error that ends the run throws
    /// `Iggy\Exception\ReadException`. `HistoryUnavailable` (87) or six consecutive refusals such
    /// as `Unauthorized` (41) or a missing partition stop the partition until `seek()`. A blocked
    /// lane, a shut down client or a failure to reconnect without the caller also ends the run.
    ///
    /// Under `CommitPolicy::onRead()`, if `revoked` is true or `lost` gives a range, call
    /// `consumeMessages()` again without abandoning or seeking. For a blocked partition, call `resolveOperation()` first to settle a retained offset store or delete. A committing poll reports `FetchProgressUncertain` or, over HTTP, `FeatureUnavailable`. Call `abandonOperation()` for that poll. Abandoning an unresolved write discards its outcome. Resume a stopped partition with `seek()` even if a late binary reply freed it and abandonment reports `not_retained`.
    ///
    /// With `idle_timeout_micros`, a run that gets no message for that long ends and returns
    /// the count of the messages it consumed, so a single-threaded worker regains control on an
    /// idle topic. Null waits without a limit.
    ///
    /// The callback can call `commit()`, `mark()`, `storeOffset()`, `deleteOffset()` and the getters. `seek()`,
    /// `shutdown()`, `iterMessages()` and `consumeMessages()` throw in the callback, because the run
    /// holds the consumer.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PHP passes its callable through the owned ZendCallable extractor"
    )]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "BailoutGuard holds the consumer lock across the callback loop until consumeMessages finishes"
    )]
    pub fn consume_messages(
        &self,
        callback: ZendCallable,
        limit: u32,
        idle_timeout_micros: Option<&Zval>,
    ) -> PhpResult<u32> {
        let idle_timeout = optional_unsigned::<u64>(idle_timeout_micros, "idle_timeout_micros")?
            .map(Duration::from_micros);
        // A PHP fatal error in the callback longjmps past this Rust frame. Wrapping the owned
        // lock guard in `BailoutGuard` ensures ext-php-rs releases the consumer lock and leaves
        // the interrupted message uncounted before unwinding further.
        let mut consumer = BailoutGuard::new(lock_consumer_owned(
            &self.handle.inner,
            "consumeMessages()",
        )?);
        if limit == 0 {
            return Ok(0);
        }
        consumer.warn_if_manual_commits();
        let mut processed_count = 0;

        loop {
            let next = if let Some(buffered) = consumer.try_take_buffered_message() {
                Some(buffered)
            } else {
                let waited = runtime().block_on(async {
                    match idle_timeout {
                        Some(idle_timeout) => {
                            timeout(idle_timeout, consumer.next_consume_message())
                                .await
                                .ok()
                        }
                        None => Some(consumer.next_consume_message().await),
                    }
                });
                match waited {
                    None => {
                        let _: bool = consumer.end_wait();
                        return Ok(processed_count);
                    }
                    Some(Ok(message)) => message,
                    Some(Err(error)) => {
                        drop(consumer);
                        return Err(to_php_exception(*error));
                    }
                }
            };
            let Some((received, ends_batch)) = next else {
                return Ok(processed_count);
            };
            let checkpoint = received.checkpoint();
            consumer.before_consume_callback(checkpoint, ends_batch);
            let message = ReceiveMessage::from(received);
            // Outside `block_on`, because a binding call in the callback blocks on the runtime
            // again, and a nested `block_on` panics.
            let called = callback.try_call_with_named(&[&message], &[]);
            if let Err(error) = called {
                drop(consumer);
                return Err(to_php_exception(error));
            }
            consumer.after_consume_callback(checkpoint, ends_batch);
            processed_count += 1;
            if processed_count >= limit {
                return Ok(processed_count);
            }
        }
    }

    /// Returns an iterator over messages for use with foreach.
    ///
    /// All iterators of one consumer share a stream. `valid()` checks availability without
    /// delivery. `current()` takes the message. Neither `next()` nor `rewind()` reads ahead.
    /// Taking a message through another iterator counts the previous message under
    /// `CommitAfter::Processing`. A nested `consumeMessages()` counts its own successful
    /// callbacks. A later commit in the same partition can cover the outer message.
    ///
    /// With `idle_timeout_micros`, the iteration ends when no message arrives for that long,
    /// and a later foreach over the same iterator reads on. Null waits without a limit.
    ///
    /// Under `CommitPolicy::auto()`, a message counts when the iterator yields it with
    /// `CommitAfter::Delivery`, and when the iterator moves past it with `CommitAfter::Processing`. A
    /// failed read throws Iggy\Exception\ReadException. The consumer stays usable and retries by
    /// itself. `HistoryUnavailable` (87) and six refusals in a row that a retry does not change,
    /// such as Unauthorized (41), stop their partition until `seek()`.
    pub fn iter_messages(&self, idle_timeout_micros: Option<&Zval>) -> PhpResult<MessageIterator> {
        let idle_timeout = optional_unsigned::<u64>(idle_timeout_micros, "idle_timeout_micros")?
            .map(Duration::from_micros);
        Ok(MessageIterator::new(Arc::clone(&self.handle), idle_timeout))
    }

    /// Stops the consumer after its queued offset stores.
    ///
    /// Under `CommitPolicy::auto()`, it stores the latest counted position of each partition. With
    /// `CommitPolicy::onRead()`, it moves the offset of each
    /// partition back to the last delivered message, so the next run reads the prefetched
    /// messages again. A group member then leaves its group. Afterwards `consumeMessages()`
    /// returns at once and `iterMessages()` ends. A second call does nothing.
    ///
    /// When the last reference to the consumer and its iterators disappears without shutdown,
    /// cleanup makes a best-effort attempt to flush already counted automatic offsets and leave
    /// the group within two seconds. It skips unfinished work and does not rewind `onRead()`
    /// prefetches. A failed leave can keep the member in the group until its session ends.
    ///
    /// `shutdown()` throws if an automatic offset store fails or times out during the drain. With
    /// `onRead()`, it throws the first rewind failure or `FetchProgressUncertain` (14010) when a
    /// lost read cannot be separated from a retention trim after an owner change. If a partition
    /// remains blocked, it throws `PartitionLaneBlocked` (14009). Resolve an offset write with `resolveOperation()` or release a committing poll with `abandonOperation()` before starting a new consumer.
    pub fn shutdown(&self) -> PhpResult {
        let result = {
            let mut consumer = lock_consumer(&self.handle.inner, "shutdown()")?;
            runtime().block_on(consumer.shutdown())
        };
        result.map_err(to_php_exception)
    }
}

impl IggyConsumer {
    fn partition_id_or_current_after_poll(
        &self,
        partition_id: Option<u32>,
    ) -> PhpResult<Option<u32>> {
        if let Some(partition_id) = partition_id {
            return Ok(Some(partition_id));
        }

        let current_partition_id = self.state.partition_id();
        if self
            .state
            .get_last_consumed_offset(current_partition_id)
            .is_none()
        {
            return Err(to_php_exception(
                "'partition_id' is required until at least one message has been polled",
            ));
        }

        Ok(Some(current_partition_id))
    }
}

/// The offset that a consumer stored on a partition.
#[php_class]
#[php(name = "Iggy\\ConsumerOffsetInfo")]
pub struct ConsumerOffsetInfo {
    pub(crate) partition_id: u32,
    pub(crate) current_offset: u64,
    pub(crate) stored_offset: u64,
}

#[php_impl]
impl ConsumerOffsetInfo {
    /// The partition of the offset.
    #[php(getter, change_case = "snake_case")]
    pub const fn partition_id(&self) -> u32 {
        self.partition_id
    }

    /// The offset of the last message of the partition when the offset was read.
    #[php(getter, change_case = "snake_case")]
    pub const fn current_offset(&self) -> u64 {
        self.current_offset
    }

    /// The stored offset.
    #[php(getter, change_case = "snake_case")]
    pub const fn stored_offset(&self) -> u64 {
        self.stored_offset
    }
}

/// Locks the consumer for a call that needs it alone.
///
/// A `consumeMessages()` run holds the consumer while its callback runs on this thread, so a call
/// from the callback that waited for the lock would wait forever.
pub fn lock_consumer<'a>(
    consumer: &'a Mutex<RustIggyConsumer>,
    call: &str,
) -> PhpResult<MutexGuard<'a, RustIggyConsumer>> {
    consumer
        .try_lock()
        .map_err(|_| to_php_exception(format!("{call} cannot run while consumeMessages() runs")))
}

fn lock_consumer_owned(
    consumer: &Arc<Mutex<RustIggyConsumer>>,
    call: &str,
) -> PhpResult<OwnedMutexGuard<RustIggyConsumer>> {
    Arc::clone(consumer)
        .try_lock_owned()
        .map_err(|_| to_php_exception(format!("{call} cannot run while consumeMessages() runs")))
}
