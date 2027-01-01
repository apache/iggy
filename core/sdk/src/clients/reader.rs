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

use std::collections::VecDeque;
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::{pending, poll_fn};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use async_broadcast::Receiver;
use bytes::Bytes;
use iggy_common::{
    AssignmentVersion, AutoCommit, Checkpoint, CommitAfter, CommitPolicy, Consumer,
    ConsumerGroupClientState, ConsumerKind, DiagnosticEvent, EncryptorKind, Identifier, IggyError,
    MessageClient, NonZeroIggyDuration, PollOptions, PolledMessages, PollingKind, PollingStrategy,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at, timeout_at};

use super::client::HeartbeatOwner;
use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::driver::{STORE_DEADLINE, with_deadline};
use membership::Membership;
use progress::{Progress, in_close};
use worker::Worker;
use worker::{lasting_refusal, permanent_refusal, probe_options};

#[cfg(test)]
mod cluster_tests;
#[cfg(feature = "reader-diagnostics")]
mod diagnostics;
#[cfg(test)]
pub(crate) mod fixtures;
pub(crate) mod membership;
pub(crate) mod progress;
mod worker;

const ORDERING: Ordering = Ordering::SeqCst;
/// Shared by the final owner checks, offset writes and group leave after active reads settle.
pub(crate) const CLOSE_BUDGET: Duration = Duration::from_secs(10);

/// Reads the partitions of a topic in batches, with routing, prefetch and the positions of each
/// partition inside. Build one with [`IggyClient::reader`](crate::prelude::IggyClient::reader).
///
/// - A standalone consumer reads the partitions of its builder. A consumer group reads the
///   assignment of its member, and the reader joins the group, joins again after a session loss
///   and leaves it in [`close`](Self::close).
/// - [`next`](Self::next) returns the next batch of one partition, in offset order within one
///   generation of the partition: from its first read, from each [`seek`](Self::seek), and from
///   each new assignment to this member.
/// - The [`CommitPolicy`] of the options decides who stores offsets. With `Manual`,
///   [`commit`](Self::commit) stores the offset of a checkpoint. With `OnRead`, the server stores
///   the offset of each reply, the reader reads only while [`next`](Self::next) waits and then
///   fills its budget (one fetch per primary that may wait for messages, the partitions with
///   messages left behind spread over the other slots), the start of the builder applies only
///   to a partition without a stored offset, a [`seek`](Self::seek) to an offset above 0 stores
///   the offset before it, a seek to offset 0 deletes the stored offset, and
///   [`close`](Self::close) moves the offset back to the last delivered message. A partition
///   that leaves the assignment still hands over the batches that the server stored for it.
///   `close` does not move the offset back over these batches, also when the partition comes
///   back. So the ones that the application did not take before `close` are lost for the group.
///   A crash, or a reader dropped without `close`, loses the batches that the server stored but
///   the application did not take: up to the effective budget, which holds at least 32 batches.
///   `Auto` and `Manual` store offsets after delivery instead. With `Auto`,
///   the reader counts each batch as its [`CommitAfter`] says, or each [`mark`](Self::mark), and
///   stores the latest counted position at the interval or the event of the policy, before a
///   rebalance takes a partition away, and in [`close`](Self::close).
/// - The reader stays usable after a [`ReadError`] and retries by itself. `HistoryUnavailable`
///   stops its partition until a `seek` when the position came from an earlier read of a history
///   that is gone. A refusal that a quick retry does not change, such as `Unauthorized`,
///   `PartitionNotFound`, or `ConsumerGroupPartitionNotOwned` again after the refresh that each
///   one starts, is retried after a wait. The wait starts at the retry interval and doubles with
///   each refusal in a row, up to 32 times that interval. Six in a row give one error.
///   They also stop the partition until a `seek`, except `ConsumerGroupPartitionNotOwned`: the
///   partition is no leave, so it reads on, and the count starts again.
/// - With `OnRead`, the reader reads each partition from its stored offset after a delivery, so
///   the server refuses the commit of an older read once the offset moved. A read whose reply is
///   lost can still have stored its offset. The reader then abandons its operation, and while it
///   holds that lost read, a next read that skips messages makes it read the skipped messages
///   again by offset without a commit and hand them over first, unless the partition now has a
///   different owner whose stored progress moved past the lost read's range. Without a lost read,
///   such a read goes on from where it starts, because the application or another session stored
///   that offset. [`ReadError::lost`] covers the full gap, including offsets that retention or a refusal prevented the reader from recovering and offsets another member processed. If [`ReadError::revoked`] is also true, the lost poll committed the range before a rebalance moved the partition. No member delivers those offsets automatically. The reader reports the gap before any retained batch and then any error that stopped the partition.
/// - Dropping the reader stops its tasks without waiting, and it moves no offset back.
pub struct PartitionReader {
    config: Arc<Config>,
    shared: Arc<Shared>,
    receiver: mpsc::UnboundedReceiver<Reply>,
    /// The batches of the received replies, one partition each, in arrival order.
    queue: VecDeque<Entry>,
    #[cfg(feature = "reader-diagnostics")]
    split_size: diagnostics::BatchSize,
    task: Option<JoinHandle<()>>,
    /// With `CommitAfter::Processing`: the last batch that `next()` returned, which counts once
    /// the application asks for the next one or closes the reader.
    uncounted: Option<(Checkpoint, u32)>,
    /// Stores the counted positions under `CommitPolicy::Auto`.
    committer: Option<Committer>,
    /// Keeps the client's heartbeat task alive until this reader closes or drops.
    _heartbeat: Option<Arc<HeartbeatOwner>>,
}

/// Lock-free handle to commit, mark, query partitions, or end `OnRead` demand on a
/// [`PartitionReader`] without waiting on an in-flight read or seek.
#[doc(hidden)]
#[derive(Clone)]
pub struct PartitionReaderState {
    shared: Arc<Shared>,
    on_read: bool,
}

impl PartitionReaderState {
    /// Stores a checkpoint from this reader, see [`PartitionReader::commit`].
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`PartitionReader::commit`].
    pub async fn commit(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        if self.on_read {
            return Err(IggyError::InvalidCommand);
        }
        self.shared.progress.commit(checkpoint).await
    }

    /// Counts a checkpoint from this reader under `CommitPolicy::Auto`, see
    /// [`PartitionReader::mark`].
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`PartitionReader::mark`].
    pub fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        self.shared.progress.mark(checkpoint)
    }

    /// The partitions that the reader currently reads, see [`PartitionReader::partitions`].
    #[must_use]
    pub fn partitions(&self) -> Vec<u32> {
        self.shared.partitions()
    }

    /// Stops `OnRead` demand and wakes the worker to cancel any parked committing read,
    /// without needing exclusive access to the reader handle.
    #[must_use]
    pub fn end_wait(&self) -> bool {
        self.shared.end_wait(self.on_read)
    }
}

/// The store task of a reader under `CommitPolicy::Auto`. It sends one store at a time, so the
/// stores of one partition go out in order.
struct Committer {
    stop: Arc<Notify>,
    drain_deadline: watch::Sender<Option<Instant>>,
    task: JoinHandle<Result<(), IggyError>>,
}

/// An error of a read. The reader stays usable after it and retries by itself.
///
/// Later releases can add fields. Code outside this crate builds one with [`ReadError::new`]
/// and sets the other fields on it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ReadError {
    /// The partition of the error. `None` for an error of the whole reader.
    pub partition_id: Option<u32>,
    /// The cause, for example a refusal of the server, a failed connection or a message that does
    /// not decode. For a [`lost`](Self::lost) range or revoked assignment report,
    /// `FetchProgressUncertain` with the operation of the lost read, or `0` when no retained
    /// operation applies.
    pub error: IggyError,
    /// For a message that does not decode: the continuation after it. The reader reads the
    /// message again until a [`seek`](PartitionReader::seek) to this continuation skips it. The
    /// messages before it arrive in a batch before this error. `None` for every other error.
    pub skip: Option<PollingStrategy>,
    /// For a message that does not decode: its offset, when its frame decoded and a later step
    /// failed. `None` when decoding stopped before the offset or for any other error.
    pub offset: Option<u64>,
    /// For an unresolved `OnRead` read whose partition left or stopped before a later read could
    /// bound the gap: the first offset that may be missing. `None` when unknown or for any other
    /// error.
    pub first_missing: Option<u64>,
    /// True when this `FetchProgressUncertain` report belongs to an assignment that ended. Do not
    /// abandon the operation or seek, even if the partition has since returned.
    pub revoked: bool,
    /// For a message that does not decode: the record as the reply carried it, its frame
    /// header, payload and user headers before any decryption. For malformed framing, the rest
    /// of the records from where decoding stopped. For an HTTP reply that is not JSON, the
    /// response body. `None` for a message that does not decrypt over HTTP, which carries no
    /// records.
    pub record: Option<Bytes>,
    /// The inclusive range skipped after a lost read. It can include offsets another member processed or offsets the reader could not recover after retention or a refusal. If [`Self::revoked`] is also true, the lost poll committed the range before the partition moved and no member delivers it automatically. Read again without seeking to receive any retained batch and then any error that stopped the partition. Other errors carry `None`.
    pub lost: Option<RangeInclusive<u64>>,
}

/// The fixed configuration of a reader.
pub(crate) struct Config {
    #[cfg(feature = "reader-diagnostics")]
    pub(super) queue_probe: Arc<diagnostics::QueueProbe>,
    pub(super) client: Arc<ClientWrapper>,
    pub(super) stream: Arc<Identifier>,
    pub(super) topic: Arc<Identifier>,
    pub(super) consumer: Arc<Consumer>,
    /// The partitions of a standalone consumer. Empty for a group.
    pub(super) partitions: Vec<u32>,
    /// The start of a partition without a position. `First` is `Offset(0)`, or `Next` with
    /// `OnRead`. With `OnRead`, a start other than `Next` applies only to a partition without a
    /// stored offset.
    pub(super) start: PollingStrategy,
    pub(super) options: PollOptions,
    /// The replies that the budget holds: reads in flight, queued replies and errors.
    pub(super) slots: usize,
    pub(super) encryptor: Option<Arc<EncryptorKind>>,
    pub(super) retry_interval: Duration,
}

/// The state that the fetch loop shares with the reader handle.
pub(crate) struct Shared {
    pub(super) progress: Arc<Progress>,
    /// A change of the connection moves it. Without `OnRead`, a reply of an older epoch is stale.
    pub(super) epoch: AtomicU64,
    /// With `OnRead`: a `next()` waits, and the queue and the channel are empty.
    pub(super) demand: AtomicBool,
    /// With `OnRead`: `end_wait()` asked the worker to cancel any parked committing reads.
    pub(super) cancel_idle: AtomicBool,
    pub(super) closing: AtomicBool,
    pub(super) can_poll: AtomicBool,
    /// The partitions that the reader reads, for `partitions()` and `seek`.
    pub(super) partitions: Mutex<Vec<u32>>,
    /// Shared with `IggyConsumer`, which creates a missing group.
    pub(super) membership: Option<Arc<Membership>>,
    /// The group state and the key of a group reader.
    pub(super) assignment_state: Option<(Arc<ConsumerGroupClientState>, String)>,
}

/// One slot of the budget, which covers the whole possible reply. Keep it until the batch is
/// handed over: message slices can share its backing allocation.
struct FetchCapacity {
    permit: Option<OwnedSemaphorePermit>,
    wake: Arc<Notify>,
}

/// One item of the channel from the fetch loop: the batches of one reply, each of one
/// partition, in reply order, or an error.
struct Reply {
    #[cfg(feature = "reader-diagnostics")]
    ticket: Option<diagnostics::Ticket>,
    epoch: u64,
    assignment: Option<AssignmentVersion>,
    result: Result<Vec<PolledMessages>, Refusal>,
    capacity: Arc<FetchCapacity>,
}

/// An error with the generation of its partition when the reader reported it. An error of a
/// partition counts until a new generation, so the stop of a partition is never lost. An error
/// of the whole reader counts within its epoch.
struct Refusal {
    error: ReadError,
    generation: Option<u64>,
}

struct Entry {
    #[cfg(feature = "reader-diagnostics")]
    queued_at: Option<Instant>,
    epoch: u64,
    assignment: Option<AssignmentVersion>,
    result: Result<PolledMessages, Refusal>,
    /// The slot returns when the last batch of its reply leaves the reader.
    capacity: Arc<FetchCapacity>,
}

/// Keeps a batch in the budget of its reader until the last message is handed over.
pub(crate) struct Hold {
    capacity: Arc<FetchCapacity>,
    shared: Arc<Shared>,
    on_read: bool,
    epoch: u64,
    assignment: Option<AssignmentVersion>,
    partition: u32,
    generation: u64,
    /// The generation changes of the reader when the generation was last found current.
    generation_checked: Option<u64>,
    /// The assignment changes of the group state when the assignment was last found current.
    checked: Option<u64>,
}

impl PartitionReader {
    pub(super) fn start(
        config: Arc<Config>,
        shared: Arc<Shared>,
        events: Option<Receiver<DiagnosticEvent>>,
        heartbeat: Option<Arc<HeartbeatOwner>>,
    ) -> Self {
        let (receiver, task) = spawn_worker(&config, &shared, events);
        let committer = config
            .auto()
            .map(|auto| Committer::spawn(Arc::clone(&shared.progress), auto.interval));
        Self {
            config,
            shared,
            receiver,
            queue: VecDeque::new(),
            #[cfg(feature = "reader-diagnostics")]
            split_size: diagnostics::BatchSize::default(),
            task: Some(task),
            uncounted: None,
            committer,
            _heartbeat: heartbeat,
        }
    }

    /// The next batch of one partition. Never empty, and it has no time limit. Cancel safe: a
    /// dropped call leaves its batch in the reader.
    ///
    /// # Errors
    ///
    /// A [`ReadError`] for a failed read, a message that does not decode, or a skipped offset
    /// range in [`ReadError::lost`] after a lost read. The reader stays usable after it. See
    /// [`PartitionReader`] for the errors that stop a partition until a [`seek`](Self::seek).
    #[expect(
        clippy::result_large_err,
        reason = "the design fixes this public signature, and an error is rare next to the batches"
    )]
    pub async fn next(&mut self) -> Result<PolledMessages, ReadError> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// For language bindings: polls the next batch without holding an exclusive reference across
    /// an `.await`, so another thread can `seek()` or `close()` while `next` waits.
    #[doc(hidden)]
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Result<PolledMessages, ReadError>> {
        self.count_uncounted();
        match self.poll_held(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok((batch, hold))) => Poll::Ready(Ok(self.finish_batch(batch, hold))),
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
        }
    }

    /// For language bindings: pops an already-buffered batch synchronously without entering the
    /// async runtime or registering a waker.
    #[doc(hidden)]
    pub fn try_next_buffered(&mut self) -> Option<Result<PolledMessages, ReadError>> {
        loop {
            if let Some(entry) = self.queue.pop_front() {
                #[cfg(feature = "reader-diagnostics")]
                self.split_size.remove_entry(&entry);
                if let Some(ready) = self.hand_over(entry) {
                    self.count_uncounted();
                    return Some(ready.map(|(batch, hold)| self.finish_batch(batch, hold)));
                }
                continue;
            }
            match self.receiver.try_recv() {
                Ok(reply) => self.split(reply),
                Err(_) => return None,
            }
        }
    }

    /// For language bindings: returns a lock-free handle for `commit`, `mark`, `partitions`,
    /// and `end_wait`.
    #[doc(hidden)]
    #[must_use]
    pub fn state(&self) -> PartitionReaderState {
        PartitionReaderState {
            shared: Arc::clone(&self.shared),
            on_read: self.config.on_read(),
        }
    }

    fn finish_batch(&mut self, batch: PolledMessages, hold: Hold) -> PolledMessages {
        if let Some(checkpoint) = batch.checkpoint() {
            self.delivered(&checkpoint);
            let messages = u32::try_from(batch.messages.len()).unwrap_or(u32::MAX);
            match self.config.auto().map(|auto| auto.after) {
                Some(CommitAfter::Delivery) => self.count(checkpoint, messages, true),
                Some(CommitAfter::Processing) => self.uncounted = Some((checkpoint, messages)),
                Some(CommitAfter::Marked) | None => {}
            }
        }
        drop(hold);
        batch
    }

    /// The next batch with its budget slot, which returns when the hold drops. It records no
    /// delivery: the caller reports each message that it hands over with
    /// [`delivered`](Self::delivered).
    pub(crate) fn poll_held(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(PolledMessages, Hold), ReadError>> {
        loop {
            if let Some(entry) = self.queue.pop_front() {
                #[cfg(feature = "reader-diagnostics")]
                self.split_size.remove_entry(&entry);
                if let Some(ready) = self.hand_over(entry) {
                    return Poll::Ready(ready);
                }
                continue;
            }
            match self.receiver.poll_recv(cx) {
                Poll::Pending => {
                    if self.config.on_read() {
                        self.shared.cancel_idle.store(false, ORDERING);
                        if !self.shared.demand.swap(true, ORDERING) {
                            self.shared.progress.wake.notify_one();
                        }
                    }
                    return Poll::Pending;
                }
                Poll::Ready(None) => {
                    let (receiver, task) = spawn_worker(&self.config, &self.shared, None);
                    self.receiver = receiver;
                    self.task = Some(task);
                    return Poll::Ready(Err(ReadError::new(None, IggyError::ClientShutdown)));
                }
                Poll::Ready(Some(reply)) => self.split(reply),
            }
        }
    }

    pub(crate) fn return_held(&mut self, batch: PolledMessages, hold: Hold) {
        #[cfg(feature = "reader-diagnostics")]
        self.split_size.add_batch(&batch);
        self.queue.push_front(Entry {
            #[cfg(feature = "reader-diagnostics")]
            queued_at: None,
            epoch: hold.epoch,
            assignment: hold.assignment,
            result: Ok(batch),
            capacity: hold.capacity,
        });
    }

    /// With `OnRead`: clears read demand without cancelling already-parked committing reads.
    /// Used when a geo consumer yields an item from one log and pauses the others.
    pub(crate) fn pause_demand(&self) -> bool {
        self.shared.pause_demand(self.config.on_read())
    }

    /// For language bindings: nobody waits for a batch any more, so with `OnRead` no new read
    /// starts until the next poll and any committing read parked on the server is cancelled.
    /// Returns whether a poll had asked for one.
    #[doc(hidden)]
    #[must_use]
    pub fn end_wait(&self) -> bool {
        self.shared.end_wait(self.config.on_read())
    }

    /// Records the last message that the application took from its partition. With `OnRead`,
    /// [`close`](Self::close) moves the offset back to it.
    pub(crate) fn delivered(&self, checkpoint: &Checkpoint) {
        self.shared.progress.deliver(checkpoint);
    }

    /// Counts `messages` up to `checkpoint` under `CommitPolicy::Auto`. `ends_batch` marks the
    /// last message of a batch.
    pub(crate) fn count(&self, checkpoint: Checkpoint, messages: u32, ends_batch: bool) {
        self.shared.progress.count(checkpoint, messages, ends_batch);
    }

    /// Counts a checkpoint that this reader delivered, under `CommitPolicy::Auto`. It stores
    /// nothing now: the policy stores the latest counted position of the partition. With
    /// `CommitAfter::Marked` only marks count, so batches processed concurrently count once they
    /// are done.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] without `CommitPolicy::Auto`, and for a checkpoint that
    /// this reader did not deliver.
    pub fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        self.shared.progress.mark(checkpoint)
    }

    /// Stores a checkpoint from this reader. Commits are serialized per partition. After an
    /// owner change, the reader checks the stored offset against its known and possible progress
    /// before retrying under the installed owner. Conflicting progress ends the assignment.
    ///
    /// A checkpoint of an older generation of its partition, or at or below the last commit of
    /// its generation, stores nothing.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] with `CommitPolicy::OnRead`, and for a checkpoint that this
    /// reader did not deliver. The errors of the offset store. When the store ends with an
    /// unknown outcome, the reader abandons the operation on the client and returns
    /// [`IggyError::TransientNotCommitted`], so a later commit of the partition goes out.
    pub async fn commit(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        if self.config.on_read() {
            return Err(IggyError::InvalidCommand);
        }
        self.shared.progress.commit(checkpoint).await
    }

    /// Sets the next read position of `partition` and starts a new generation of it. It drops
    /// the queued batches of the partition, ignores its late replies and resumes a stopped
    /// partition.
    ///
    /// With `OnRead`, a seek to an offset above 0 first stores the offset before it, under the
    /// history of a continuation or else of the last delivered message, so a restart resumes at
    /// the new position. A partition that stopped with `HistoryUnavailable` stores without the
    /// history of its last delivered message, because the server lost that history. A seek to
    /// offset 0 or `First` deletes the stored offset under the same history when the server
    /// holds one, because the commit of a read never moves the offset back. A seek to a
    /// timestamp first reads one message at the timestamp without a commit, and then acts as a
    /// seek to the offset of that message under the history of that read. Without such a message
    /// it stores nothing. A failed read, store, lookup or delete fails the seek and nothing
    /// moves. Every other seek stores nothing and waits only for the seek of the partition in
    /// progress. A seek to an offset or a timestamp holds the reads of the partition until it
    /// returns. It waits for the seek of the partition in progress and for the committing read
    /// in flight.
    /// Except over HTTP, it cancels that read, which the server stops if nothing of it committed
    /// yet. The new generation drops the reply of that read, and no read of the partition starts
    /// until the new position takes effect or the seek fails. So no read from the old position
    /// commits after the store or the delete, on any transport. The first read from the new
    /// position commits as usual.
    ///
    /// A seek dropped before its store or delete changes nothing. Once that write starts, the
    /// seek finishes in the background: it keeps the hold, and it moves on success. A later
    /// seek of the partition and [`close`](Self::close) wait for it. A write with an unknown
    /// outcome fails the seek with [`IggyError::TransientNotCommitted`], which keeps the old
    /// position. The reader then abandons the operation of the
    /// write, if the client retains one, and reads again what the write may have skipped. A
    /// partition without a delivered message, or whose position names no offset, such as a
    /// start before the first read, makes the seek look the stored offset up first. After an
    /// unknown outcome, a position that names no offset reads on after that offset. A close
    /// before any batch of the partition arrived puts that offset back as it was, or deletes the
    /// offset when the server held none. A group member skips this for a partition that left it
    /// since the write.
    ///
    /// # Errors
    ///
    /// - [`IggyError::InvalidCommand`] for a partition that the reader does not read, and for a
    ///   continuation of another partition. A group reader reads no partition until the first
    ///   refresh of its assignment after `build()`, so it refuses every partition before it.
    /// - [`IggyError::ConsumerGroupPartitionNotOwned`] when the partition left the current group
    ///   assignment or another member advanced its stored offset. A VSR client ID of `0` means a
    ///   local ownership check detected the mismatch.
    /// - [`IggyError::FetchProgressUncertain`] with `OnRead` when a lost read cannot be separated
    ///   from a retention trim after an owner change.
    /// - [`IggyError::PartitionLaneBlocked`] with `OnRead`. Resolve a retained offset write first. Abandon a blocked committing poll if a late reply has not released it.
    /// - The errors of the offset store, and of the read at a timestamp, with `OnRead`.
    /// - [`IggyError::TransientNotAccepted`] with `OnRead` for a seek to a timestamp whose read
    ///   the partition did not serve: its reply is empty and names no history. Seek again.
    pub async fn seek(&mut self, partition: u32, start: PollingStrategy) -> Result<(), IggyError> {
        start.validate_partition(partition)?;
        if !self.shared.partitions().contains(&partition) {
            return Err(IggyError::InvalidCommand);
        }
        self.move_to(partition, first_as_offset(start.without_zero_context()))
            .await?;
        self.drop_replaced();
        Ok(())
    }

    /// The writes and the move of [`Self::seek`].
    async fn move_to(&self, partition: u32, start: PollingStrategy) -> Result<(), IggyError> {
        let progress = Arc::clone(&self.shared.progress);
        if !self.config.on_read() {
            let _generation = progress
                .seek(partition, start)
                .ok_or(IggyError::ConsumerGroupPartitionNotOwned(0, partition))?;
            self.shared.progress.wake.notify_one();
            return Ok(());
        }
        let writes = matches!(start.kind, PollingKind::Offset | PollingKind::Timestamp);
        let hold = if writes {
            progress.hold(partition).await?
        } else {
            progress.take_turn(partition).await?
        };
        // Checked after the hold, because the read that it waited for can leave an unknown
        // outcome.
        progress.unblock_abandoned();
        if let Some(operation) = progress.blocked(partition) {
            // With no other seek or read in progress, nothing above spends task budget. A caller
            // that retries at once would then never yield to a task that resolves or abandons the
            // operation. The hold goes first, so the yield does not keep other seeks and reads
            // from the partition.
            drop(hold);
            tokio::task::coop::consume_budget().await;
            return Err(IggyError::PartitionLaneBlocked(partition, operation));
        }
        if !writes {
            return progress
                .seek_in(partition, start, hold.assignment())
                .map(drop)
                .ok_or(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
        }
        let start = self.timestamp_as_offset(partition, start).await?;
        if start.kind != PollingKind::Offset {
            return progress
                .seek_in(partition, start, hold.assignment())
                .map(drop)
                .ok_or(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
        }
        // A seek to offset 0 deletes the stored offset, and a seek above 0 stores the offset
        // before it. Both carry the history of a continuation, else that of the last message
        // delivered in the current generation of the partition, else none. The server refuses a
        // write under a history that it lost, so a partition that stopped for one carries none.
        let context = start.context().or_else(|| {
            progress
                .last_delivered(partition)
                .filter(|delivered| {
                    progress.is_current(delivered) && !progress.lost_history(partition)
                })
                .map(|delivered| delivered.context())
        });
        match start.value.checked_sub(1) {
            Some(before) => hold.store(before, context, Some(start)).await,
            None => hold.delete(context, start).await,
        }
    }

    /// Drops the queued batches and errors that a seek replaced, so their slots return at once
    /// and the close does not rewind before them. Those of a newer generation stay.
    fn drop_replaced(&mut self) {
        while let Ok(reply) = self.receiver.try_recv() {
            self.split(reply);
        }
        let progress = &self.shared.progress;
        let on_read = self.config.on_read();
        self.queue.retain(|entry| {
            let keep = entry
                .result
                .as_ref()
                .is_err_and(|refusal| refusal.error.revoked)
                || entry
                    .generation()
                    .is_none_or(|(of, generation)| progress.keeps(of, generation, on_read));
            #[cfg(feature = "reader-diagnostics")]
            if !keep {
                self.split_size.remove_entry(entry);
            }
            keep
        });
    }

    /// With `OnRead`, a seek to a timestamp is a seek to the offset of the first message at the
    /// timestamp, which a read without a commit finds. A stored offset ahead would otherwise make
    /// the reads after the first one jump. Without such a message every later message lies after
    /// the stored offset, so the seek keeps the timestamp.
    async fn timestamp_as_offset(
        &self,
        partition: u32,
        start: PollingStrategy,
    ) -> Result<PollingStrategy, IggyError> {
        if start.kind != PollingKind::Timestamp {
            return Ok(start);
        }
        let config = &self.config;
        let probed = config
            .client
            .poll_messages(
                &config.stream,
                &config.topic,
                partition,
                &config.consumer,
                &start,
                PollOptions {
                    commit: CommitPolicy::Manual,
                    ..probe_options(config.options)
                },
            )
            .await?;
        match (probed.messages.first(), probed.context().non_zero()) {
            // The store of the seek names the history and the owner that served this read.
            (Some(first), Some(context)) => Ok(PollingStrategy::continuation(
                partition,
                PollingKind::Offset,
                first.header.offset,
                context,
            )),
            (Some(first), None) => Ok(PollingStrategy::offset(first.header.offset)),
            (None, Some(_)) => Ok(start),
            // The empty reply of a partition that could not serve the read has the zero context.
            // It does not show that no message lies at the timestamp.
            (None, None) => Err(IggyError::TransientNotAccepted),
        }
    }

    /// The partitions that the reader reads: those of a standalone consumer, or the current
    /// assignment of a group member. A group reader holds no partition until the first refresh
    /// of its assignment after `build()`.
    #[must_use]
    pub fn partitions(&self) -> Vec<u32> {
        self.shared.partitions()
    }

    /// Stops the reader. With `OnRead`, it cancels each read in flight and takes its one reply,
    /// which tells what the server stored, at most until the deadline of the read. With
    /// `Manual` it commits nothing. With `Auto`, it counts the last batch under
    /// `CommitAfter::Processing` and stores the latest counted position of each partition.
    ///
    /// With `OnRead`, it moves the offset of each partition with undelivered batches, or with a
    /// read whose reply was lost, back to its last delivered message. A partition that delivered
    /// nothing gets the offset before its first undelivered message, whatever the start, or no
    /// offset at offset 0. It does not move the offset back over the batches of a partition that
    /// left the assignment. A group reader then leaves its group.
    ///
    /// The reader waits for started seek writes to settle, then cancels in-flight `OnRead` reads on binary transports and waits up to each read's deadline. Final owner checks, offset rewinds, `Auto` flushes and group leave then share 10 s. Writes run concurrently across partitions. A group reader reserves the last quarter of the budget for leaving the group.
    ///
    /// Closing ends owner lookup retries for other writes, including application commits. Dropping the close future skips any unsent writes and the leave, so a group member can remain in its group until its session ends.
    ///
    /// # Errors
    ///
    /// The first failed store of the `OnRead` or the `Auto` close. The close abandons a store or
    /// a delete with an unknown outcome on the client, so a later reader of the partition can
    /// write. With `OnRead`, [`IggyError::FetchProgressUncertain`] means a lost read could not be separated from a trim or the final ownership check failed. The reader skips rewinds on unresolved partitions. For [`IggyError::PartitionLaneBlocked`], resolve an offset write or abandon a committing poll before another reader starts.
    pub async fn close(mut self) -> Result<(), IggyError> {
        self.shared.close_membership();
        self.shared.progress.stop_retries();
        // The rewind goes after each seek write, also of a seek dropped after its write started.
        self.shared.progress.close_seeks().await;
        self.shared.closing.store(true, ORDERING);
        self.shared.progress.wake.notify_one();
        if let Some(task) = self.task.take() {
            // A worker that failed already ended, and an `OnRead` worker cancels its committing
            // reads and waits at most until their deadlines so the server cannot commit after
            // close abandons them.
            let _: Option<()> = task.await.ok();
        }
        let deadlines = self.shared.progress.close_deadlines(None);
        let budget = deadlines.writes;
        // A seek that moved after its caller dropped it replaced batches that its call did not
        // drop.
        self.drop_replaced();
        let undelivered: Vec<PolledMessages> = self
            .queue
            .drain(..)
            .filter_map(|entry| entry.result.ok())
            .collect();
        // The worker lifts the block of an abandoned operation only at its next turn.
        self.shared.progress.unblock_abandoned();
        let (_, drain) = watch::channel(Some(budget));
        let mut result = if self.config.on_read() {
            let owned = self.shared.owned_partitions();
            STORE_DEADLINE
                .scope(
                    drain.clone(),
                    with_deadline(
                        budget,
                        in_close(
                            budget,
                            self.shared.progress.rewind(undelivered, owned.as_deref()),
                        ),
                    ),
                )
                .await
        } else {
            Ok(())
        };
        self.count_uncounted();
        if let Some(committer) = self.committer.take() {
            let committer_result = committer.stop_by(budget).await;
            let flush_result = STORE_DEADLINE
                .scope(
                    drain,
                    with_deadline(
                        budget,
                        in_close(budget, self.shared.progress.flush_counted()),
                    ),
                )
                .await;
            result = match (committer_result, flush_result) {
                (committer_result, Ok(())) => committer_result,
                (Err(committer_error), Err(IggyError::TransientNotAccepted)) => {
                    Err(committer_error)
                }
                (_, Err(flush_error)) => Err(flush_error),
            };
        }
        // The server refuses a store from a member that left, so the rewind goes first.
        if let Some(membership) = &self.shared.membership {
            let grace = deadlines
                .leave
                .checked_add(Duration::from_millis(250))
                .unwrap_or(deadlines.leave);
            let _left = timeout_at(grace, with_deadline(deadlines.leave, membership.leave())).await;
        }
        result?;
        match self.shared.progress.blocks().first() {
            Some(&(partition, operation)) => {
                Err(IggyError::PartitionLaneBlocked(partition, operation))
            }
            None => Ok(()),
        }
    }

    /// Under `CommitPolicy::Auto`, stops the store task by `deadline` and stores the latest
    /// counted position of each partition within `deadline`. The deadline is propagated into the
    /// driver and background committer so a timed-out store finishes cleanly through
    /// `abandon_unknown` instead of leaving its partition lane blocked. The reader stores nothing
    /// more after it, also not in [`close`](Self::close).
    pub(crate) async fn flush_until(&mut self, deadline: Instant) -> Result<(), IggyError> {
        self.shared.close_membership();
        let Some(committer) = self.committer.take() else {
            return Ok(());
        };
        let budget = deadline.min(Instant::now() + CLOSE_BUDGET);
        self.shared.progress.stop_retries();
        let committer_result = committer.stop_by(deadline).await;
        let (_, drain) = watch::channel(Some(deadline));
        let flush_result = STORE_DEADLINE
            .scope(
                drain,
                with_deadline(
                    deadline,
                    in_close(budget, self.shared.progress.flush_counted()),
                ),
            )
            .await;
        match (committer_result, flush_result) {
            (result, Ok(())) => result,
            (Err(committer_error), Err(IggyError::TransientNotAccepted)) => Err(committer_error),
            (_, Err(flush_error)) => Err(flush_error),
        }
    }

    /// Stops the background store task immediately without running a final flush, used when
    /// `offset_drain_timeout` is zero. Any in-flight binary store is signalled to stop at once so
    /// it abandons an uncertain operation cleanly rather than leaving its partition lane blocked.
    pub(crate) async fn skip_flush(&mut self) {
        self.shared.close_membership();
        let Some(committer) = self.committer.take() else {
            return;
        };
        self.shared.progress.stop_retries();
        let _: Option<()> = committer.stop_by(Instant::now()).await.ok();
    }

    /// Aborts the fetch worker without rewinding and leaves the consumer group within `deadline`.
    pub(crate) async fn leave_until(&mut self, deadline: Instant) {
        self.shared.close_membership();
        self.shared.progress.stop_retries();
        if let Some(task) = self.task.take() {
            task.abort();
        }
        if let Some(membership) = &self.shared.membership {
            // Keep the grace for local abandonment inside the binding's drop budget.
            let grace = Duration::from_millis(250)
                .min(deadline.saturating_duration_since(Instant::now()) / 2);
            let _left = timeout_at(
                deadline,
                with_deadline(deadline - grace, membership.leave()),
            )
            .await;
        }
    }

    /// Under `CommitAfter::Processing`, the batch that the application took last counts once
    /// it asks for the next one.
    fn count_uncounted(&mut self) {
        if let Some((checkpoint, messages)) = self.uncounted.take() {
            self.count(checkpoint, messages, true);
        }
    }

    fn hand_over(&self, entry: Entry) -> Option<Result<(PolledMessages, Hold), ReadError>> {
        let batch = match entry.result {
            Ok(batch) => batch,
            Err(Refusal {
                mut error,
                generation,
            }) => {
                let current = match (error.partition_id, generation) {
                    (Some(partition), Some(generation)) => {
                        let keep = error.revoked
                            || self.shared.progress.keeps(
                                partition,
                                generation,
                                self.config.on_read(),
                            );
                        if self.config.on_read()
                            && matches!(error.error, IggyError::FetchProgressUncertain(_))
                        {
                            error.revoked |=
                                self.shared.progress.generation(partition) != Some(generation);
                        }
                        keep
                    }
                    _ => entry.epoch == self.shared.epoch.load(ORDERING),
                };
                return current.then_some(Err(error));
            }
        };
        let stamp = batch.stamp()?;
        let mut hold = Hold {
            capacity: entry.capacity,
            shared: Arc::clone(&self.shared),
            on_read: self.config.on_read(),
            epoch: entry.epoch,
            assignment: entry.assignment,
            partition: batch.partition_id,
            generation: stamp.generation,
            generation_checked: None,
            checked: None,
        };
        if !hold.is_current() {
            return None;
        }
        if hold.on_read
            && let Some(checkpoint) = batch.checkpoint()
        {
            self.shared.progress.record_commit(checkpoint);
        }
        #[cfg(feature = "reader-diagnostics")]
        if let Some(queued_at) = entry.queued_at {
            self.trace_handoff(&batch, queued_at);
        }
        Some(Ok((batch, hold)))
    }

    fn split(&mut self, reply: Reply) {
        #[cfg(feature = "reader-diagnostics")]
        let queued_at = reply.ticket.as_ref().map(|ticket| ticket.queued_at);
        let Reply {
            epoch,
            assignment,
            result,
            capacity,
            ..
        } = reply;
        match result {
            Err(error) => self.queue.push_back(Entry {
                #[cfg(feature = "reader-diagnostics")]
                queued_at,
                epoch,
                assignment,
                result: Err(error),
                capacity,
            }),
            Ok(batches) => self.queue.extend(batches.into_iter().map(|batch| {
                #[cfg(feature = "reader-diagnostics")]
                self.split_size.add_batch(&batch);
                Entry {
                    #[cfg(feature = "reader-diagnostics")]
                    queued_at,
                    epoch,
                    assignment,
                    result: Ok(batch),
                    capacity: Arc::clone(&capacity),
                }
            })),
        }
    }
}

impl Debug for PartitionReader {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionReader")
            .field("stream", &self.config.stream)
            .field("topic", &self.config.topic)
            .field("consumer", &self.config.consumer)
            .field("options", &self.config.options)
            .field("queued", &self.queue.len())
            .finish_non_exhaustive()
    }
}

impl Drop for PartitionReader {
    fn drop(&mut self) {
        self.shared.close_membership();
        self.shared.progress.stop_retries();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl Committer {
    fn spawn(progress: Arc<Progress>, interval: Option<NonZeroIggyDuration>) -> Self {
        let stop = Arc::new(Notify::new());
        let stopped = Arc::clone(&stop);
        let (drain_deadline, drain_rx) = watch::channel(None);
        let drain_check = drain_rx.clone();
        let task = tokio::spawn(STORE_DEADLINE.scope(drain_rx, async move {
            let mut ticks = interval.map(|interval| {
                let period = interval.get_duration();
                let mut ticks = interval_at(Instant::now() + period, period);
                ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
                ticks
            });
            loop {
                // A flush after the stop would race the final one.
                tokio::select! {
                    biased;
                    () = stopped.notified() => return Ok(()),
                    () = progress.store_due() => {}
                    () = next_tick(&mut ticks) => {}
                }
                let result = progress.flush_counted().await;
                if drain_check.borrow().is_some() {
                    return result;
                }
            }
        }));
        Self {
            stop,
            drain_deadline,
            task,
        }
    }

    /// Lets a flush in flight finish, so its stores never race the final one.
    async fn stop(mut self) -> Result<(), IggyError> {
        self.stop.notify_one();
        // A task that panicked stored what it could, and the final flush stores the rest.
        (&mut self.task).await.unwrap_or(Ok(()))
    }

    /// Signals `deadline` to any in-flight binary store so it ends cleanly and abandons its
    /// operation instead of being dropped with a retained lane ticket.
    async fn stop_by(mut self, deadline: Instant) -> Result<(), IggyError> {
        let _: Option<Instant> = self.drain_deadline.send_replace(Some(deadline));
        self.stop.notify_one();
        // Active stores observe the drain signal. Allow the driver to abandon any
        // uncertain binary operation before the fallback drops the task.
        let Some(grace) = deadline.checked_add(Duration::from_secs(1)) else {
            return self.stop().await;
        };
        match timeout_at(grace, &mut self.task).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Ok(()),
            Err(_) => Err(IggyError::TransientNotCommitted),
        }
    }
}

/// A dropped `JoinHandle` detaches its task, so without this a dropped stop or close would leave
/// the store task running.
impl Drop for Committer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl ReadError {
    /// An error of `partition_id`, or of the whole reader for `None`, with no other field set.
    #[must_use]
    pub const fn new(partition_id: Option<u32>, error: IggyError) -> Self {
        Self {
            partition_id,
            error,
            skip: None,
            offset: None,
            first_missing: None,
            revoked: false,
            record: None,
            lost: None,
        }
    }

    /// Whether the reader stopped the partition of this error after refusals in a row that a
    /// quick retry does not change, or after one refusal that no retry changes. Only a
    /// [`seek`](PartitionReader::seek) reads it again.
    pub const fn is_lasting_refusal(&self) -> bool {
        self.partition_id.is_some()
            && self.skip.is_none()
            && (lasting_refusal(&self.error) || permanent_refusal(&self.error))
    }
}

impl Display for ReadError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if let Some(partition_id) = self.partition_id {
            write!(f, "partition ID: {partition_id}: ")?;
        }
        if self.revoked {
            write!(
                f,
                "unresolved read on revoked assignment (resume without abandoning or seeking)"
            )?;
        } else {
            Display::fmt(&self.error, f)?;
        }
        if let Some(first_missing) = self.first_missing {
            write!(f, ", first missing offset: {first_missing}")?;
        }
        if let Some(lost) = &self.lost {
            write!(f, ", lost offsets: {} to {}", lost.start(), lost.end())?;
        }
        Ok(())
    }
}

impl Error for ReadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.error)
    }
}

impl From<ReadError> for IggyError {
    fn from(error: ReadError) -> Self {
        error.error
    }
}

impl Config {
    pub(crate) fn is_group(&self) -> bool {
        self.consumer.kind == ConsumerKind::ConsumerGroup
    }

    pub(crate) fn on_read(&self) -> bool {
        self.options.commit == CommitPolicy::OnRead
    }

    pub(crate) const fn auto(&self) -> Option<AutoCommit> {
        match self.options.commit {
            CommitPolicy::Auto(auto) => Some(auto),
            CommitPolicy::Manual | CommitPolicy::OnRead => None,
        }
    }
}

impl Shared {
    fn close_membership(&self) {
        if let Some(membership) = &self.membership {
            membership.close();
        }
    }

    pub(super) fn pause_demand(&self, on_read: bool) -> bool {
        on_read && self.demand.swap(false, ORDERING)
    }

    pub(super) fn end_wait(&self, on_read: bool) -> bool {
        if !on_read {
            return false;
        }
        let demanded = self.demand.swap(false, ORDERING);
        self.cancel_idle.store(true, ORDERING);
        self.progress.wake.notify_one();
        demanded
    }

    fn partitions(&self) -> Vec<u32> {
        self.partitions_guard().clone()
    }

    fn set_partitions(&self, partitions: &[u32]) {
        partitions.clone_into(&mut self.partitions_guard());
    }

    /// The partitions that a group member owns now. `None` for a standalone reader.
    fn owned_partitions(&self) -> Option<Vec<u32>> {
        self.assignment_state
            .as_ref()
            .map(|(state, key)| state.assignment_snapshot(key).1)
    }

    fn partitions_guard(&self) -> MutexGuard<'_, Vec<u32>> {
        self.partitions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for FetchCapacity {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.wake.notify_one();
    }
}

impl Entry {
    /// The partition and the generation of a batch, or of an error of one partition.
    fn generation(&self) -> Option<(u32, u64)> {
        match &self.result {
            Ok(batch) => batch
                .stamp()
                .map(|stamp| (batch.partition_id, stamp.generation)),
            Err(refusal) => refusal.error.partition_id.zip(refusal.generation),
        }
    }
}

impl Hold {
    /// Whether the batch still counts: the generation of its partition, and without `OnRead`
    /// also the epoch and the assignment of a group member.
    pub(crate) fn is_current(&mut self) -> bool {
        let progress = &self.shared.progress;
        // Lock the generations only after a seek or an assignment changed them.
        let generation_changes = progress.generation_changes();
        if self.generation_checked != Some(generation_changes) {
            if !progress.keeps(self.partition, self.generation, self.on_read) {
                return false;
            }
            self.generation_checked = Some(generation_changes);
        }
        if self.on_read {
            return true;
        }
        if self.epoch != self.shared.epoch.load(ORDERING) {
            return false;
        }
        let Some((state, key)) = &self.shared.assignment_state else {
            return true;
        };
        // Lock the group state only after it changed since the last check.
        let changes = state.assignment_changes();
        if self.checked == Some(changes) {
            return true;
        }
        let current = self
            .assignment
            .is_some_and(|assignment| state.is_current_assignment(key, assignment, self.partition));
        if current {
            self.checked = Some(changes);
        }
        current
    }
}

/// The server reads `First` from offset 0, and a group fetch takes only offsets and `Next`.
pub(super) fn first_as_offset(start: PollingStrategy) -> PollingStrategy {
    if start.kind == PollingKind::First {
        PollingStrategy::offset(0)
    } else {
        start
    }
}

async fn next_tick(ticks: &mut Option<Interval>) {
    match ticks {
        Some(ticks) => {
            let _: Instant = ticks.tick().await;
        }
        None => pending().await,
    }
}

fn spawn_worker(
    config: &Arc<Config>,
    shared: &Arc<Shared>,
    events: Option<Receiver<DiagnosticEvent>>,
) -> (mpsc::UnboundedReceiver<Reply>, JoinHandle<()>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let worker = Worker::new(Arc::clone(config), Arc::clone(shared), sender, events);
    (receiver, tokio::spawn(worker.run()))
}

#[cfg(test)]
mod tests;
