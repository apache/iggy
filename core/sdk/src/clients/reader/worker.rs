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

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use async_broadcast::Receiver;
use futures_util::StreamExt;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::responses::messages::FetchMessagesResponse;
use iggy_common::locking::IggyRwLockFn;
use iggy_common::{
    AssignmentVersion, Checkpoint, Client, CommitPolicy, DecodeError, DeferredPollOptions,
    DiagnosticEvent, EncryptorKind, FetchedSection, IggyDuration, IggyError,
    MIN_DEFERRED_POLL_MAX_BYTES, MessageClient, PollOptions, PolledMessages, PollingKind,
    PollingStrategy, UndecodedRecord,
};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, timeout_at};
use tracing::{error, warn};

use super::progress::{PendingCommit, same_incarnation_and_owner};
use super::{Config, FetchCapacity, ORDERING, ReadError, Refusal, Reply, Shared, first_as_offset};
use crate::driver::{
    DEFERRED_CONSUMER_CAPACITY, MAX_DEFERRED_REQUESTS_PER_CONSUMER, with_deadline,
};
use crate::links::CANCEL_COMMITTING;

/// The longest pause between two refreshes of the assignment.
pub(super) const ASSIGNMENT_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// The pause before the refresh after a join, or after one that changed the partitions of the
/// member. A join moves ownership only once the partition logs persist the new owner, a few
/// milliseconds later. Each refresh without a change doubles the pause, up to
/// `ASSIGNMENT_REFRESH_INTERVAL`.
const ASSIGNMENT_SETTLE_PAUSE: Duration = Duration::from_millis(10);
/// The message limit of a probe, and the size of a section whose failure names its message.
const SINGLE_RECORD: u32 = 1;
/// A partition refused this many times in a row for a reason that does not pass by itself
/// reports one error. It stops until a seek, unless the reason is an owner that the member lost.
pub(super) const MAX_LASTING_REFUSALS: u32 = 6;
/// The wait after a lasting refusal doubles at most this many times.
const MAX_REFUSAL_BACKOFF_STEPS: u32 = 5;

enum Completed {
    Poll(CompletedPoll),
    Fetch(CompletedFetch),
    Lookup(CompletedLookup),
}

/// A lookup of the stored offset of one partition.
struct CompletedLookup {
    /// The fetch state that started the lookup.
    epoch: u64,
    partition: u32,
    /// The generation of the partition when the lookup started.
    generation: u64,
    /// Whether the server holds an offset of the partition.
    stored: Result<bool, IggyError>,
}

/// A poll of one partition.
struct CompletedPoll {
    /// The fetch state that started the poll.
    epoch: u64,
    kind: FetchKind,
    partition: u32,
    /// The position that the poll read from.
    strategy: PollingStrategy,
    /// The generation of the position.
    generation: u64,
    /// See [`Active::fetch`].
    fetch: u64,
    result: Result<PolledMessages, DecodeError>,
    capacity: Arc<FetchCapacity>,
    /// Set for a poll that commits its batch.
    commit: Option<PendingCommit>,
}

/// A fetch of partitions of one group.
struct CompletedFetch {
    /// The fetch state that started the fetch.
    epoch: u64,
    /// See [`Active::fetch`].
    fetch: u64,
    /// The partitions that the fetch read, each with the position that it read from and the
    /// generation of that position.
    targets: Vec<(u32, PollingStrategy, u64)>,
    /// The sections, whose records the worker decodes once the positions moved.
    result: Result<Vec<FetchedSection>, IggyError>,
    capacity: Arc<FetchCapacity>,
    /// Set for a fetch that commits its batches.
    commit: Option<PendingCommit>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FetchKind {
    /// A poll of one partition.
    Alone,
    /// A poll of one partition that neither commits nor delivers. It resolves a
    /// start other than `Offset` or `Next` before a fetch that commits reads from
    /// it, or it probes a target of a fetch that the server refused for a reason
    /// that names no target.
    Check,
    /// A fetch of the idle partitions of one group.
    Main,
    /// A fetch of the partitions of one group that became idle while its main
    /// fetch parked. It commits nothing, and each new one restarts it.
    Second,
    /// A fetch of backlogged partitions of one group that commits its batches,
    /// beside the main fetch. Its reads return at once, so several may run, and
    /// it tells them from the one fetch of the group that may park, which never
    /// restarts.
    Backlog,
    /// With `OnRead`, a lookup of the stored offset of a partition before it reads
    /// from a start other than `Next`. It reads no messages.
    Lookup,
}

/// The poll, the fetch or the lookup that holds a partition.
struct Active {
    task: AbortHandle,
    kind: FetchKind,
    /// A restart can cancel a fetch that already ended. Its reply is then stale,
    /// and the number tells it apart from the fetch that replaced it.
    fetch: u64,
    /// Set for a read that commits. Shared by the targets of a fetch.
    cancel: Option<watch::Sender<bool>>,
}

impl Active {
    /// Cancels a read that commits. It still takes its one reply, which tells what the server
    /// stored.
    fn cancel(&self) {
        if let Some(cancel) = &self.cancel {
            cancel.send_replace(true);
        }
    }

    fn cancelled(&self) -> bool {
        self.cancel.as_ref().is_some_and(|cancel| *cancel.borrow())
    }

    /// Whether the read can commit. Checks and lookups commit nothing. A catch-up poll counts
    /// too, because it returns at once.
    fn may_commit(&self) -> bool {
        !matches!(self.kind, FetchKind::Check | FetchKind::Lookup)
    }
}

/// The assignment that a refresh read.
struct Refreshed {
    /// The fetch state that started the refresh.
    epoch: u64,
    assignment: AssignmentVersion,
    partitions: Vec<u32>,
    /// The readiness groups. `None` on a transport without them, where each partition polls
    /// alone.
    groups: Option<Vec<Vec<u32>>>,
}

/// The fetch loop of a reader. Its reads run in `tasks`, and one refresh of the assignment and
/// the readiness groups runs apart from them.
struct RetainedBatch {
    batch: PolledMessages,
    capacity: Arc<FetchCapacity>,
}

pub(super) struct Worker {
    config: Arc<Config>,
    shared: Arc<Shared>,
    sender: mpsc::UnboundedSender<Reply>,
    events: Option<Receiver<DiagnosticEvent>>,
    capacity: Arc<Semaphore>,
    recovery_capacity: Arc<Semaphore>,
    retained_batches: BTreeMap<u32, RetainedBatch>,
    /// With `OnRead`: the operation of a committing read of each partition whose outcome is
    /// unknown, 0 when its error names none. Only while one is held does a `Next` read that
    /// starts past the expected offset read the skipped messages again. A later committing read
    /// that returns messages from the expected offset ends it: its store fences out the lost
    /// read on the server.
    lost_operations: BTreeMap<u32, u64>,
    /// With `OnRead`: the partitions whose seek write had an unknown outcome, until a batch
    /// arrives. A lost read only moves the stored offset forward, which the next `Next` read
    /// detects, but the write can have moved it back or deleted it. So an empty read by offset
    /// reads on by offset, not `Next`.
    read_by_offset_after_lost_write: BTreeSet<u32>,
    request_capacity: Arc<Semaphore>,
    tasks: JoinSet<Completed>,
    /// At most one refresh, apart from the fetches, so a slow one never holds
    /// their replies back.
    refreshing: JoinSet<Result<Refreshed, IggyError>>,
    /// The poll, the fetch or the lookup that holds each partition.
    active: BTreeMap<u32, Active>,
    /// Numbers the polls and the fetches.
    fetches: u64,
    /// Partitions whose next read is a poll of one message: a fetch section refused for a first
    /// record above `max_bytes`, which a poll always returns, or a message of a section that did
    /// not decode, which the poll names.
    read_alone: BTreeSet<u32>,
    /// The end of a section that did not decode. Its partition reads alone until its position
    /// passes it, so each message of the section is read once.
    read_alone_until: BTreeMap<u32, u64>,
    /// With `OnRead`: the last offset that a lost read committed past the position of a
    /// partition. The partition reads up to it again by offset without a commit, then reads
    /// `Next` again.
    catch_up: BTreeMap<u32, u64>,
    /// With `OnRead`: the operations of lost replies, which the worker abandons because the next
    /// `Next` read finds what they committed.
    abandoning: Vec<(u64, Vec<u32>)>,
    /// Partitions that probe alone after the server refused a fetch of theirs.
    probing: BTreeSet<u32>,
    /// With `OnRead`: the partitions whose check of their current position found no message.
    /// Their next checks do not hold the main fetch of their group. A mark lasts as long as the
    /// position, also across an epoch change.
    checked_empty: BTreeSet<u32>,
    /// Partitions whose last section of their position ended before the head, so their next
    /// read returns at once.
    backlogged: BTreeSet<u32>,
    /// Partitions that read nothing until a seek.
    stopped: BTreeSet<u32>,
    /// With `OnRead`: the partitions whose seek writes their stored offset. They start no read
    /// until the seek ends.
    held: BTreeSet<u32>,
    /// The lasting refusals in a row of each partition.
    lasting_refusals: BTreeMap<u32, u32>,
    /// The lasting refusals in a row of the assignment refresh.
    refresh_refusals: u32,
    /// The pause before the next refresh of a group member.
    refresh_pause: Duration,
    /// The next refresh of a group member follows a join.
    joining: bool,
    /// Each insert goes through [`Self::set_position`], which records the owner of the position.
    positions: BTreeMap<u32, PollingStrategy>,
    /// The generation of each position.
    generations: BTreeMap<u32, u64>,
    /// The position that the generation of a partition started at: that of a seek, or the
    /// first message that a `Last` or `Timestamp` start resolved to.
    seek_starts: BTreeMap<u32, PollingStrategy>,
    retry_at: BTreeMap<u32, Instant>,
    partitions: Vec<u32>,
    assignment: Option<AssignmentVersion>,
    /// The latest error of each partition, and of the whole reader, that waits for a slot.
    pending_errors: BTreeMap<Option<u32>, Refusal>,
    /// The lost ranges that wait for a slot. Only the report of a range names the offsets that
    /// the reader did not deliver, so a later error of its partition does not replace it.
    pending_losses: VecDeque<Refusal>,
    epoch: u64,
    cursor: Option<u32>,
    /// The group that the next group fetch starts the walk from, so every group gets a turn
    /// when there are fewer slots than groups.
    group_cursor: usize,
    /// The assigned partitions, grouped by primary endpoint and split to fit one
    /// fetch each. Empty while every partition polls alone.
    groups: Vec<Vec<u32>>,
    /// The fetch reply in which each partition last delivered messages. A fetch
    /// reads its targets in order, so the ones served last go to its end.
    served: BTreeMap<u32, u64>,
    replies: u64,
    /// Set when a primary moved or the membership ended, so the next turn refreshes.
    refresh_now: bool,
}

impl Worker {
    pub(super) fn new(
        config: Arc<Config>,
        shared: Arc<Shared>,
        sender: mpsc::UnboundedSender<Reply>,
        events: Option<Receiver<DiagnosticEvent>>,
    ) -> Self {
        let is_group = config.is_group();
        // The fixed partitions of a standalone reader start their generations at once, so a
        // seek before the first refresh survives it.
        let generations = if is_group {
            BTreeMap::new()
        } else {
            shared.progress.assign(&config.partitions, &[])
        };
        shared.progress.attach();
        Self {
            capacity: Arc::new(Semaphore::new(config.slots)),
            recovery_capacity: Arc::new(Semaphore::new(1)),
            retained_batches: BTreeMap::new(),
            lost_operations: BTreeMap::new(),
            read_by_offset_after_lost_write: BTreeSet::new(),
            request_capacity: Arc::new(Semaphore::new(MAX_DEFERRED_REQUESTS_PER_CONSUMER)),
            epoch: shared.epoch.load(ORDERING),
            config,
            shared,
            sender,
            events,
            tasks: JoinSet::new(),
            refreshing: JoinSet::new(),
            active: BTreeMap::new(),
            fetches: 0,
            read_alone: BTreeSet::new(),
            read_alone_until: BTreeMap::new(),
            catch_up: BTreeMap::new(),
            abandoning: Vec::new(),
            probing: BTreeSet::new(),
            checked_empty: BTreeSet::new(),
            backlogged: BTreeSet::new(),
            stopped: BTreeSet::new(),
            held: BTreeSet::new(),
            lasting_refusals: BTreeMap::new(),
            refresh_refusals: 0,
            refresh_pause: ASSIGNMENT_REFRESH_INTERVAL,
            joining: is_group,
            positions: BTreeMap::new(),
            generations,
            seek_starts: BTreeMap::new(),
            retry_at: BTreeMap::new(),
            partitions: Vec::new(),
            assignment: None,
            pending_errors: BTreeMap::new(),
            pending_losses: VecDeque::new(),
            cursor: None,
            group_cursor: 0,
            groups: Vec::new(),
            served: BTreeMap::new(),
            replies: 0,
            refresh_now: false,
        }
    }

    pub(super) async fn run(mut self) {
        if self.events.is_none() {
            self.events = Some(
                self.config
                    .client
                    .read()
                    .await
                    .subscribe_events()
                    .await
                    .new_receiver(),
            );
        }
        let mut refresh = tokio::time::interval(ASSIGNMENT_REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            if self.sender.is_closed() {
                return;
            }
            if self.shared.closing.load(ORDERING) {
                self.finish_fetches().await;
                // The close rewinds from the positions of the seeks and of their lost writes.
                self.apply_seeks();
                // A batch that the application took after a loss recorded its commit again, but
                // the lost read or write can have stored an offset past it.
                drop(PendingCommit::new(
                    Arc::clone(&self.shared.progress),
                    self.lost_operations.keys().copied().collect(),
                ));
                // The close then stores the last delivered offset over what they committed.
                self.abandon_lost().await;
                return;
            }
            if self.epoch != self.shared.epoch.load(ORDERING) {
                self.rewind();
                self.epoch = self.shared.epoch.load(ORDERING);
                refresh.reset_immediately();
            }
            self.apply_seeks();
            let requested = self.shared.progress.take_refresh();
            if std::mem::take(&mut self.refresh_now) || requested {
                refresh.reset_immediately();
            }
            self.abandon_lost().await;
            self.shared.progress.unblock_abandoned().await;
            self.answer_holds();
            let enabled = self.shared.can_poll.load(ORDERING)
                || !self.config.client.read().await.can_recover().await;
            self.flush_errors();
            if enabled {
                self.schedule();
            }
            let retry_at = self
                .retry_at
                .values()
                .min()
                .copied()
                .unwrap_or_else(|| Instant::now() + ASSIGNMENT_REFRESH_INTERVAL);
            tokio::select! {
                _ = self.sender.closed() => return,
                _ = self.shared.progress.wake.notified() => {},
                _ = tokio::time::sleep_until(retry_at), if !self.retry_at.is_empty() => {
                    self.retry_at.retain(|_, deadline| *deadline > Instant::now());
                },
                _ = refresh.tick() => {
                    if enabled && self.refreshing.is_empty() {
                        let deadline = Instant::now() + self.request_timeout();
                        self.refreshing.spawn(with_deadline(deadline, self.read_assignment()));
                    }
                },
                Some(refreshed) = self.refreshing.join_next(), if !self.refreshing.is_empty() => {
                    match refreshed {
                        Ok(Ok(refreshed)) => {
                            self.refresh_refusals = 0;
                            let changed = self.joining || self.partitions != refreshed.partitions;
                            if self.apply(refreshed) {
                                refresh.reset_after(self.next_refresh_pause(changed));
                            } else {
                                refresh.reset_immediately();
                            }
                        }
                        Ok(Err(error)) => {
                            let delay = if lasting_refusal(&error) {
                                self.refresh_refusals = self.refresh_refusals.saturating_add(1);
                                backoff(self.config.retry_interval, self.refresh_refusals)
                            } else {
                                self.config.retry_interval
                            };
                            self.refuse_refresh(error);
                            refresh.reset_after(delay);
                        }
                        // The handle sees the closed channel and starts a new worker.
                        Err(_) => return,
                    }
                },
                Some(completed) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    match completed {
                        Ok(completed) => {
                            let epoch = self.epoch;
                            self.complete(completed);
                            if self.partitions.is_empty() {
                                let pause = if self.epoch == epoch {
                                    self.config.retry_interval.min(self.refresh_pause)
                                } else {
                                    // A refusal that invalidated the fetch state repeats while
                                    // its cause lasts, so the next refresh waits as a retry does,
                                    // not the short pause after a join.
                                    self.config.retry_interval
                                };
                                refresh.reset_after(pause);
                            }
                        },
                        // A restart cancelled the fetch.
                        Err(error) if error.is_cancelled() => {}
                        Err(_) => return,
                    }
                },
                event = next_event(&mut self.events) => self.on_event(event).await,
            }
        }
    }

    /// The server can commit the batches of a committing fetch in flight, so the
    /// worker ends once those fetches hand their batches over. Nothing new starts,
    /// and every other fetch ends with the worker. Each committing read cancels,
    /// which ends one that waits on the server at once, and its one reply still
    /// tells what the server stored.
    async fn finish_fetches(&mut self) {
        if !self.config.on_read() {
            return;
        }
        for active in self.active.values() {
            if matches!(active.kind, FetchKind::Check | FetchKind::Lookup) {
                active.task.abort();
            } else {
                active.cancel();
            }
        }
        while let Some(completed) = self.tasks.join_next().await {
            if let Ok(completed) = completed {
                self.complete(completed);
            }
        }
        drop(PendingCommit::new(
            Arc::clone(&self.shared.progress),
            self.catch_up.keys().copied().collect(),
        ));
    }

    /// Keeps reading in step with the connection, and makes the next refresh join again after
    /// the session that joined is gone.
    async fn on_event(&mut self, event: Option<DiagnosticEvent>) {
        let Some(event) = event else {
            self.events = None;
            return;
        };
        match event {
            DiagnosticEvent::Shutdown => {
                warn!("Reader client has been shut down");
                self.forget_membership();
                self.shared.can_poll.store(false, ORDERING);
                self.shared.epoch.fetch_add(1, ORDERING);
                self.events = None;
                return;
            }
            DiagnosticEvent::SignedIn => {}
            DiagnosticEvent::Disconnected => {
                warn!("Reader client disconnected from the server");
                self.forget_membership();
            }
            DiagnosticEvent::Connected | DiagnosticEvent::SignedOut => self.forget_membership(),
        }
        // Links publish from several tasks, so an event can arrive after one that reports a
        // later state. The state of the client decides instead.
        let authenticated = self.config.client.read().await.is_authenticated().await;
        self.shared.can_poll.store(authenticated, ORDERING);
        self.shared.epoch.fetch_add(1, ORDERING);
    }

    /// A new epoch discards every batch that the application did not take, so each partition
    /// continues after its last delivered message of the generation, or from the start of the
    /// generation. The server already committed the batches of a committing fetch, so that
    /// fetch finishes, delivers them and moves its positions. Nothing is fetched until the next
    /// refresh confirms the assignment.
    fn rewind(&mut self) {
        if !self.config.on_read() {
            self.tasks = JoinSet::new();
            self.active.clear();
            let partitions: Vec<u32> = self.positions.keys().copied().collect();
            for partition in partitions {
                let generation = self.generations.get(&partition).copied();
                let delivered =
                    self.shared
                        .progress
                        .last_delivered(partition)
                        .filter(|delivered| {
                            delivered.stamp().map(|stamp| stamp.generation) == generation
                        });
                let resumed = delivered.and_then(|delivered| {
                    let same_history = self
                        .positions
                        .get(&partition)
                        .and_then(|position| position.context())
                        .is_some_and(|context| {
                            same_incarnation_and_owner(context, delivered.context())
                        });
                    let next = delivered.offset().checked_add(1).filter(|_| same_history)?;
                    Some(continuation_at(partition, next, delivered.context()))
                });
                match resumed.or_else(|| self.seek_starts.get(&partition).copied()) {
                    Some(position) => {
                        self.set_position(partition, position);
                    }
                    None => {
                        self.positions.remove(&partition);
                    }
                }
            }
        }
        self.groups.clear();
        self.read_alone.clear();
        self.read_alone_until.clear();
        self.lasting_refusals.clear();
        self.probing.clear();
        self.backlogged.clear();
        self.retry_at.clear();
        self.partitions.clear();
        self.pending_errors
            .retain(|partition, _| partition.is_some());
    }

    fn invalidate(&mut self) {
        self.epoch = self.shared.epoch.fetch_add(1, ORDERING) + 1;
        self.rewind();
    }

    /// A seek takes effect here, between two turns. It aborts nothing: a new read of its
    /// partition starts when the read in flight ends, whose reply the new generation ignores.
    fn apply_seeks(&mut self) {
        // A seek publishes its new position before it releases its hold, so a hold that is gone
        // here always comes with its position below.
        self.held = self.shared.progress.held();
        for (partition, start, generation) in self.shared.progress.take_seeks() {
            let start = first_as_offset(start);
            self.set_position(partition, start);
            self.seek_starts.insert(partition, start);
            self.generations.insert(partition, generation);
            self.retry_at.remove(&partition);
            self.read_alone.remove(&partition);
            self.read_alone_until.remove(&partition);
            self.catch_up.remove(&partition);
            self.retained_batches.remove(&partition);
            self.lost_operations.remove(&partition);
            self.read_by_offset_after_lost_write.remove(&partition);
            self.lasting_refusals.remove(&partition);
            self.probing.remove(&partition);
            self.backlogged.remove(&partition);
            self.stopped.remove(&partition);
            self.pending_errors.remove(&Some(partition));
            self.pending_losses
                .retain(|refusal| refusal.error.partition_id != Some(partition));
            self.shared.progress.forget_undecoded(partition);
        }
        // A later seek replaces what a lost write of an older generation left.
        for lost in self.shared.progress.take_lost_writes() {
            let partition = lost.partition;
            if self.generation(partition) != lost.generation {
                continue;
            }
            if let Some(before) = lost.before
                && !self.names_offset(partition)
            {
                self.pin(partition, before);
            }
            // The write can have moved the stored offset that a `Next` read follows, so the
            // partition reads by offset until a batch arrives.
            self.read_by_offset_after_lost_write.insert(partition);
            if let Some(position) = self.positions.get_mut(&partition)
                && position.kind == PollingKind::Next
                && let Some(context) = position.context()
            {
                *position = continuation_at(partition, position.value, context);
            }
            if let Some(position) = self.positions.get(&partition).copied() {
                self.lose(
                    partition,
                    &position,
                    &IggyError::FetchProgressUncertain(lost.operation),
                );
            }
        }
    }

    /// Gives a position that names no offset the offset after `before`, the stored offset from
    /// before a seek write with an unknown outcome, so the next read skips no message. A due
    /// lookup ends with `before`. A `Last` or timestamp position stays for its check. The close
    /// restores `before` while nothing was delivered.
    fn pin(&mut self, partition: u32, before: Option<u64>) {
        let resume = PollingStrategy::offset(before.map_or(0, |stored| stored.saturating_add(1)));
        let position = match before {
            Some(_) if self.needs_lookup(partition) => resume,
            None if self.needs_lookup(partition) => self.config.start,
            _ => self.position(partition),
        };
        let pinned = if position.kind == PollingKind::Next {
            resume
        } else {
            position
        };
        self.set_position(partition, pinned);
    }

    /// Lets the seek of each held partition write once no read of it that can commit is in
    /// flight. A committing read can park on the server up to `max_wait`, so the hold cancels
    /// it. It runs after the lost reads are abandoned, so their blocks do not refuse the writes.
    fn answer_holds(&self) {
        for partition in &self.held {
            match self.active.get(partition) {
                Some(active) if active.may_commit() => active.cancel(),
                _ => self
                    .shared
                    .progress
                    .set_quiet(*partition, !self.names_offset(*partition)),
            }
        }
    }

    fn read_assignment(
        &self,
    ) -> impl Future<Output = Result<Refreshed, IggyError>> + Send + 'static {
        let config = Arc::clone(&self.config);
        let shared = Arc::clone(&self.shared);
        let epoch = self.epoch;
        async move {
            if let Some(membership) = &shared.membership {
                let membership = Arc::clone(membership);
                // A dropped reader aborts this task. A join that the server received must still
                // finish, or its retained operation blocks every later metadata call.
                tokio::spawn(async move { membership.join().await })
                    .await
                    .unwrap_or(Err(IggyError::ClientShutdown))?;
            }
            let (assignment, mut partitions) = if config.is_group() {
                config
                    .client
                    .read()
                    .await
                    .deferred_poll_partitions(&config.stream, &config.topic, &config.consumer.id)
                    .await?
            } else {
                (AssignmentVersion::default(), config.partitions.clone())
            };
            partitions.sort_unstable();
            let groups = if partitions.is_empty() {
                None
            } else {
                match config
                    .client
                    .read()
                    .await
                    .readiness_groups(&config.stream, &config.topic, &partitions)
                    .await
                {
                    Ok(groups) => Some(groups),
                    // HTTP has no fetch, so each partition polls alone.
                    Err(IggyError::FeatureUnavailable) => None,
                    Err(error) => return Err(error),
                }
            };
            Ok(Refreshed {
                epoch,
                assignment,
                partitions,
                groups,
            })
        }
    }

    /// A join hands the partitions of a group member over one at a time, so after a join or a
    /// change the member asks again soon. A standalone reader keeps the interval.
    fn next_refresh_pause(&mut self, changed: bool) -> Duration {
        if !self.config.is_group() {
            return ASSIGNMENT_REFRESH_INTERVAL;
        }
        self.joining = false;
        self.refresh_pause = if changed {
            ASSIGNMENT_SETTLE_PAUSE
        } else {
            self.refresh_pause
                .saturating_mul(2)
                .min(ASSIGNMENT_REFRESH_INTERVAL)
        };
        self.refresh_pause
    }

    /// Returns false for a refresh that started before the current fetch
    /// state, which only a new refresh replaces.
    fn apply(&mut self, refreshed: Refreshed) -> bool {
        if refreshed.epoch != self.epoch || self.epoch != self.shared.epoch.load(ORDERING) {
            return false;
        }
        if self.assignment != Some(refreshed.assignment) {
            // A partition that stays with its member continues from its
            // position, also in a new session, where the server installs its
            // owner again: the requests then name the owner that a read of
            // the new session named, or owner 0 before that read. So does a
            // partition that moved away and back between two refreshes, as
            // the server refuses a read under its old owner and the next read
            // names owner 0.
            let new_session = self
                .assignment
                .is_some_and(|assignment| assignment.session != refreshed.assignment.session);
            let staying: Vec<u32> = if self.config.is_group() {
                refreshed
                    .partitions
                    .iter()
                    .copied()
                    .filter(|partition| self.generations.contains_key(partition))
                    .collect()
            } else {
                refreshed.partitions.clone()
            };
            if self.config.is_group() && new_session {
                self.shared.progress.lose_owners();
            }
            if self.config.is_group() {
                // The counted positions of the partitions that leave go out before their
                // generations end.
                let leaving: Vec<u32> = self
                    .generations
                    .keys()
                    .copied()
                    .filter(|partition| staying.binary_search(partition).is_err())
                    .collect();
                self.shared.progress.retire_counted(&leaving);
                for partition in leaving {
                    self.interrupt_catch_up(partition);
                }
            }
            self.invalidate();
            if self.config.is_group() {
                self.generations = self.shared.progress.assign(&refreshed.partitions, &staying);
            }
            let stays = |partition: &u32| staying.binary_search(partition).is_ok();
            self.positions.retain(|partition, _| stays(partition));
            self.checked_empty.retain(stays);
            self.seek_starts.retain(|partition, _| stays(partition));
            self.stopped.retain(stays);
            self.read_by_offset_after_lost_write.retain(stays);
            self.lost_operations.retain(|partition, _| stays(partition));
            self.pending_errors.retain(|partition, refusal| {
                partition.as_ref().is_none_or(stays)
                    || matches!(refusal.error.error, IggyError::FetchProgressUncertain(_))
            });
            self.assignment = Some(refreshed.assignment);
        }
        self.partitions = refreshed.partitions;
        self.shared.set_partitions(&self.partitions);
        let groups = refreshed.groups.unwrap_or_default();
        if groups != self.groups {
            // A fetch takes no partitions after it starts, so the fetches that
            // commit nothing start over in the new groups. A committing fetch
            // ends on its own, and its partitions wait for it.
            if !self.config.on_read() {
                self.tasks = JoinSet::new();
                self.active.clear();
            }
            self.groups = groups;
        }
        self.served
            .retain(|partition, _| self.partitions.binary_search(partition).is_ok());
        self.backlogged
            .retain(|partition| self.partitions.binary_search(partition).is_ok());
        self.shared.progress.retain_undecoded(&self.partitions);
        true
    }

    fn refuse_refresh(&mut self, error: IggyError) {
        match error {
            // The next refresh joins again.
            IggyError::ConsumerGroupMemberNotFound(..) if self.shared.membership.is_some() => {
                self.forget_membership();
            }
            IggyError::Disconnected | IggyError::Unauthenticated | IggyError::StaleClient => {
                self.forget_membership();
                self.report(ReadError::new(None, error));
            }
            // The next refresh runs after the retry interval.
            error if transient_refusal(&error) => {
                warn!("Reader assignment refresh will be retried after a transient error: {error}");
            }
            error => self.report(ReadError::new(None, error)),
        }
    }

    fn reserve(&self) -> Option<Arc<FetchCapacity>> {
        self.reserve_from(&self.capacity)
    }

    fn reserve_recovery(&self, partition: u32) -> Option<Arc<FetchCapacity>> {
        if self.retained_batches.contains_key(&partition) {
            self.reserve_from(&self.recovery_capacity)
        } else {
            self.reserve()
        }
    }

    fn reserve_from(&self, capacity: &Arc<Semaphore>) -> Option<Arc<FetchCapacity>> {
        Arc::clone(capacity).try_acquire_owned().ok().map(|permit| {
            Arc::new(FetchCapacity {
                permit: Some(permit),
                wake: Arc::clone(&self.shared.progress.wake),
            })
        })
    }

    /// The error waits for a slot. It goes out at the next turn, after the batches of the same
    /// reply, so a `seek` after it does not drop them. A lost range waits apart from the latest
    /// error of its partition.
    fn report(&mut self, error: ReadError) {
        let generation = error
            .partition_id
            .map(|partition| self.generation(partition));
        let refusal = Refusal { error, generation };
        if refusal.error.lost.is_some() {
            self.pending_losses.push_back(refusal);
        } else {
            self.pending_errors
                .insert(refusal.error.partition_id, refusal);
        }
    }

    /// An error also needs a slot. The lost ranges go first, so the error that stopped a
    /// partition follows the range that its catch-up did not read again.
    fn flush_errors(&mut self) {
        while !(self.pending_losses.is_empty() && self.pending_errors.is_empty())
            && let Some(capacity) = self.reserve()
            && let Some(refusal) = self
                .pending_losses
                .pop_front()
                .or_else(|| self.pending_errors.pop_first().map(|(_, refusal)| refusal))
        {
            self.deliver(Reply {
                epoch: self.epoch,
                assignment: self.assignment,
                result: Err(refusal),
                capacity,
            });
        }
    }

    /// The application takes one reply per demand and asks again for the next. Each reply
    /// holds a slot, and the channel has one place per slot, so the send never fails.
    fn deliver(&self, reply: Reply) {
        self.shared.demand.store(false, ORDERING);
        let _ = self.sender.send(reply);
    }

    fn schedule(&mut self) {
        if self.partitions.is_empty() {
            return;
        }
        self.schedule_lookups();
        if self.groups.is_empty() {
            if self.config.on_read() {
                self.schedule_on_demand();
            } else {
                self.schedule_alone();
            }
            return;
        }
        // Every fetch of this mode commits its batches, so the reader fetches only when the
        // application waits for one, and then fills every free slot.
        if !self.config.on_read() || self.shared.demand.load(ORDERING) {
            self.schedule_groups();
        }
        self.schedule_alone();
    }

    /// A lookup reads no messages, so it waits for no demand and takes no slot, but it is a
    /// request in flight. The partition stays busy until it ends, so no read takes the start
    /// before it.
    fn schedule_lookups(&mut self) {
        for index in 0..self.partitions.len() {
            if self.request_room() == 0 {
                return;
            }
            let partition = self.partitions[index];
            if self.needs_lookup(partition) && self.is_idle(partition) {
                self.spawn_lookup(partition);
            }
        }
    }

    /// Without readiness groups, each committing poll stores the offset of its batch. The
    /// reader polls on demand, so it holds at most one committed batch per partition that the
    /// application did not ask for. The walk starts after the last polled partition, so a poll
    /// that ends empty does not take the turn of the partitions that wait for a request.
    fn schedule_on_demand(&mut self) {
        if !self.shared.demand.load(ORDERING) {
            return;
        }
        let start = self.cursor_start();
        for index in 0..self.partitions.len() {
            if self.request_room() == 0 {
                return;
            }
            let partition = self.partitions[(start + index) % self.partitions.len()];
            if !self.is_idle(partition) {
                continue;
            }
            let Some(capacity) = self.reserve_recovery(partition) else {
                return;
            };
            let kind = if self.needs_start(partition) {
                FetchKind::Check
            } else {
                FetchKind::Alone
            };
            self.spawn_poll(partition, kind, capacity);
        }
    }

    /// The index of the partition after the last polled one.
    fn cursor_start(&self) -> usize {
        self.cursor.map_or(0, |cursor| {
            self.partitions.partition_point(|id| *id <= cursor)
        })
    }

    /// A fetch takes no partitions after it starts, so the main fetch of a group
    /// runs until it ends. The quiet partitions that become idle meanwhile share a
    /// second fetch, and each new one restarts only that fetch. This keeps a busy
    /// partition among quiet ones from waiting up to `max_wait` for the next main
    /// fetch. The next main fetch takes over the partitions of the second one, so
    /// the second one stays small. Every group with idle partitions gets a slot,
    /// those without a main fetch first, before any group gets a second one. The
    /// slots left then spread the backlogged partitions of each group over more
    /// fetches. Their reads return at once, so each slot keeps a full read in
    /// flight, as a poll of each partition would, and no more reads park.
    ///
    /// A committing fetch never restarts, so with `OnRead` the quiet partitions
    /// that turn idle wait for the one main fetch of their group to end, and only
    /// the backlogged ones read beside it, in fetches of their own.
    fn schedule_groups(&mut self) {
        let count = self.groups.len();
        let start = self.group_cursor % count;
        let mut plans = Vec::new();
        for kind in [FetchKind::Main, FetchKind::Second] {
            for index in 0..count {
                let group = (start + index) % count;
                let main = self.main_in_flight(group);
                if main != (kind == FetchKind::Second) {
                    continue;
                }
                let targets = self.targets(group);
                if targets.is_empty() {
                    continue;
                }
                let (mut backlogged, mut quiet): (Vec<u32>, Vec<u32>) = targets
                    .into_iter()
                    .partition(|partition| self.backlogged.contains(partition));
                backlogged.sort_by_key(|partition| {
                    self.served.get(partition).copied().unwrap_or_default()
                });
                if main && self.config.on_read() {
                    quiet.clear();
                    if backlogged.is_empty() {
                        continue;
                    }
                }
                plans.push(GroupPlan {
                    group,
                    main,
                    quiet,
                    backlogged,
                    extra: 0,
                });
            }
        }
        let free = self.capacity.available_permits().min(self.request_room());
        plans.truncate(free);
        if plans.iter().any(|plan| plan.room() > 0) {
            let mut extra = free
                .saturating_sub(plans.len())
                .saturating_sub(self.alone_reserve());
            while extra > 0 {
                let before = extra;
                for plan in plans.iter_mut().filter(|plan| plan.extra < plan.room()) {
                    if extra == 0 {
                        break;
                    }
                    plan.extra += 1;
                    extra -= 1;
                }
                if extra == before {
                    break;
                }
            }
        }
        for plan in plans {
            if !self.spawn_group(plan, count) {
                return;
            }
        }
    }

    /// Starts the fetches of one group: the quiet partitions in one fetch, which takes over the
    /// second fetch in flight, and the backlogged ones dealt in turn over the extra slots.
    /// Without an extra slot they join the quiet ones. Returns false when no slot is left.
    fn spawn_group(&mut self, plan: GroupPlan, count: usize) -> bool {
        let GroupPlan {
            group,
            main,
            quiet,
            backlogged,
            extra,
        } = plan;
        let on_read = self.config.on_read();
        let chunks = extra + usize::from(quiet.is_empty());
        let mut waiting = quiet;
        let mut spread = vec![Vec::new(); chunks];
        for (index, partition) in backlogged.into_iter().enumerate() {
            match index
                .checked_rem(chunks)
                .and_then(|chunk| spread.get_mut(chunk))
            {
                Some(targets) => targets.push(partition),
                None => waiting.push(partition),
            }
        }
        if !waiting.is_empty() {
            let Some(capacity) = self.reserve() else {
                return false;
            };
            if let Some((second, task)) = self.group_fetch(group, FetchKind::Second) {
                task.abort();
                let restarted: Vec<u32> = self
                    .active
                    .iter()
                    .filter(|(_, active)| active.fetch == second)
                    .map(|(partition, _)| *partition)
                    .collect();
                for partition in &restarted {
                    self.active.remove(partition);
                }
                waiting.extend(restarted);
            }
            let kind = if main {
                FetchKind::Second
            } else {
                FetchKind::Main
            };
            self.group_cursor = (group + 1) % count;
            self.spawn_fetch(waiting, kind, capacity);
        }
        let kind = if on_read {
            FetchKind::Backlog
        } else {
            FetchKind::Main
        };
        for targets in spread {
            let Some(capacity) = self.reserve() else {
                return false;
            };
            self.group_cursor = (group + 1) % count;
            self.spawn_fetch(targets, kind, capacity);
        }
        true
    }

    /// Whether the fetch of `group` that may park is in flight. With `OnRead` a check that
    /// resolves a `Next` start counts too, so the partition joins the main fetch after it. A
    /// check after an empty one does not count, so a partition that stays empty does not stall
    /// the others.
    fn main_in_flight(&self, group: usize) -> bool {
        self.group_fetch(group, FetchKind::Main).is_some()
            || (self.config.on_read()
                && self.groups[group].iter().any(|partition| {
                    self.active
                        .get(partition)
                        .is_some_and(|active| active.kind == FetchKind::Check)
                        && self.recorded(*partition).kind == PollingKind::Next
                        && self.needs_start(*partition)
                        && !self.checked_empty.contains(partition)
                }))
    }

    /// The slots that the polls alone after the group fetches can take: one for each idle
    /// partition that no group fetch reads, within the limit of [`Self::schedule_alone`].
    fn alone_reserve(&self) -> usize {
        let running = self
            .active
            .values()
            .filter(|active| matches!(active.kind, FetchKind::Alone | FetchKind::Check))
            .count();
        let waiting = self
            .partitions
            .iter()
            .filter(|partition| self.is_idle(**partition) && !self.fetched_by_group(**partition))
            .count();
        waiting.min(self.alone_limit().saturating_sub(running))
    }

    /// The polls alone that run beside the group fetches. Each group keeps a request, also when
    /// the budget holds more slots than the driver admits requests of one consumer.
    fn alone_limit(&self) -> usize {
        self.config
            .slots
            .min(MAX_DEFERRED_REQUESTS_PER_CONSUMER)
            .saturating_sub(self.groups.len())
            .max(1)
    }

    /// The requests that start at once. A request above the driver's limit for one consumer
    /// waits for a permit behind the parked ones, and its wait spends its deadline.
    fn request_room(&self) -> usize {
        MAX_DEFERRED_REQUESTS_PER_CONSUMER.saturating_sub(self.tasks.len())
    }

    /// The fetch of `kind` in flight for `group`.
    fn group_fetch(&self, group: usize, kind: FetchKind) -> Option<(u64, AbortHandle)> {
        self.groups[group].iter().find_map(|partition| {
            self.active
                .get(partition)
                .filter(|active| active.kind == kind)
                .map(|active| (active.fetch, active.task.clone()))
        })
    }

    /// Polls partitions alone, from the one after the last polled one. With
    /// readiness groups, it polls only the partitions that the group fetches
    /// cannot read, and keeps one slot and one request per group free of them, so
    /// polls that wait for a first message never hold every slot or request. With
    /// `OnRead`, a poll that commits or delivers waits for the application to ask,
    /// as the fetches do.
    fn schedule_alone(&mut self) {
        let by_group = !self.groups.is_empty();
        // Every partition is in a group fetch, so the walk below would find nothing.
        if by_group
            && self
                .partitions
                .iter()
                .all(|partition| self.fetched_by_group(*partition))
        {
            return;
        }
        let limit = if by_group {
            self.alone_limit()
        } else {
            MAX_DEFERRED_REQUESTS_PER_CONSUMER
        };
        let mut running = self
            .active
            .values()
            .filter(|active| matches!(active.kind, FetchKind::Alone | FetchKind::Check))
            .count();
        let start = self.cursor_start();
        for index in 0..self.partitions.len() {
            if running >= limit || self.request_room() == 0 {
                break;
            }
            let partition = self.partitions[(start + index) % self.partitions.len()];
            if !self.is_idle(partition) {
                continue;
            }
            let on_read = self.config.on_read();
            let demand = self.shared.demand.load(ORDERING);
            if self.needs_start(partition)
                && self.recorded(partition).kind == PollingKind::Next
                && !demand
            {
                continue;
            }
            let kind = if !by_group {
                FetchKind::Alone
            } else if self.fetched_by_group(partition) {
                continue;
            } else if on_read
                && (self.read_alone.contains(&partition) || self.catching_up(partition).is_some())
            {
                if !demand {
                    continue;
                }
                FetchKind::Alone
            } else if on_read || self.probing.contains(&partition) {
                FetchKind::Check
            } else {
                FetchKind::Alone
            };
            let capacity = match kind {
                FetchKind::Alone if on_read => self.reserve_recovery(partition),
                FetchKind::Check if on_read => self
                    .reserve()
                    .or_else(|| self.reserve_from(&self.recovery_capacity)),
                _ => self.reserve(),
            };
            let Some(capacity) = capacity else {
                break;
            };
            self.spawn_poll(partition, kind, capacity);
            running += 1;
        }
    }

    /// The partitions of a group that its next fetch reads.
    fn targets(&self, group: usize) -> Vec<u32> {
        self.groups[group]
            .iter()
            .copied()
            .filter(|partition| self.is_idle(*partition) && self.fetched_by_group(*partition))
            .collect()
    }

    /// A fetch of a group reads `Offset` and `Next` positions only.
    fn fetched_by_group(&self, partition: u32) -> bool {
        !self.probing.contains(&partition)
            && !self.needs_start(partition)
            && !self.read_alone.contains(&partition)
            && self.catching_up(partition).is_none()
            && fetched_by_group_kind(self.recorded(partition).kind)
    }

    fn needs_start(&self, partition: u32) -> bool {
        if !self.config.on_read() {
            return false;
        }
        let position = self.recorded(partition);
        matches!(
            position.kind,
            PollingKind::Next | PollingKind::Last | PollingKind::Timestamp
        ) && position.context().is_none()
    }

    /// With `OnRead`, a start other than `Next` applies only to a partition without a stored
    /// offset. So a partition without a position looks its offset up before it reads.
    fn needs_lookup(&self, partition: u32) -> bool {
        self.config.on_read()
            && self.config.start.kind != PollingKind::Next
            && !self.positions.contains_key(&partition)
    }

    /// Whether the next read of `partition` starts at a known offset. A position that follows
    /// the stored offset, or that a check or a lookup resolves, names none.
    fn names_offset(&self, partition: u32) -> bool {
        let position = self.recorded(partition);
        !self.needs_lookup(partition)
            && (position.kind == PollingKind::Offset
                || (position.kind == PollingKind::Next && position.context().is_some()))
    }

    fn is_idle(&self, partition: u32) -> bool {
        !self.active.contains_key(&partition)
            && !self.held.contains(&partition)
            && !self.retry_at.contains_key(&partition)
            && !self.stopped.contains(&partition)
            && self.shared.progress.blocked(partition).is_none()
    }

    /// A read names no stale owner: the server serves an owner-0 read for the owner that it
    /// installed for the member.
    fn position(&self, partition: u32) -> PollingStrategy {
        let position = self.recorded(partition);
        match position.context() {
            Some(context) if self.shared.progress.is_stale(partition, context) => {
                PollingStrategy::continuation(
                    partition,
                    position.kind,
                    position.value,
                    PartitionContext {
                        owner_generation: 0,
                        ..context
                    },
                )
            }
            _ => position,
        }
    }

    /// The position as recorded. Only [`Self::position`] goes out, but its kind and whether it
    /// names a history do not depend on the owner, so the checks of each turn read no owner.
    fn recorded(&self, partition: u32) -> PollingStrategy {
        self.positions
            .get(&partition)
            .copied()
            .unwrap_or(self.config.start)
    }

    /// Records the owner that `position` names, so that a session change or a not-owned refusal
    /// marks it stale and no later read names it.
    fn set_position(&mut self, partition: u32, position: PollingStrategy) {
        if let Some(context) = position.context() {
            self.shared.progress.see_owner(partition, context);
        }
        self.checked_empty.remove(&partition);
        self.positions.insert(partition, position);
    }

    /// A partition without a generation reads nothing that counts.
    fn generation(&self, partition: u32) -> u64 {
        self.generations
            .get(&partition)
            .copied()
            .unwrap_or_default()
    }

    fn keeps(&self, partition: u32, generation: u64) -> bool {
        self.shared
            .progress
            .keeps(partition, generation, self.config.on_read())
    }

    /// Only a lost read of the current generation sets a rewind point. A seek replaced the
    /// position of an earlier one, or its partition left, and another member can own the
    /// partition or can have read it while it was away.
    fn is_current_generation(&self, partition: u32, generation: u64) -> bool {
        self.shared.progress.generation(partition) == Some(generation)
    }

    fn request_timeout(&self) -> Duration {
        self.config.options.request_timeout().get_duration()
    }

    fn spawn_fetch(&mut self, partitions: Vec<u32>, kind: FetchKind, capacity: Arc<FetchCapacity>) {
        let targets = self.fetch_targets(partitions);
        let wire_targets: Vec<(u32, PollingStrategy)> = targets
            .iter()
            .map(|(partition, position, _)| (*partition, *position))
            .collect();
        let partitions: Vec<u32> = targets.iter().map(|(partition, ..)| *partition).collect();
        let config = Arc::clone(&self.config);
        let on_read = config.on_read();
        let count = config.options.count;
        let options = DeferredPollOptions {
            max_bytes: fetch_max_bytes(config.options.max_bytes, targets.len()),
            ..DeferredPollOptions::from(config.options)
        };
        let commit = on_read
            .then(|| PendingCommit::new(Arc::clone(&self.shared.progress), partitions.clone()));
        let epoch = self.epoch;
        self.fetches += 1;
        let fetch = self.fetches;
        let (cancel, cancelled) = watch::channel(false);
        let task = self.tasks.spawn(DEFERRED_CONSUMER_CAPACITY.scope(
            Arc::clone(&self.request_capacity),
            CANCEL_COMMITTING.scope(cancelled, async move {
                let started = Instant::now();
                let deadline = started + options.request_timeout.get_duration();
                // Only the lock wait has a limit here: the driver ends the fetch by the same
                // deadline, and a committing fetch must never be dropped once sent.
                let result = async {
                    let client = timeout_at(deadline, config.client.read())
                        .await
                        .map_err(|_| IggyError::TransientNotAccepted)?;
                    let sections = client
                        .fetch_messages(
                            &config.stream,
                            &config.topic,
                            &wire_targets,
                            &config.consumer,
                            count,
                            on_read,
                            options.remaining(started.elapsed())?,
                        )
                        .await?;
                    let messages: u64 = sections
                        .iter()
                        .map(|section| u64::from(section.messages_count))
                        .sum();
                    if messages > u64::from(count) {
                        return Err(IggyError::InvalidMessagesCount);
                    }
                    Ok(sections)
                }
                .await;
                Completed::Fetch(CompletedFetch {
                    epoch,
                    fetch,
                    targets,
                    result,
                    capacity,
                    commit,
                })
            }),
        ));
        let cancel = on_read.then_some(cancel);
        for partition in partitions {
            self.active.insert(
                partition,
                Active {
                    task: task.clone(),
                    kind,
                    fetch,
                    cancel: cancel.clone(),
                },
            );
        }
    }

    /// A fetch serves its targets in order, so the partitions that delivered
    /// messages last go to its end, behind the ones that never did.
    fn fetch_targets(&self, mut partitions: Vec<u32>) -> Vec<(u32, PollingStrategy, u64)> {
        partitions.sort_by_key(|partition| self.served.get(partition).copied().unwrap_or_default());
        partitions
            .into_iter()
            .map(|partition| {
                (
                    partition,
                    self.position(partition),
                    self.generation(partition),
                )
            })
            .collect()
    }

    fn spawn_poll(&mut self, partition: u32, kind: FetchKind, capacity: Arc<FetchCapacity>) {
        let config = Arc::clone(&self.config);
        let strategy = self.position(partition);
        let generation = self.generation(partition);
        let catching_up = self.catching_up(partition);
        let options = if self.probing.contains(&partition) {
            // Only a refusal answers a probe, so it does not wait.
            probe_options(config.options)
        } else if self.needs_start(partition) && strategy.kind == PollingKind::Last {
            // The check resolves to its first message, so the reads from there deliver the last
            // `count` messages.
            PollOptions {
                min_count: SINGLE_RECORD,
                ..config.options
            }
        } else if self.read_alone.contains(&partition) || self.needs_start(partition) {
            PollOptions {
                count: SINGLE_RECORD,
                min_count: SINGLE_RECORD,
                ..config.options
            }
        } else if let Some(until) = catching_up {
            // The server committed these messages already, so the read takes them and no more.
            let range = until.saturating_sub(strategy.value).saturating_add(1);
            PollOptions {
                count: u32::try_from(range)
                    .unwrap_or(u32::MAX)
                    .min(config.options.count),
                min_count: SINGLE_RECORD,
                max_wait: IggyDuration::from(Duration::ZERO),
                ..config.options
            }
        } else {
            config.options
        };
        // A check delivers nothing, and a catch-up reads what is committed, so neither commits.
        let on_read = config.on_read() && kind == FetchKind::Alone && catching_up.is_none();
        let commit =
            on_read.then(|| PendingCommit::new(Arc::clone(&self.shared.progress), vec![partition]));
        let policy = if on_read {
            CommitPolicy::OnRead
        } else {
            CommitPolicy::Manual
        };
        let epoch = self.epoch;
        self.fetches += 1;
        let fetch = self.fetches;
        let (cancel, cancelled) = watch::channel(false);
        let task = self.tasks.spawn(DEFERRED_CONSUMER_CAPACITY.scope(
            Arc::clone(&self.request_capacity),
            CANCEL_COMMITTING.scope(cancelled, async move {
                let started = Instant::now();
                let deadline = started + options.request_timeout().get_duration();
                // As in `spawn_fetch`, only the lock wait has a limit here.
                let result = async {
                    let client =
                        timeout_at(deadline, config.client.read())
                            .await
                            .map_err(|_| {
                                DecodeError::without_record(IggyError::TransientNotAccepted)
                            })?;
                    let remaining = DeferredPollOptions::from(options)
                        .remaining(started.elapsed())
                        .map_err(DecodeError::without_record)?;
                    let polled = client
                        .poll_messages_raw(
                            &config.stream,
                            &config.topic,
                            partition,
                            &config.consumer,
                            &strategy,
                            PollOptions {
                                max_wait: remaining.max_wait,
                                commit: policy,
                                ..options
                            },
                        )
                        .await?;
                    if polled.count > options.count
                        || polled.messages.len() > options.count as usize
                    {
                        return Err(DecodeError::without_record(IggyError::InvalidMessagesCount));
                    }
                    Ok(polled)
                }
                .await;
                Completed::Poll(CompletedPoll {
                    epoch,
                    kind,
                    partition,
                    strategy,
                    generation,
                    fetch,
                    result,
                    capacity,
                    commit,
                })
            }),
        ));
        self.active.insert(
            partition,
            Active {
                task,
                kind,
                fetch,
                cancel: on_read.then_some(cancel),
            },
        );
        self.cursor = Some(partition);
    }

    fn spawn_lookup(&mut self, partition: u32) {
        let progress = Arc::clone(&self.shared.progress);
        let epoch = self.epoch;
        let generation = self.generation(partition);
        self.fetches += 1;
        let fetch = self.fetches;
        let task = self.tasks.spawn(async move {
            let stored = progress.stored_offset(partition).await;
            Completed::Lookup(CompletedLookup {
                epoch,
                partition,
                generation,
                stored: stored.map(|stored| stored.is_some()),
            })
        });
        self.active.insert(
            partition,
            Active {
                task,
                kind: FetchKind::Lookup,
                fetch,
                cancel: None,
            },
        );
    }

    fn complete(&mut self, completed: Completed) {
        match completed {
            Completed::Fetch(completed) => self.complete_fetch(completed),
            Completed::Lookup(completed) => self.complete_lookup(completed),
            Completed::Poll(completed) if completed.kind == FetchKind::Check => {
                self.complete_check(completed);
            }
            Completed::Poll(completed) => {
                let partition = completed.partition;
                self.complete_poll(completed);
                self.read_alone_to_section_end(partition);
            }
        }
    }

    /// Keeps a partition reading alone while its position lies inside a section that did not
    /// decode.
    fn read_alone_to_section_end(&mut self, partition: u32) {
        let Some(&until) = self.read_alone_until.get(&partition) else {
            return;
        };
        let position = self.position(partition);
        if position.kind == PollingKind::Offset && position.value < until {
            self.read_alone.insert(partition);
        } else {
            self.read_alone_until.remove(&partition);
        }
    }

    /// The section table moves the positions, so the next fetch of a group that
    /// commits nothing starts before the worker decodes the records. With an
    /// encryptor, a batch that does not decrypt keeps its position, so the
    /// worker decrypts first.
    fn complete_fetch(&mut self, completed: CompletedFetch) {
        let CompletedFetch {
            epoch,
            fetch,
            mut targets,
            result,
            capacity,
            commit,
        } = completed;
        // Sorted, so each section of a reply finds its target and its hold by binary search.
        targets.sort_unstable_by_key(|(partition, ..)| *partition);
        let held: Vec<u32> = targets
            .iter()
            .map(|(partition, ..)| *partition)
            .filter(|partition| {
                self.active
                    .get(partition)
                    .is_some_and(|active| active.fetch == fetch)
            })
            .collect();
        let cancelled = held
            .first()
            .and_then(|partition| self.active.get(partition))
            .is_some_and(Active::cancelled);
        let is_held = |partition: &u32| held.binary_search(partition).is_ok();
        for partition in &held {
            self.active.remove(partition);
        }
        let committing = commit.is_some();
        let sections = match result {
            Ok(sections) => sections,
            Err(error) => {
                if let Some(commit) = commit {
                    if may_hide_commit(&error) {
                        for (partition, sent, generation) in &targets {
                            if self.is_current_generation(*partition, *generation) {
                                self.lose(*partition, sent, &error);
                            }
                        }
                    } else {
                        commit.settle(Vec::new());
                    }
                }
                // A seek aborts no read, so a target of this fetch can have a newer generation.
                let current: Vec<u32> = targets
                    .iter()
                    .filter(|(partition, _, generation)| {
                        is_held(partition) && self.keeps(*partition, *generation)
                    })
                    .map(|(partition, ..)| *partition)
                    .collect();
                if self.is_current(epoch) && !current.is_empty() {
                    // A cancel that won stored nothing, so the targets read again at once.
                    if !(cancelled && error == IggyError::TransientNotAccepted) {
                        self.refuse_fetch(&current, held.len(), error);
                    }
                } else if committing {
                    let partitions: Vec<u32> =
                        targets.iter().map(|(partition, ..)| *partition).collect();
                    self.abandon_stale(&partitions, &error);
                }
                return;
            }
        };
        let mut served = Vec::with_capacity(sections.len());
        let mut answered = Vec::with_capacity(sections.len());
        for section in sections {
            let partition = section.partition_id;
            let Ok(target) = targets.binary_search_by_key(&partition, |(target, ..)| *target)
            else {
                continue;
            };
            if section.status.is_err() || section.messages_count > 0 {
                answered.push(partition);
            }
            let (_, sent, generation) = targets[target];
            match &section.status {
                Err(error) => {
                    if committing
                        && may_hide_commit(error)
                        && self.is_current_generation(partition, generation)
                    {
                        self.lose(partition, &sent, error);
                    }
                    if self.is_current(epoch)
                        && is_held(&partition)
                        && self.keeps(partition, generation)
                    {
                        self.refuse_partition(partition, error.clone());
                    } else if committing {
                        self.abandon_stale(&[partition], error);
                    }
                }
                Ok(()) => served.push((sent, generation, section)),
            }
        }
        let current = self.is_current(epoch);
        if current {
            answered.sort_unstable();
            let idle: Vec<u32> = held
                .iter()
                .copied()
                .filter(|partition| answered.binary_search(partition).is_err())
                .collect();
            self.pause_idle(&idle);
        }
        // The server committed the batches of a committing fetch, so they reach the
        // application even after the fetch state was cleared, unless a seek replaced the
        // generation of their partition. The close then moves the offset back over them.
        let replaced: Vec<u32> = served
            .iter()
            .filter(|(_, generation, section)| {
                committing
                    && section.messages_count > 0
                    && !self.keeps(section.partition_id, *generation)
            })
            .map(|(_, _, section)| section.partition_id)
            .collect();
        served.retain(|(sent, generation, section)| {
            let partition = section.partition_id;
            self.keeps(partition, *generation)
                && (committing
                    || (current && is_held(&partition) && *sent == self.position(partition)))
        });
        self.replies += 1;
        let mut batches = Vec::with_capacity(served.len());
        let mut lost = replaced;
        let mut undecoded = Vec::with_capacity(served.len());
        let mut kept = Vec::with_capacity(served.len());
        for (sent, generation, section) in served {
            let partition = section.partition_id;
            let current = committing && sent == self.position(partition);
            if current
                && self.skipped_by_lost_read(
                    partition,
                    &sent,
                    section_start(&section),
                    section.context,
                )
            {
                let until = section.next_offset.saturating_sub(1);
                self.start_catch_up(partition, sent.value, until, section.context);
                if section.messages_count > 0 {
                    match section.decode_records() {
                        Ok(mut batch) => {
                            batch.set_stamp(self.shared.progress.stamp(generation));
                            self.retained_batches.insert(
                                partition,
                                RetainedBatch {
                                    batch,
                                    capacity: Arc::clone(&capacity),
                                },
                            );
                        }
                        Err(error) => self.refuse_section(&section, false, true, &mut lost, error),
                    }
                }
                lost.push(partition);
                continue;
            }
            // A read from an offset reads on from there, whatever the stored offset, so only a
            // `Next` read shows that a lost read or write stored nothing past it.
            if current && section.messages_count > 0 && sent.kind == PollingKind::Next {
                self.lost_operations.remove(&partition);
            }
            kept.push((sent, generation, section));
        }
        for (sent, generation, section) in kept {
            let Some(encryptor) = self.config.encryptor.clone() else {
                let moved = self.advance(sent, &section);
                undecoded.push((moved, generation, section));
                continue;
            };
            let partition = section.partition_id;
            let mut polled = match section.decode_records() {
                Ok(polled) => polled,
                Err(error) => {
                    let rewind = sent == self.position(partition);
                    self.refuse_section(&section, rewind, committing, &mut lost, error);
                    continue;
                }
            };
            match decrypt_messages(&encryptor, &mut polled) {
                Ok(()) => {
                    self.advance(sent, &section);
                }
                Err((index, failed, error)) => {
                    let rewind = sent == self.position(partition);
                    let record = polled.undecoded_record(index).map(Box::new);
                    self.refuse_undecoded(
                        rewind,
                        partition,
                        failed,
                        section.context,
                        error,
                        record,
                    );
                }
            }
            if !polled.messages.is_empty() {
                polled.set_stamp(self.shared.progress.stamp(generation));
                batches.push(polled);
            }
        }
        if !committing && self.shared.can_poll.load(ORDERING) {
            self.schedule();
        }
        for (moved, generation, section) in undecoded {
            if section.messages_count == 0 {
                continue;
            }
            match section.decode_records() {
                Ok(mut polled) => {
                    polled.set_stamp(self.shared.progress.stamp(generation));
                    batches.push(polled);
                }
                // A committing fetch already moved the server offset past the
                // records, so the worker reads them again from their start. A
                // fetch sent from the moved position then reads stale.
                Err(error) => self.refuse_section(&section, moved, committing, &mut lost, error),
            }
        }
        if let Some(commit) = commit {
            commit.settle(lost);
        }
        for batch in &batches {
            self.shared.progress.forget_undecoded_covered(batch);
        }
        if !batches.is_empty() {
            self.deliver(Reply {
                epoch: self.epoch,
                assignment: self.assignment,
                result: Ok(batches),
                capacity,
            });
        }
    }

    /// A section that does not decode has no message boundary, so it fails at its start. Unless
    /// it holds one message, its partition reads from there one message at a time: each good
    /// message reaches the application, and the read of the bad one names it.
    fn refuse_section(
        &mut self,
        section: &FetchedSection,
        rewind: bool,
        committing: bool,
        lost: &mut Vec<u32>,
        error: DecodeError,
    ) {
        let partition = section.partition_id;
        let start = section_start(section);
        if committing {
            lost.push(partition);
            self.shared.progress.remember_undecoded(Checkpoint::new(
                partition,
                start,
                section.context,
            ));
        }
        if rewind && section.messages_count != SINGLE_RECORD {
            warn!(
                "Failed to decode {count} messages from offset: {start}, partition ID: {partition}. They are read again one at a time. {}",
                error.error,
                count = section.messages_count
            );
            self.set_position(
                partition,
                continuation_at(partition, start, section.context),
            );
            self.read_alone.insert(partition);
            self.read_alone_until.insert(partition, section.next_offset);
            return;
        }
        self.refuse_undecoded(
            rewind,
            partition,
            start,
            section.context,
            error.error,
            error.record,
        );
    }

    /// The message at `start` does not decode. Its partition reads it alone again until a seek
    /// to the skip of the error.
    fn refuse_message(&mut self, partition: u32, start: &PollingStrategy, error: DecodeError) {
        self.read_alone.insert(partition);
        let context = start.context().unwrap_or_default();
        self.refuse_undecoded(
            false,
            partition,
            start.value,
            context,
            error.error,
            error.record,
        );
    }

    /// The reader reads the message at `failed` again until a seek to the continuation after
    /// it. With `rewind`, the position moves back to it.
    fn refuse_undecoded(
        &mut self,
        rewind: bool,
        partition: u32,
        failed: u64,
        context: PartitionContext,
        error: IggyError,
        record: Option<Box<UndecodedRecord>>,
    ) {
        if rewind {
            self.set_position(partition, continuation_at(partition, failed, context));
        }
        self.retry(&[partition]);
        self.report(ReadError {
            partition_id: Some(partition),
            error,
            skip: failed
                .checked_add(1)
                .map(|next| continuation_at(partition, next, context)),
            offset: record.as_ref().and_then(|record| record.offset),
            record: record.map(|record| record.bytes),
            lost: None,
        });
    }

    /// Moves the position of the partition of `section` after it, unless a new
    /// assignment or a seek replaced the position that the fetch read from. A
    /// `Next` target continues from an offset too, also without a read.
    fn advance(&mut self, sent: PollingStrategy, section: &FetchedSection) -> bool {
        let partition = section.partition_id;
        self.lasting_refusals.remove(&partition);
        self.shared
            .progress
            .forget_undecoded_history(partition, section.context);
        if sent != self.position(partition) {
            return false;
        }
        let position = if section.messages_count == 0
            && sent.kind == PollingKind::Offset
            && self.read_by_offset_after_lost_write.contains(&partition)
        {
            continuation_at(partition, section.next_offset, section.context)
        } else {
            self.continue_at(partition, section.next_offset, section.context)
        };
        self.set_position(partition, position);
        if ends_before_head(section) {
            self.backlogged.insert(partition);
        } else {
            self.backlogged.remove(&partition);
        }
        if section.messages_count > 0 {
            self.served.insert(partition, self.replies);
            self.read_by_offset_after_lost_write.remove(&partition);
        }
        true
    }

    /// A partition with a stored offset reads from `Next`, through the check of a `Next` start.
    /// Only a partition without one reads from the start of the reader. A failed lookup is
    /// refused as a failed read is, so the partition looks the offset up again after the retry
    /// pause.
    fn complete_lookup(&mut self, completed: CompletedLookup) {
        let CompletedLookup {
            epoch,
            partition,
            generation,
            stored,
        } = completed;
        self.active.remove(&partition);
        // A seek owns the position of a held partition, and the pin of its lost write can set
        // one. Over HTTP no lane orders this lookup before the seek write, so its answer can
        // already show the write. A new lookup starts if no position follows.
        if !self.is_current(epoch)
            || self.generation(partition) != generation
            || self.held.contains(&partition)
            || self.positions.contains_key(&partition)
        {
            return;
        }
        match stored {
            Ok(stored) => {
                let start = if stored {
                    PollingStrategy::next()
                } else {
                    self.config.start
                };
                self.set_position(partition, start);
            }
            Err(IggyError::LaneBlocked(operation)) => self.refuse(
                &[partition],
                IggyError::PartitionLaneBlocked(partition, operation),
            ),
            Err(error) => self.refuse(&[partition], error),
        }
    }

    /// A check delivers nothing. Its batch resolves the start of a fetch that
    /// commits, and its refusal names the partition of a refused fetch.
    fn complete_check(&mut self, completed: CompletedPoll) {
        let partition = completed.partition;
        self.end_read(partition, completed.fetch);
        // A seek owns the position of a held partition, as in `complete_lookup`. The partition
        // checks or probes again after the hold if its position still needs it.
        if self.held.contains(&partition) {
            return;
        }
        let probe = self.probing.remove(&partition);
        if !self.is_current(completed.epoch) || !self.keeps(partition, completed.generation) {
            return;
        }
        match completed.result {
            // A probe that passes hands its partition back to the group fetch.
            Ok(polled) if polled.messages.is_empty() && !probe => {
                self.checked_empty.insert(partition);
                self.pause_idle(&[partition]);
            }
            Ok(polled) => {
                if (self.needs_start(partition)
                    || !matches!(
                        completed.strategy.kind,
                        PollingKind::Offset | PollingKind::Next
                    ))
                    && completed.strategy == self.position(partition)
                    && let Some(first) = polled.messages.first()
                {
                    let position = if completed.strategy.kind == PollingKind::Next {
                        self.continue_at(partition, first.header.offset, polled.context())
                    } else {
                        continuation_at(partition, first.header.offset, polled.context())
                    };
                    self.set_position(partition, position);
                }
            }
            // A poll returns a record above `max_bytes` alone, so its refusal is final.
            Err(DecodeError {
                error: IggyError::LaneBlocked(operation),
                ..
            }) if self.config.on_read() => {
                self.refuse(
                    &[partition],
                    IggyError::PartitionLaneBlocked(partition, operation),
                );
            }
            Err(error) => self.refuse(&[partition], error.error),
        }
    }

    fn complete_poll(&mut self, mut completed: CompletedPoll) {
        let partition = completed.partition;
        let cancelled = self
            .active
            .get(&partition)
            .is_some_and(|active| active.fetch == completed.fetch && active.cancelled());
        self.end_read(partition, completed.fetch);
        if self.config.on_read()
            && completed.commit.is_none()
            && (!self.is_current(completed.epoch)
                || !self.keeps(partition, completed.generation)
                || completed.strategy != self.position(partition))
        {
            return;
        }
        let commits = completed.commit.is_some();
        if let Err(error) = &completed.result
            && commits
            && may_hide_commit(&error.error)
            && self.is_current_generation(partition, completed.generation)
        {
            self.lose(partition, &completed.strategy, &error.error);
        }
        // Dropped unsettled, it forgets the commit of its partition, so the close rewinds.
        let commit = completed.commit.take().filter(|_| {
            !completed
                .result
                .as_ref()
                .is_err_and(|error| may_hide_commit(&error.error))
        });
        // A mark holds for one read. Another failure to decode marks the partition again.
        let alone = self.read_alone.remove(&partition);
        if self.config.on_read() {
            let lost = self.complete_on_demand(completed, alone, commits, cancelled);
            if let Some(commit) = commit {
                commit.settle(lost);
            }
            return;
        }
        if !self.is_current(completed.epoch) || !self.keeps(partition, completed.generation) {
            return;
        }
        let mut polled = match completed.result {
            Ok(polled) => {
                self.lasting_refusals.remove(&partition);
                polled
            }
            Err(error) if names_message(alone, &completed.strategy, &error.error) => {
                self.refuse_message(partition, &completed.strategy, error);
                return;
            }
            Err(error) => {
                self.refuse(&[partition], error.error);
                return;
            }
        };
        let context = polled.context();
        let polled_nothing = polled.messages.is_empty();
        let failure = self
            .config
            .encryptor
            .as_deref()
            .and_then(|encryptor| decrypt_messages(encryptor, &mut polled).err())
            .map(|(index, failed, error)| {
                (failed, error, polled.undecoded_record(index).map(Box::new))
            });
        if let Some(last) = polled.messages.last().map(|message| message.header.offset) {
            let Some(next) = last.checked_add(1) else {
                self.refuse(&[partition], IggyError::InvalidOffset(last));
                return;
            };
            // A new read of such a start resolves against a later end, and would skip the
            // messages in between if the epoch drops this batch.
            if !matches!(
                completed.strategy.kind,
                PollingKind::Offset | PollingKind::Next
            ) && let Some(first) = polled.messages.first()
            {
                self.seek_starts.insert(
                    partition,
                    continuation_at(partition, first.header.offset, context),
                );
            }
            self.set_position(partition, continuation_at(partition, next, context));
            polled.set_stamp(self.shared.progress.stamp(completed.generation));
            self.deliver(Reply {
                epoch: self.epoch,
                assignment: self.assignment,
                result: Ok(vec![polled]),
                capacity: completed.capacity,
            });
        }
        match failure {
            Some((failed, error, record)) => {
                self.refuse_undecoded(true, partition, failed, context, error, record);
            }
            None if polled_nothing => self.pause_idle(&[partition]),
            None => {}
        }
    }

    /// A poll ends its hold of `partition` only while it still holds it, so the late reply of a
    /// poll that a catch-up interrupted leaves the read that replaced it in flight.
    fn end_read(&mut self, partition: u32, fetch: u64) {
        if self
            .active
            .get(&partition)
            .is_some_and(|active| active.fetch == fetch)
        {
            self.active.remove(&partition);
        }
    }

    /// The server committed a batch that holds messages, so the batch reaches the application
    /// even after the fetch state was cleared, unless a seek replaced the generation of its
    /// partition. Returns the partition when the server committed messages that the batch does
    /// not hand over. `commits` is set for a read that stored its offset, and `cancelled` for a
    /// read that the reader cancelled. A cancel that won stored nothing, so the partition reads
    /// again at once.
    fn complete_on_demand(
        &mut self,
        completed: CompletedPoll,
        alone: bool,
        commits: bool,
        cancelled: bool,
    ) -> Vec<u32> {
        let partition = completed.partition;
        let mut polled = match completed.result {
            Ok(polled) => {
                self.lasting_refusals.remove(&partition);
                polled
            }
            Err(DecodeError { error, record }) => {
                if !self.keeps(partition, completed.generation) {
                    if commits {
                        self.abandon_stale(&[partition], &error);
                    }
                    return Vec::new();
                }
                let strategy = completed.strategy;
                if strategy.kind == PollingKind::Next && undeliverable(&error) {
                    match strategy.context() {
                        // The server stored the offset of a reply that the worker cannot hand
                        // over. A continuation knows where that reply started, so the partition
                        // reads it again one message at a time and the close rewinds before it.
                        Some(context) if self.is_current(completed.epoch) => {
                            let start = Checkpoint::new(partition, strategy.value, context);
                            self.shared.progress.remember_undecoded(start);
                            self.set_position(
                                partition,
                                continuation_at(partition, strategy.value, context),
                            );
                            self.read_alone.insert(partition);
                            self.retry(&[partition]);
                        }
                        Some(_) => {}
                        // A read from the stored offset has no known start.
                        None => {
                            self.stopped.insert(partition);
                            self.report(ReadError::new(Some(partition), error));
                        }
                    }
                } else if self.is_current(completed.epoch) {
                    if names_message(alone, &strategy, &error) {
                        // The server stored the offset of the message, so the close rewinds
                        // before it.
                        self.shared.progress.remember_undecoded(Checkpoint::new(
                            partition,
                            strategy.value,
                            strategy.context().unwrap_or_default(),
                        ));
                        self.refuse_message(partition, &strategy, DecodeError { error, record });
                    } else if self.catching_up(partition).is_some() && undeliverable(&error) {
                        // A reply without message boundaries names no message, so the range is
                        // read one message at a time, and the read of a bad one names it.
                        self.read_alone.insert(partition);
                    } else if !(cancelled && error == IggyError::TransientNotAccepted) {
                        self.refuse(&[partition], error);
                    }
                } else if commits {
                    self.abandon_stale(&[partition], &error);
                }
                return Vec::new();
            }
        };
        if !self.keeps(partition, completed.generation) {
            // The close moves the offset back over a committed batch that a seek dropped.
            return if commits && !polled.messages.is_empty() {
                vec![partition]
            } else {
                Vec::new()
            };
        }
        let Some(last) = polled.messages.last().map(|message| message.header.offset) else {
            // The empty reply of a partition that could not serve the read has the zero context.
            // It names no history, so it shows neither a skip nor the end of a range.
            if let Some(context) = polled.context().non_zero()
                && completed.strategy == self.position(partition)
            {
                if self.skipped_by_lost_read(
                    partition,
                    &completed.strategy,
                    polled.current_offset.saturating_add(1),
                    context,
                ) {
                    self.start_catch_up(
                        partition,
                        completed.strategy.value,
                        polled.current_offset,
                        context,
                    );
                    return vec![partition];
                }
                if let Some(until) = self.catching_up(partition) {
                    self.end_catch_up(partition, until, context);
                    return Vec::new();
                }
            }
            self.pause_idle(&[partition]);
            return Vec::new();
        };
        let first = polled
            .messages
            .first()
            .map_or(last, |message| message.header.offset);
        let current = completed.strategy == self.position(partition);
        if current
            && self.skipped_by_lost_read(partition, &completed.strategy, first, polled.context())
        {
            self.start_catch_up(partition, completed.strategy.value, last, polled.context());
            polled.set_stamp(self.shared.progress.stamp(completed.generation));
            self.retained_batches.insert(
                partition,
                RetainedBatch {
                    batch: polled,
                    capacity: completed.capacity,
                },
            );
            return vec![partition];
        }
        // As in `complete_fetch`, only a `Next` read ends the lost read.
        if current && commits && completed.strategy.kind == PollingKind::Next {
            self.lost_operations.remove(&partition);
        }
        // The server starts a read below the history it holds at its first message, as after
        // retention, so the offsets before that message are gone. The reply is not delivered:
        // from there it can run past the catch-up into messages that no read committed.
        if current
            && let Some(until) = self.catching_up(partition)
            && let Some(context) = polled.context().non_zero()
            && first > completed.strategy.value
        {
            if first > self.lost_end(partition, until) {
                // The retained batch holds the rest of the catch-up, or nothing of it is left.
                self.end_catch_up(partition, until, context);
                return Vec::new();
            }
            let lost = completed.strategy.value..=first - 1;
            error!(
                "Partition: {partition} lost offsets from: {} to: {}, which its history no longer holds",
                lost.start(),
                lost.end()
            );
            let operation = self
                .lost_operations
                .get(&partition)
                .copied()
                .unwrap_or_default();
            self.deliver(Reply {
                epoch: self.epoch,
                assignment: self.assignment,
                result: Err(Refusal {
                    error: lost_range(partition, operation, lost),
                    generation: Some(completed.generation),
                }),
                capacity: completed.capacity,
            });
            self.set_position(partition, continuation_at(partition, first, context));
            return Vec::new();
        }
        let mut overflow = None;
        // A new assignment replaces the position that the poll started from.
        if current {
            match last.checked_add(1) {
                Some(next) => {
                    let position = self.after_delivery(partition, next, polled.context());
                    self.set_position(partition, position);
                }
                None => overflow = Some(IggyError::InvalidOffset(last)),
            }
        }
        polled.set_stamp(self.shared.progress.stamp(completed.generation));
        self.deliver(Reply {
            epoch: self.epoch,
            assignment: self.assignment,
            result: Ok(vec![polled]),
            capacity: completed.capacity,
        });
        if let Some(error) = overflow {
            self.refuse(&[partition], error);
        }
        Vec::new()
    }

    /// The position after a delivery that ends before `next`. With `OnRead` it reads `Next`, so
    /// the server refuses its commit once the stored offset moved, and it keeps `next` for the
    /// gap check.
    fn continue_at(&self, partition: u32, next: u64, context: PartitionContext) -> PollingStrategy {
        if self.config.on_read() {
            PollingStrategy::continuation(partition, PollingKind::Next, next, context)
        } else {
            continuation_at(partition, next, context)
        }
    }

    /// [`Self::continue_at`], except that a partition reads by offset until it passes the end of
    /// its catch-up, or of a section that did not decode.
    fn after_delivery(
        &mut self,
        partition: u32,
        next: u64,
        context: PartitionContext,
    ) -> PollingStrategy {
        self.read_by_offset_after_lost_write.remove(&partition);
        if self
            .read_alone_until
            .get(&partition)
            .is_some_and(|until| next < *until)
        {
            return continuation_at(partition, next, context);
        }
        match self.catch_up.get(&partition) {
            Some(&until) if next <= until => continuation_at(partition, next, context),
            Some(_) => {
                self.catch_up.remove(&partition);
                self.retained_batches.remove(&partition);
                self.lost_operations.remove(&partition);
                self.continue_at(partition, next, context)
            }
            None => self.continue_at(partition, next, context),
        }
    }

    /// The end of the catch-up of `partition`, while its position lies inside it.
    fn catching_up(&self, partition: u32) -> Option<u64> {
        let until = *self.catch_up.get(&partition)?;
        let position = self.position(partition);
        (position.kind == PollingKind::Offset && position.value <= until).then_some(until)
    }

    /// A lost read committed `from..=until` without handing it over, so the partition reads that
    /// range again by offset without a commit before it reads `Next` again.
    fn start_catch_up(&mut self, partition: u32, from: u64, until: u64, context: PartitionContext) {
        warn!(
            "Partition: {partition} skipped offsets from: {from} to: {until}, which a lost read committed. They are read again without a commit."
        );
        self.set_position(partition, continuation_at(partition, from, context));
        self.catch_up.insert(partition, until);
        self.shared
            .progress
            .remember_undecoded(Checkpoint::new(partition, from, context));
    }

    /// A committing read from the `Next` continuation `sent` whose reply starts at `start` in the
    /// history `context` skipped messages that a lost read of the partition committed. Without
    /// a lost read, the application or another session stored that offset, so the read goes on
    /// from there.
    fn skipped_by_lost_read(
        &self,
        partition: u32,
        sent: &PollingStrategy,
        start: u64,
        context: PartitionContext,
    ) -> bool {
        self.lost_operations.contains_key(&partition) && skipped(sent, start, context)
    }

    /// A committing read whose outcome is unknown blocks its partitions on the client until its
    /// operation is abandoned, also after a seek or a new fetch state dropped its reply.
    fn abandon_stale(&mut self, partitions: &[u32], error: &IggyError) {
        if let IggyError::FetchProgressUncertain(operation) = error
            && self.config.on_read()
        {
            self.abandoning.push((*operation, partitions.to_vec()));
        }
    }

    /// Marks a committing read of `partition` from `sent` that failed with `error` as lost,
    /// unless an earlier lost read is still held. The read can have stored its offset in any
    /// fetch state, so the close rewinds before `sent` until a delivery replaces that point.
    fn lose(&mut self, partition: u32, sent: &PollingStrategy, error: &IggyError) {
        let operation = match error {
            IggyError::FetchProgressUncertain(operation) => *operation,
            _ => 0,
        };
        self.lost_operations.entry(partition).or_insert(operation);
        // A read from an explicit offset learns the history only from its reply.
        let context = sent
            .context()
            .or_else(|| (sent.kind == PollingKind::Offset).then(PartitionContext::default));
        if let Some(context) = context {
            self.shared
                .progress
                .remember_undecoded(Checkpoint::new(partition, sent.value, context));
        }
    }

    /// A catch-up read that found nothing: the history no longer holds the rest of the range,
    /// so the reader reports it lost once and reads on after the retained batch.
    fn end_catch_up(&mut self, partition: u32, until: u64, context: PartitionContext) {
        let resume = self
            .retained_batches
            .get(&partition)
            .and_then(|retained| retained.batch.messages.last())
            .map_or(until, |last| last.header.offset)
            .saturating_add(1);
        self.interrupt_catch_up(partition);
        self.shared.progress.forget_undecoded(partition);
        let position = self.continue_at(partition, resume, context);
        self.set_position(partition, position);
    }

    /// The last offset of the catch-up of `partition`, which ends at `until`, that no retained
    /// batch holds.
    fn lost_end(&self, partition: u32, until: u64) -> u64 {
        self.retained_batches
            .get(&partition)
            .and_then(|retained| retained.batch.messages.first())
            .map_or(until, |first| first.header.offset.saturating_sub(1))
    }

    /// Ends the catch-up of `partition`: reports the range that it did not read again, then
    /// hands over the rest of the retained batch. A caller that stops the partition reports its
    /// own error after this. The application then takes the batch before it seeks, so the seek
    /// that resumes the partition drops nothing.
    fn interrupt_catch_up(&mut self, partition: u32) {
        let Some(until) = self.catch_up.remove(&partition) else {
            return;
        };
        let position = self.position(partition);
        if let Some(active) = self.active.remove(&partition) {
            active.task.abort();
        }
        let lost_end = self.lost_end(partition, until);
        let retained = self.retained_batches.remove(&partition);
        let operation = self.lost_operations.remove(&partition).unwrap_or_default();
        if position.value <= lost_end {
            error!(
                "Partition: {partition} lost offsets from: {} to: {lost_end} during read recovery",
                position.value
            );
            let error = lost_range(partition, operation, position.value..=lost_end);
            if let Some(retained) = &retained {
                self.deliver(Reply {
                    epoch: self.epoch,
                    assignment: self.assignment,
                    result: Err(Refusal {
                        error,
                        generation: retained.batch.stamp().map(|stamp| stamp.generation),
                    }),
                    capacity: Arc::clone(&retained.capacity),
                });
            } else {
                self.report(error);
            }
        }
        if let Some(mut retained) = retained {
            retained
                .batch
                .messages
                .retain(|message| message.header.offset >= position.value);
            retained.batch.count = u32::try_from(retained.batch.messages.len()).unwrap_or(u32::MAX);
            if !retained.batch.messages.is_empty() {
                self.deliver(Reply {
                    epoch: self.epoch,
                    assignment: self.assignment,
                    result: Ok(vec![retained.batch]),
                    capacity: retained.capacity,
                });
            }
        }
    }

    /// Abandons the operations of lost committing reads, so their progress blocks go. The next
    /// `Next` read of each partition finds what they committed.
    async fn abandon_lost(&mut self) {
        if self.abandoning.is_empty() {
            return;
        }
        let mut operations = std::mem::take(&mut self.abandoning);
        operations.sort_unstable_by_key(|(operation, _)| *operation);
        let client = self.config.client.clone();
        let client = client.read().await;
        if client.operation_lineage().await.is_none() {
            for (operation, partitions) in operations {
                for partition in partitions {
                    self.block(partition, operation);
                    self.report(ReadError::new(
                        Some(partition),
                        IggyError::FetchProgressUncertain(operation),
                    ));
                }
            }
            return;
        }
        operations.dedup_by_key(|(operation, _)| *operation);
        for (operation, _) in operations {
            // An operation that the client no longer retains is already free.
            let _ = client.abandon_operation(operation).await;
        }
    }

    /// A fetch that the server refused before its first read names no target,
    /// also when the history of one changed or the member no longer owns one.
    /// So when the fetch held more targets than one, each of `partitions` then
    /// probes alone, and its own refusal tells.
    fn refuse_fetch(&mut self, partitions: &[u32], held: usize, error: IggyError) {
        if held > 1
            && matches!(
                error,
                IggyError::HistoryUnavailable | IggyError::ConsumerGroupPartitionNotOwned(..)
            )
        {
            self.probing.extend(partitions);
            return;
        }
        self.refuse(partitions, error);
    }

    /// The reads of one fetch share one turn for a first record above `max_bytes`, so a section
    /// that lost it is read again by a poll of its partition, which always returns that record.
    /// Only a failure of that poll is reported.
    fn refuse_partition(&mut self, partition: u32, error: IggyError) {
        if error == IggyError::InvalidSizeBytes {
            self.read_alone.insert(partition);
            return;
        }
        self.refuse(&[partition], error);
    }

    /// The one classifier of read refusals. A refusal of one partition affects only that
    /// partition, so the healthy sections of the same reply survive.
    fn refuse(&mut self, partitions: &[u32], error: IggyError) {
        for partition in partitions {
            self.backlogged.remove(partition);
        }
        match error {
            IggyError::FetchProgressUncertain(operation) if self.config.on_read() => {
                warn!(
                    "A read of partitions: {partitions:?} lost its reply. Operation: {operation} needs recovery."
                );
                for &partition in partitions {
                    self.lost_operations.insert(partition, operation);
                }
                self.abandoning.push((operation, partitions.to_vec()));
                self.retry(partitions);
            }
            // The server refused the commit of a committing read, which stored nothing.
            IggyError::TransientNotAccepted if self.config.on_read() => self.retry(partitions),
            IggyError::FetchProgressUncertain(operation) => {
                for &partition in partitions {
                    self.block(partition, operation);
                    self.report(ReadError::new(Some(partition), error.clone()));
                }
            }
            IggyError::PartitionLaneBlocked(partition, operation) => {
                self.block(partition, operation);
                self.report(ReadError::new(Some(partition), error));
            }
            IggyError::NotPrimary => {
                self.retry(partitions);
                self.refresh_now = true;
            }
            // The server can have installed the owner again under a higher generation, as after
            // a session change. The partition keeps its position and close state and reads under
            // owner 0. Only a refresh that sees it leave drops them.
            IggyError::ConsumerGroupPartitionNotOwned(..) => {
                for &partition in partitions {
                    self.shared.progress.lose_owner(partition);
                }
                self.refresh_now = true;
                self.count_lasting(partitions, &error);
            }
            IggyError::ConsumerGroupMemberNotFound(..) => {
                self.forget_membership();
                self.retry(partitions);
                self.refresh_now = true;
            }
            IggyError::Disconnected | IggyError::Unauthenticated | IggyError::StaleClient => {
                self.forget_membership();
                self.invalidate();
                self.report(ReadError::new(None, error));
            }
            IggyError::HistoryUnavailable => {
                for &partition in partitions {
                    self.interrupt_catch_up(partition);
                    self.shared.progress.forget_undecoded(partition);
                    // A position without a history reads the history of the cached route, which
                    // the driver drops after this refusal, so only a lost history stops.
                    if self
                        .position(partition)
                        .context()
                        .and_then(PartitionContext::non_zero)
                        .is_none()
                    {
                        warn!(
                            "Partition: {partition} has a new history, which the next read takes from a new route."
                        );
                        self.retry(&[partition]);
                        continue;
                    }
                    self.positions.remove(&partition);
                    self.retry_at.remove(&partition);
                    self.stopped.insert(partition);
                    self.shared.progress.lose_history(partition);
                    if !self.report_pending_loss(partition) {
                        self.report(ReadError::new(Some(partition), error.clone()));
                    }
                }
            }
            error if permanent_refusal(&error) => {
                for &partition in partitions {
                    self.stop_refused(partition, &error);
                }
            }
            error if lasting_refusal(&error) => self.count_lasting(partitions, &error),
            error => {
                self.retry(partitions);
                let partition = match partitions {
                    [partition] => Some(*partition),
                    _ => None,
                };
                self.report(ReadError::new(partition, error));
            }
        }
    }

    /// A refusal that a retry soon after does not change reads its partition again after a wait
    /// that doubles each time, and the [`MAX_LASTING_REFUSALS`]-th in a row reports one error. A
    /// lasting refusal also stops the partition until a seek. A partition that the server keeps
    /// refusing to this member is no leave, so it reads on, and its count starts again.
    fn count_lasting(&mut self, partitions: &[u32], error: &IggyError) {
        for &partition in partitions {
            let refusals = self.lasting_refusals.entry(partition).or_default();
            *refusals += 1;
            let refusals = *refusals;
            if refusals >= MAX_LASTING_REFUSALS {
                if lasting_refusal(error) {
                    self.stop_refused(partition, error);
                    continue;
                }
                self.lasting_refusals.remove(&partition);
                self.report(ReadError::new(Some(partition), error.clone()));
            }
            let delay = backoff(self.config.retry_interval, refusals);
            warn!(
                "Partition: {partition} was refused: {error}. It is read again in {delay:?}, refusal {refusals} of {MAX_LASTING_REFUSALS}."
            );
            self.retry_at.insert(partition, Instant::now() + delay);
        }
    }

    /// Stops `partition` until a seek. A catch-up in progress reports its range and hands over
    /// its retained batch first. The stop then reports `error`, or the lost read that a seek to
    /// `Next` would skip.
    fn stop_refused(&mut self, partition: u32, error: &IggyError) {
        self.lasting_refusals.remove(&partition);
        self.retry_at.remove(&partition);
        self.stopped.insert(partition);
        self.interrupt_catch_up(partition);
        if !self.report_pending_loss(partition) {
            self.report(ReadError::new(Some(partition), error.clone()));
        }
    }

    /// A stop before the next read showed what a lost committing read stored leaves that read
    /// pending, and a seek to `Next` would then skip its range without a word. So the stop
    /// reports the lost read instead of its own error. Returns whether it did.
    fn report_pending_loss(&mut self, partition: u32) -> bool {
        let Some(&operation) = self.lost_operations.get(&partition) else {
            return false;
        };
        self.report(ReadError::new(
            Some(partition),
            IggyError::FetchProgressUncertain(operation),
        ));
        true
    }

    /// The driver blocks the partition until `abandon_operation`. With `OnRead`, the partition
    /// also stops until a seek.
    fn block(&mut self, partition: u32, operation: u64) {
        self.shared.progress.block(partition, operation);
        self.retry_at.remove(&partition);
        if self.config.on_read() {
            self.stopped.insert(partition);
        }
    }

    fn forget_membership(&mut self) {
        if let Some(membership) = &self.shared.membership {
            membership.forget();
            self.joining = true;
        }
    }

    fn retry(&mut self, partitions: &[u32]) {
        let retry_at = Instant::now() + self.config.retry_interval;
        for partition in partitions {
            self.retry_at.insert(*partition, retry_at);
        }
    }

    /// A read that waits for nothing answers an idle partition at once, so the partition reads
    /// again after the retry interval instead of at the round trip rate.
    fn pause_idle(&mut self, partitions: &[u32]) {
        if self.config.options.max_wait.as_micros() == 0 {
            self.retry(partitions);
        }
    }

    fn is_current(&self, epoch: u64) -> bool {
        epoch == self.epoch && self.epoch == self.shared.epoch.load(ORDERING)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.shared.progress.detach();
    }
}

/// The fetches that one group starts in a turn of a reader that commits nothing.
struct GroupPlan {
    group: usize,
    /// A main fetch of the group is in flight.
    main: bool,
    quiet: Vec<u32>,
    /// The least recently served first.
    backlogged: Vec<u32>,
    /// The slots beyond the first one.
    extra: usize,
}

impl GroupPlan {
    /// The extra slots that the group can use, so that every fetch reads a backlogged partition.
    fn room(&self) -> usize {
        self.backlogged
            .len()
            .saturating_sub(usize::from(self.quiet.is_empty()))
    }
}

async fn next_event(events: &mut Option<Receiver<DiagnosticEvent>>) -> Option<DiagnosticEvent> {
    match events {
        Some(events) => events.next().await,
        None => std::future::pending().await,
    }
}

/// A fetch of a group reads `Offset` and `Next` positions only.
fn fetched_by_group_kind(kind: PollingKind) -> bool {
    matches!(kind, PollingKind::Offset | PollingKind::Next)
}

fn continuation_at(partition: u32, offset: u64, context: PartitionContext) -> PollingStrategy {
    PollingStrategy::continuation(partition, PollingKind::Offset, offset, context)
}

/// The report of `lost`, messages of `partition` that the lost read `operation` committed and
/// that the reader could not read again. It names no skip, because it stops nothing: a seek
/// would drop the batch that follows it.
fn lost_range(partition: u32, operation: u64, lost: RangeInclusive<u64>) -> ReadError {
    ReadError {
        lost: Some(lost),
        ..ReadError::new(
            Some(partition),
            IggyError::FetchProgressUncertain(operation),
        )
    }
}

/// A read of one message that does not wait.
pub(super) fn probe_options(options: PollOptions) -> PollOptions {
    PollOptions {
        count: SINGLE_RECORD,
        min_count: SINGLE_RECORD,
        max_wait: IggyDuration::from(Duration::ZERO),
        ..options
    }
}

/// Keeps the messages before the first one that does not decrypt, and returns the index and
/// offset of that message with its error.
fn decrypt_messages(
    encryptor: &EncryptorKind,
    polled: &mut PolledMessages,
) -> Result<(), (usize, u64, IggyError)> {
    let partition = polled.partition_id;
    let failed = polled
        .messages
        .iter_mut()
        .enumerate()
        .find_map(|(index, message)| {
            let offset = message.header.offset;
            encryptor
                .decrypt_message(message)
                .err()
                .map(|error| (index, offset, error))
        });
    let Some((index, offset, error)) = failed else {
        return Ok(());
    };
    error!(
        "Failed to decrypt the message at offset: {offset}, partition ID: {partition}. A seek to the skip of its read error passes it. {error}"
    );
    polled.messages.truncate(index);
    polled.count = u32::try_from(index).unwrap_or(polled.count);
    Err((index, offset, error))
}

/// The records limit of a fetch whose whole reply, with its section table,
/// fits the reservation of one reply.
fn fetch_max_bytes(max_bytes: u32, targets: usize) -> u32 {
    let records = (max_bytes as usize)
        .saturating_sub(FetchMessagesResponse::head_size(targets))
        .max(MIN_DEFERRED_POLL_MAX_BYTES);
    u32::try_from(records).unwrap_or(max_bytes)
}

/// A section that ended before the head of its partition, so the next read of the partition
/// returns at once. An empty partition also reports the head 0.
fn ends_before_head(section: &FetchedSection) -> bool {
    section.next_offset <= section.current_offset
        && (section.messages_count > 0 || section.current_offset > 0)
}

/// The offset of the first record of `section`, or one before it. Offsets are
/// dense, so a fetch from there reads the section again.
fn section_start(section: &FetchedSection) -> u64 {
    section
        .next_offset
        .saturating_sub(u64::from(section.messages_count))
}

/// A read from the `Next` continuation `sent` whose reply starts at `start` in the history
/// `context` passed messages after the expected offset.
fn skipped(sent: &PollingStrategy, start: u64, context: PartitionContext) -> bool {
    sent.kind == PollingKind::Next
        && start > sent.value
        && sent.context().is_some_and(|sent| {
            // The server serves an owner-0 read for the owner that it installed.
            sent.incarnation == context.incarnation
                && (sent.owner_generation == 0 || sent.owner_generation == context.owner_generation)
        })
}

/// A refusal that a retry soon after does not change: a missing permission, partition, topic
/// or stream, or a request the server cannot serve. Its partition reads again later each time,
/// and stops after [`MAX_LASTING_REFUSALS`] in a row.
pub(crate) fn lasting_refusal(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::Unauthorized
            | IggyError::FeatureUnavailable
            | IggyError::InvalidCommand
            | IggyError::PartitionNotFound(..)
            | IggyError::StreamIdNotFound(..)
            | IggyError::StreamNameNotFound(..)
            | IggyError::TopicIdNotFound(..)
            | IggyError::TopicNameNotFound(..)
    )
}

/// A refusal that no retry changes, so its partition stops at the first one.
pub(crate) fn permanent_refusal(error: &IggyError) -> bool {
    matches!(error, IggyError::TieredReadFailed)
}

/// A refusal that settles by itself: a partition that is not routable yet, a primary that is
/// moving, or a server without room for a deferred poll now.
pub(crate) fn transient_refusal(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::TransientNotAccepted
            | IggyError::TransientNotCommitted
            | IggyError::NotPrimary
            | IggyError::DeferredPollCapacityExceeded
    )
}

/// The wait after the `refusals`-th lasting refusal in a row.
fn backoff(retry_interval: Duration, refusals: u32) -> Duration {
    retry_interval.saturating_mul(1 << refusals.saturating_sub(1).min(MAX_REFUSAL_BACKOFF_STEPS))
}

/// A reply that never arrived can commit batches that never reach the
/// application. So can an undeliverable reply, and a fetch that loses its
/// session or its permission after its first read.
fn may_hide_commit(error: &IggyError) -> bool {
    undeliverable(error)
        || matches!(
            error,
            IggyError::TransientNotCommitted
                | IggyError::FetchProgressUncertain(_)
                | IggyError::Unauthenticated
                | IggyError::StaleClient
                | IggyError::Unauthorized
        )
}

/// A read alone from an offset holds one message, so a reply of it that does
/// not decode names that message.
fn names_message(alone: bool, start: &PollingStrategy, error: &IggyError) -> bool {
    alone && start.kind == PollingKind::Offset && undeliverable(error)
}

/// A reply that arrived but does not decode, or that the worker drops for
/// holding more messages than it asked for.
fn undeliverable(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::InvalidNumberEncoding
            | IggyError::InvalidMessagePayloadLength
            | IggyError::InvalidMessagesCount
    )
}

#[cfg(test)]
mod tests;
