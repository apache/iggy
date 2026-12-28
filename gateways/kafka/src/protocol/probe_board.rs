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

//! The newest probe of each Kafka topic, shared by every Fetch.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::futures::Notified;
use tokio::sync::{Mutex as AsyncMutex, Notify, watch};
use tokio::time::{Instant, timeout, timeout_at};

use crate::bridge::iggy_bridge::{SeenEnd, TopicProbe, WaitPage};

/// How long a probe counts as new, and how often a waiting Fetch asks for one.
pub const PROBE_INTERVAL: Duration = Duration::from_millis(100);

/// A topic's probe, or the Kafka code the probe failed with.
pub type TopicProbed = Result<Arc<TopicProbe>, i16>;

/// How long the end of a partition that a record wait saw stands in for a probe that does not
/// show it yet. In a cluster, a probe can read a node that lags.
pub const SEEN_TTL: Duration = Duration::from_secs(1);

/// The board sweeps no map smaller than this.
const MIN_SWEEP: usize = 1024;

/// The Fetches that wait on one partition, by the offset that each reads from.
type PartitionWaits = BTreeMap<u64, Vec<Waiter>>;

/// Where a Fetch waits on one partition, or a record wait for it. See [`ProbeBoard::wait_on`] and
/// [`TopicWatch::cover`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitFrom {
    pub partition: u32,
    /// The offset that the Fetch reads from.
    pub offset: u64,
    /// The history of the partition in the probe of the Fetch, or the one that Iggy last served to
    /// the record watch. 0 is unknown. See [`SeenEnd::incarnation`].
    pub incarnation: u64,
}

impl WaitFrom {
    /// Whether `end`, which a record wait saw, lies past the offset of this wait, in its history.
    const fn behind(&self, end: &SeenEnd) -> bool {
        let offset = self.offset;
        end.incarnation == self.incarnation && offset < end.end
    }

    /// Whether a record wait from here reads the next record of a Fetch that waits at `from`: it
    /// starts no later, and is not known to read another history.
    const fn covers(&self, from: &Self) -> bool {
        let other_history =
            self.incarnation != 0 && from.incarnation != 0 && self.incarnation != from.incarnation;
        self.offset <= from.offset && !other_history
    }
}

/// Whether history `seen` of a partition replaced history `known`, as once the topic was deleted
/// and made again under its name. Iggy gives each new history a higher number. 0 is unknown.
const fn replaces(seen: u64, known: u64) -> bool {
    known != 0 && seen > known
}

/// Where the record watch can start on one partition at the earliest: past the records that
/// retention removed, in one history of the partition. See [`TopicWatch::wanted`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Floor {
    pub partition: u32,
    pub offset: u64,
    pub incarnation: u64,
}

/// A Fetch that waits on a partition: the history in its probe, its wake, and where the records
/// that a record wait reads for it go.
struct Waiter {
    incarnation: u64,
    wake: Arc<Notify>,
    inbox: Option<Inbox>,
}

/// Where the records that record waits read for a waiting Fetch go: its mailbox, and the slot of
/// the topic in it. See [`TopicWatch::deliver`].
#[derive(Clone)]
pub struct Inbox {
    mailbox: Arc<Mailbox>,
    slot: usize,
}

impl Inbox {
    #[must_use]
    pub const fn new(mailbox: Arc<Mailbox>, slot: usize) -> Self {
        Self { mailbox, slot }
    }
}

/// The records that record waits read for one waiting Fetch: a run of pages for each partition
/// that it reads, by the slot of its topic and the partition. See [`TopicWatch::deliver`].
///
/// Its pages take at most `limit` bytes, the size of the response of the Fetch, besides the first
/// page, which it keeps whatever its size. The pages of a partition stop once they hold what the
/// Fetch may serve there, in bytes or in records. A page past those bounds stays out, and the
/// Fetch polls for its records. The default mailbox reads no partition, so it keeps no page.
#[derive(Default)]
pub struct Mailbox {
    limit: usize,
    held: Mutex<Held>,
}

/// What a mailbox holds.
#[derive(Default)]
struct Held {
    /// The stored bytes of its pages.
    bytes: usize,
    runs: HashMap<(usize, u32), Run>,
}

impl Mailbox {
    /// The mailbox of a Fetch that reads each partition of `reads`, given by the slot of its topic
    /// and its index, from an offset and with a budget of bytes of its own, and at most `most`
    /// records. Its pages take at most `limit` bytes.
    #[must_use]
    pub fn new(
        limit: usize,
        most: usize,
        reads: impl IntoIterator<Item = ((usize, u32), u64, usize)>,
    ) -> Self {
        let runs = reads
            .into_iter()
            .map(|(read, offset, budget)| {
                let run = Run {
                    offset,
                    budget,
                    most,
                    bytes: 0,
                    records: 0,
                    pages: Vec::new(),
                };
                (read, run)
            })
            .collect();
        Self {
            limit,
            held: Mutex::new(Held { bytes: 0, runs }),
        }
    }

    /// Keeps `page` for its partition of the topic in `slot`, if it extends the run there and the
    /// bounds of the mailbox leave room. See [`Run`].
    pub fn offer(&self, slot: usize, page: &WaitPage) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let size = page.bytes();
        let room = held.bytes == 0 || held.bytes.saturating_add(size) <= self.limit;
        let kept = room
            && held
                .runs
                .get_mut(&(slot, page.partition()))
                .is_some_and(|run| run.keep(page));
        if kept {
            held.bytes = held.bytes.saturating_add(size);
        }
        drop(held);
    }

    /// Takes the runs that hold pages, by the slot of their topic and their partition.
    #[must_use]
    pub fn take(&self) -> HashMap<(usize, u32), Run> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.bytes = 0;
        let runs = std::mem::take(&mut held.runs);
        drop(held);
        runs.into_iter()
            .filter(|(_, run)| !run.pages.is_empty())
            .collect()
    }
}

/// The pages that record waits read for one partition of a waiting Fetch: the first one holds the
/// offset that the Fetch reads from, and each next one the end of the one before, all in one
/// history of the partition.
#[derive(Debug)]
pub struct Run {
    /// The offset that the Fetch reads from.
    offset: u64,
    /// The bytes that the Fetch may serve from the partition.
    budget: usize,
    /// The records that the Fetch may serve from the partition.
    most: usize,
    /// About how many stored bytes the records of the pages take from `offset` on.
    bytes: usize,
    /// The records of the pages, some of them maybe below `offset`.
    records: usize,
    pages: Vec<WaitPage>,
}

impl Run {
    /// The offset that the Fetch reads the partition from.
    #[must_use]
    pub const fn offset(&self) -> u64 {
        self.offset
    }

    /// The offset after the records of the run.
    #[must_use]
    pub fn end(&self) -> u64 {
        self.pages.last().map_or(self.offset, WaitPage::next)
    }

    /// Whether the run holds the records from `offset` on, up to its end.
    #[must_use]
    pub fn covers(&self, offset: u64) -> bool {
        self.offset <= offset && offset < self.end()
    }

    /// The history of the partition that served the records. See [`SeenEnd::incarnation`].
    #[must_use]
    pub fn incarnation(&self) -> u64 {
        self.pages.first().map_or(0, WaitPage::incarnation)
    }

    /// About how many stored bytes the records take from the offset of the Fetch on.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// The stored bytes of the pages, which a decode of them all reads.
    #[must_use]
    pub fn stored(&self) -> usize {
        self.pages.iter().map(WaitPage::bytes).sum()
    }

    /// The pages, in offset order.
    #[must_use]
    pub fn pages(&self) -> &[WaitPage] {
        &self.pages
    }

    /// Keeps `page` if it extends the run, in its history, and the run holds less than the
    /// partition may serve. Whether it kept it.
    fn keep(&mut self, page: &WaitPage) -> bool {
        let end = self.end();
        let same_history = self
            .pages
            .first()
            .is_none_or(|first| first.incarnation() == page.incarnation());
        let full = self.bytes >= self.budget || self.records >= self.most;
        if !page.covers(end) || !same_history || full {
            return false;
        }
        self.bytes = self.bytes.saturating_add(page.bytes_from(end));
        self.records = self.records.saturating_add(page.records());
        self.pages.push(page.clone());
        true
    }
}

/// A probe, and when its `get_topic` started.
#[derive(Debug)]
pub struct Snapshot {
    pub started: Instant,
    pub probe: TopicProbed,
    /// When `probe` failed, the newest probe of the topic that did not.
    pub last_good: Option<Good>,
}

/// A probe that succeeded, and when its `get_topic` started.
#[derive(Debug, Clone)]
pub struct Good {
    pub started: Instant,
    pub probe: Arc<TopicProbe>,
}

impl Snapshot {
    /// The newest probe of the topic that succeeded: this one, or the one before it failed.
    pub fn good(&self) -> Option<Good> {
        self.probe.as_ref().map_or_else(
            |_| self.last_good.clone(),
            |probe| {
                Some(Good {
                    started: self.started,
                    probe: Arc::clone(probe),
                })
            },
        )
    }
}

/// The newest probe of each Kafka topic, shared by every Fetch.
///
/// One refresh runs at a time per topic, in its own task, so a Fetch that gives up leaves no call
/// behind in the SDK queue.
pub struct ProbeBoard {
    topics: Mutex<Topics>,
    /// How long a probe counts as new, and how often a waiting Fetch asks for one.
    interval: Duration,
}

impl Default for ProbeBoard {
    fn default() -> Self {
        Self::with_interval(PROBE_INTERVAL)
    }
}

/// Every topic on the board, and the size at which the next insert sweeps first.
#[derive(Default)]
struct Topics {
    by_name: HashMap<String, Arc<Topic>>,
    sweep_at: usize,
}

impl Topics {
    /// Forgets each topic that no Fetch and no refresh holds, that no Fetch watches for writes, and
    /// whose probe is too old to share. Any client can name topics, so the board must not keep
    /// them all.
    ///
    /// A Fetch holds only its write receiver. Dropping its topic would drop the sender under it,
    /// and the next write would wake nothing. `since` is the oldest start of a new probe.
    fn sweep(&mut self, since: Instant) {
        self.by_name.retain(|_, topic| {
            Arc::strong_count(topic) > 1
                || topic.written.receiver_count() > 0
                || topic.newer_than(since)
        });
        // Twice what is left, so sweeps cost O(1) per insert.
        self.sweep_at = self.by_name.len().saturating_mul(2).max(MIN_SWEEP);
    }
}

#[derive(Default)]
struct Topic {
    newest: watch::Sender<Option<Arc<Snapshot>>>,
    /// Held by the refresh that runs.
    refresh: Arc<AsyncMutex<()>>,
    /// When the last write through this gateway ended, so a Fetch that waits can probe at once.
    /// Each Fetch of the topic holds a receiver.
    written: watch::Sender<Option<Instant>>,
    /// The Fetches that wait on each partition. See [`ProbeBoard::wait_on`].
    waits: Mutex<HashMap<u32, PartitionWaits>>,
    /// Notified when a Fetch starts to wait below the start of the record watch on a partition.
    /// See [`TopicWatch::wanted`].
    new_waits: Notify,
    /// The end of each partition that a record wait saw, and when. See [`TopicWatch::observe`].
    seen: Mutex<HashMap<u32, (SeenEnd, Instant)>>,
    /// Whether a record watch of the topic runs. See [`ProbeBoard::watch`].
    watched: AtomicBool,
    /// The start of the record wait in Iggy on each partition, and the id of its cover. See
    /// [`TopicWatch::cover`].
    covers: Mutex<HashMap<u32, (WaitFrom, u64)>>,
    /// The id of the next cover.
    next_cover: AtomicU64,
}

impl Topic {
    /// Whether its newest probe started at `since` or later.
    fn newer_than(&self, since: Instant) -> bool {
        self.newest
            .borrow()
            .as_ref()
            .is_some_and(|snapshot| snapshot.started >= since)
    }

    /// A probe of the topic that started at `since` or later. See [`ProbeBoard::probe`].
    async fn probe<F, Fut>(
        self: &Arc<Self>,
        since: Instant,
        deadline: Instant,
        load: F,
    ) -> Option<Arc<Snapshot>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = TopicProbed> + Send + 'static,
    {
        let mut newest_rx = self.newest.subscribe();
        let mut load = Some(load);
        loop {
            if let Some(snapshot) = newest_rx
                .borrow_and_update()
                .as_ref()
                .filter(|snapshot| snapshot.started >= since)
            {
                return Some(Arc::clone(snapshot));
            }
            if Instant::now() >= deadline {
                return None;
            }
            if load.is_some()
                && let Ok(running) = Arc::clone(&self.refresh).try_lock_owned()
                && let Some(load) = load.take()
            {
                let topic = Arc::clone(self);
                let pending = load();
                drop(tokio::spawn(async move {
                    let started = Instant::now();
                    let probe = pending.await;
                    // Unlock first. A waiter that this wakes and that wants a newer probe must
                    // find the lock free, or it waits out its deadline.
                    drop(running);
                    let last_good = match &probe {
                        Ok(_) => None,
                        Err(_) => topic
                            .newest
                            .borrow()
                            .as_ref()
                            .and_then(|newest| newest.good()),
                    };
                    let _: Option<Arc<Snapshot>> =
                        topic.newest.send_replace(Some(Arc::new(Snapshot {
                            started,
                            probe,
                            last_good,
                        })));
                }));
            }
            timeout_at(deadline, newest_rx.changed()).await.ok()?.ok()?;
        }
    }

    /// The end of each partition that a record wait saw within [`SEEN_TTL`] before `now`.
    fn seen_ends(&self, now: Instant) -> Vec<SeenEnd> {
        let seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let ends = fresh_ends(&seen, now);
        drop(seen);
        ends
    }

    /// Wakes each Fetch that the first record wait of a pair in `ended` covered on its partition,
    /// unless the second one, the wait in its place, covers it now.
    fn wake_uncovered(&self, ended: &[(WaitFrom, Option<WaitFrom>)]) {
        if ended.is_empty() {
            return;
        }
        let waits = self.waits.lock().unwrap_or_else(PoisonError::into_inner);
        for (before, now) in ended {
            let Some(offsets) = waits.get(&before.partition) else {
                continue;
            };
            for (&offset, waiters) in offsets.range(before.offset..) {
                for waiter in waiters {
                    let from = WaitFrom {
                        partition: before.partition,
                        offset,
                        incarnation: waiter.incarnation,
                    };
                    if before.covers(&from) && !now.is_some_and(|now| now.covers(&from)) {
                        waiter.wake.notify_one();
                    }
                }
            }
        }
        drop(waits);
    }

    /// Whether a Fetch waits on a partition of the topic now.
    fn waiting(&self) -> bool {
        !self
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

impl ProbeBoard {
    /// A board on which a probe counts as new for `interval`, and a waiting Fetch probes each
    /// `interval`. [`PROBE_INTERVAL`] by default.
    #[must_use]
    pub fn with_interval(interval: Duration) -> Self {
        Self {
            topics: Mutex::default(),
            interval,
        }
    }

    /// How often a waiting Fetch probes.
    #[must_use]
    pub const fn interval(&self) -> Duration {
        self.interval
    }

    /// The oldest start a shared probe can have and still count as new at `now`.
    #[must_use]
    pub fn recent(&self, now: Instant) -> Instant {
        now.checked_sub(self.interval).unwrap_or(now)
    }

    /// A probe of `topic` that started at `since` or later. `None` if none comes by `deadline`.
    ///
    /// Runs `load` in a task when no refresh of `topic` runs.
    pub async fn probe<F, Fut>(
        &self,
        topic: &str,
        since: Instant,
        deadline: Instant,
        load: F,
    ) -> Option<Arc<Snapshot>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = TopicProbed> + Send + 'static,
    {
        self.topic(topic).probe(since, deadline, load).await
    }

    /// The newest probe of `topic`, however old. Loads nothing.
    pub fn newest(&self, topic: &str) -> Option<Arc<Snapshot>> {
        let topics = self.topics.lock().unwrap_or_else(PoisonError::into_inner);
        topics.by_name.get(topic)?.newest.borrow().clone()
    }

    /// Marks a gateway write to `topic` that ended just now. Wakes the Fetches that wait on it.
    pub fn wrote(&self, topic: &str) {
        let topics = self.topics.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(topic) = topics.by_name.get(topic) {
            let _: Option<Instant> = topic.written.send_replace(Some(Instant::now()));
        }
    }

    /// Changes on each [`Self::wrote`] for `topic` after this call, to the time of that write.
    pub fn writes(&self, topic: &str) -> watch::Receiver<Option<Instant>> {
        self.topic(topic).written.subscribe()
    }

    /// Registers a Fetch that waits on `partitions` of `topic` until the guard drops. A record
    /// watch of the topic waits from their offsets, and notifies `wake` when it sees a record
    /// past one, in the same history of the partition, or a newer history of the partition. The
    /// records that it reads for the Fetch go to `inbox`, if any.
    pub fn wait_on(
        &self,
        topic: &str,
        partitions: Vec<WaitFrom>,
        wake: &Arc<Notify>,
        inbox: Option<&Inbox>,
    ) -> WaitGuard {
        let topic = self.topic(topic);
        let now = Instant::now();
        // The end of each partition that keeps a Fetch out of the wait: a fresh one of its history.
        let ends: Vec<u64> = {
            let seen = topic.seen.lock().unwrap_or_else(PoisonError::into_inner);
            let ends = partitions
                .iter()
                .map(|from| {
                    fresh_end(&seen, from.partition, now)
                        .filter(|(end, _)| end.incarnation == from.incarnation)
                        .map_or(0, |(end, _)| end.end)
                })
                .collect();
            drop(seen);
            ends
        };
        let mut lower = false;
        {
            let mut waits = topic.waits.lock().unwrap_or_else(PoisonError::into_inner);
            for (from, &end) in partitions.iter().zip(&ends) {
                let offsets = waits.entry(from.partition).or_default();
                // The watch waits from the lowest offset of each history at or past its end, so
                // only a lower one moves its start. A Fetch below the end has records to read.
                lower |= from.offset >= end
                    && !offsets
                        .range(end..=from.offset)
                        .flat_map(|(_, waiters)| waiters)
                        .any(|waiter| waiter.incarnation == from.incarnation);
                offsets.entry(from.offset).or_default().push(Waiter {
                    incarnation: from.incarnation,
                    wake: Arc::clone(wake),
                    inbox: inbox.cloned(),
                });
            }
            drop(waits);
        }
        if lower {
            topic.new_waits.notify_waiters();
        }
        WaitGuard {
            topic,
            partitions,
            wake: Arc::clone(wake),
        }
    }

    /// The end of each partition of `topic` that a record wait saw within [`SEEN_TTL`] before
    /// `now`. See [`TopicWatch::observe`].
    pub fn seen(&self, topic: &str, now: Instant) -> Vec<SeenEnd> {
        let topics = self.topics.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(topic) = topics.by_name.get(topic).map(Arc::clone) else {
            return Vec::new();
        };
        drop(topics);
        topic.seen_ends(now)
    }

    /// Runs the future that `run` makes as the record watch of `topic`, on a task of its own,
    /// unless a watch of `topic` runs. `run` can decline with `None`. Whether a watch runs then.
    ///
    /// Call it after [`Self::wait_on`], so that a watch that ends meanwhile sees the new wait.
    pub fn watch<F, Fut>(&self, topic: &str, run: F) -> bool
    where
        F: FnOnce(TopicWatch) -> Option<Fut>,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let topic = self.topic(topic);
        if topic.watched.swap(true, Ordering::SeqCst) {
            return true;
        }
        let watch = TopicWatch {
            topic,
            released: AtomicBool::new(false),
        };
        // A declined watch drops inside `run`, and that frees the mark.
        run(watch).map(tokio::spawn).is_some()
    }

    /// Whether a record watch of `topic` runs.
    #[cfg(test)]
    pub(crate) fn watching(&self, topic: &str) -> bool {
        let topics = self.topics.lock().unwrap_or_else(PoisonError::into_inner);
        topics
            .by_name
            .get(topic)
            .is_some_and(|topic| topic.watched.load(Ordering::SeqCst))
    }

    fn topic(&self, name: &str) -> Arc<Topic> {
        let mut topics = self.topics.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(topic) = topics.by_name.get(name) {
            return Arc::clone(topic);
        }
        if topics.by_name.len() >= topics.sweep_at {
            topics.sweep(self.recent(Instant::now()));
        }
        Arc::clone(topics.by_name.entry(name.to_owned()).or_default())
    }
}

/// Each end in `seen` within [`SEEN_TTL`] before `now`.
fn fresh_ends(seen: &HashMap<u32, (SeenEnd, Instant)>, now: Instant) -> Vec<SeenEnd> {
    seen.values()
        .filter(|&&(_, at)| now.saturating_duration_since(at) < SEEN_TTL)
        .map(|&(end, _)| end)
        .collect()
}

/// The end of `partition` in `seen` within [`SEEN_TTL`] before `now`, and when it expires.
fn fresh_end(
    seen: &HashMap<u32, (SeenEnd, Instant)>,
    partition: u32,
    now: Instant,
) -> Option<(SeenEnd, Instant)> {
    let &(end, at) = seen.get(&partition)?;
    let expires = at + SEEN_TTL;
    (now < expires).then_some((end, expires))
}

/// A Fetch that waits on partitions of a topic. Dropping it ends the wait. See
/// [`ProbeBoard::wait_on`].
pub struct WaitGuard {
    topic: Arc<Topic>,
    partitions: Vec<WaitFrom>,
    wake: Arc<Notify>,
}

/// What the record waits of a topic cover and saw, locked for one look. See
/// [`WaitGuard::covered`].
struct Coverage<'a> {
    covers: MutexGuard<'a, HashMap<u32, (WaitFrom, u64)>>,
    seen: MutexGuard<'a, HashMap<u32, (SeenEnd, Instant)>>,
    now: Instant,
}

impl Coverage<'_> {
    fn covers(&self, from: &WaitFrom) -> bool {
        let waited = self
            .covers
            .get(&from.partition)
            .is_some_and(|(start, _)| start.covers(from));
        waited
            || fresh_end(&self.seen, from.partition, self.now)
                .is_some_and(|(end, _)| from.behind(&end))
    }
}

impl WaitGuard {
    /// Where the Fetch waits on each partition.
    #[must_use]
    pub fn partitions(&self) -> &[WaitFrom] {
        &self.partitions
    }

    /// Whether the Fetch learns of the next record of each partition of this wait with no probe:
    /// a record wait in Iggy waits there from the offset of this wait or below, so it reads that
    /// record and wakes the Fetch with it, or a record wait saw records past the offset already,
    /// in its history. See [`TopicWatch::cover`].
    #[must_use]
    pub fn covered(&self) -> bool {
        let coverage = self.coverage(Instant::now());
        let covered = self.partitions.iter().all(|from| coverage.covers(from));
        drop(coverage);
        covered
    }

    /// [`Self::covered`] for `partition` alone. `false` for a partition that this wait does not
    /// name.
    #[must_use]
    pub fn covers(&self, partition: u32) -> bool {
        let from = self
            .partitions
            .iter()
            .find(|from| from.partition == partition);
        from.is_some_and(|from| self.coverage(Instant::now()).covers(from))
    }

    /// The ends that record waits saw on the topic (see [`ProbeBoard::seen`]), and the partitions
    /// of this wait that are not [`Self::covered`], both from one look at `now`. So an end that
    /// leaves a partition out of the second is always in the first.
    #[must_use]
    pub fn seen_and_uncovered(&self, now: Instant) -> (Vec<SeenEnd>, Vec<u32>) {
        let coverage = self.coverage(now);
        let seen = fresh_ends(&coverage.seen, now);
        let uncovered = self
            .partitions
            .iter()
            .filter(|from| !coverage.covers(from))
            .map(|from| from.partition)
            .collect();
        drop(coverage);
        (seen, uncovered)
    }

    fn coverage(&self, now: Instant) -> Coverage<'_> {
        let covers = self
            .topic
            .covers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let seen = self
            .topic
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Coverage { covers, seen, now }
    }

    /// Whether a record wait saw records of `partition` past the offset of this wait there, in its
    /// history, at `since` or later.
    #[must_use]
    pub fn records_since(&self, partition: u32, since: Instant) -> bool {
        let Some(from) = self
            .partitions
            .iter()
            .find(|from| from.partition == partition)
        else {
            return false;
        };
        let seen = self
            .topic
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let found = seen
            .get(&partition)
            .is_some_and(|&(end, at)| at >= since && from.behind(&end));
        drop(seen);
        found
    }

    /// [`ProbeBoard::seen`] of the topic of this wait, with no look-up on the board.
    #[must_use]
    pub fn seen(&self, now: Instant) -> Vec<SeenEnd> {
        self.topic.seen_ends(now)
    }

    /// When a record wait last saw a newer history of a partition than the one that the Fetch
    /// waits on there. The topic was made again, so only a probe that starts later shows it.
    #[must_use]
    pub fn replaced(&self) -> Option<Instant> {
        let seen = self
            .topic
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let newest = self
            .partitions
            .iter()
            .filter_map(|from| {
                let &(end, at) = seen.get(&from.partition)?;
                replaces(end.incarnation, from.incarnation).then_some(at)
            })
            .max();
        drop(seen);
        newest
    }

    /// Whether `snapshot` shows each newer history that [`Self::replaced`] tells of, or one after
    /// it. The Fetch then needs no later probe.
    #[must_use]
    pub fn shown_by(&self, snapshot: &Snapshot) -> bool {
        let Ok(probe) = &snapshot.probe else {
            return false;
        };
        let seen = self
            .topic
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let shown = self.partitions.iter().all(|from| {
            let newest = seen
                .get(&from.partition)
                .map_or(from.incarnation, |(end, _)| end.incarnation);
            !replaces(newest, from.incarnation)
                || probe
                    .get(from.partition)
                    .is_some_and(|shown| shown.incarnation >= newest)
        });
        drop(seen);
        shown
    }
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        let mut waits = self
            .topic
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for from in &self.partitions {
            let Some(offsets) = waits.get_mut(&from.partition) else {
                continue;
            };
            if let Some(waiters) = offsets.get_mut(&from.offset) {
                // A Fetch that moves to a new history of the partition waits in both for a moment,
                // with one wake.
                if let Some(at) = waiters.iter().position(|waiter| {
                    waiter.incarnation == from.incarnation && Arc::ptr_eq(&waiter.wake, &self.wake)
                }) {
                    let _: Waiter = waiters.swap_remove(at);
                }
                if waiters.is_empty() {
                    let _: Option<Vec<Waiter>> = offsets.remove(&from.offset);
                }
            }
            if offsets.is_empty() {
                let _: Option<PartitionWaits> = waits.remove(&from.partition);
            }
        }
    }
}

/// Where a record watch waits on the partitions of one group. See [`TopicWatch::wanted`].
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Wanted {
    /// The offset to wait from on each partition that needs a wait, in group order.
    pub starts: Vec<(u32, u64)>,
    /// Whether a Fetch waits on a partition of the group, from any offset.
    pub waited_on: bool,
    /// When the first end that keeps a Fetch out of the wait expires. Look again then.
    pub recheck_at: Option<Instant>,
}

/// The record watch of one topic. While it lives, the topic stays on the board and no other
/// watch of it starts.
pub struct TopicWatch {
    topic: Arc<Topic>,
    /// Set when [`Self::release`] gave the watch up, so the drop leaves the mark alone.
    released: AtomicBool,
}

impl TopicWatch {
    /// Where to wait on each partition of `group`, given by its floor: from the lowest offset
    /// that a Fetch reads it from, and at least from the floor in the history of that Fetch.
    ///
    /// A Fetch below an end of its own history that a wait saw within [`SEEN_TTL`] has records to
    /// read, so it needs no wait. A Fetch that waits on, for more bytes, waits again past that
    /// end. One in an older history than the end needs no wait either: it probes the topic again.
    /// An end of an older history keeps no Fetch out, as after the topic was made again.
    #[must_use]
    pub fn wanted(&self, group: &[Floor], now: Instant) -> Wanted {
        let ends: Vec<Option<(SeenEnd, Instant)>> = {
            let seen = self
                .topic
                .seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let ends = group
                .iter()
                .map(|floor| fresh_end(&seen, floor.partition, now))
                .collect();
            drop(seen);
            ends
        };
        let mut wanted = Wanted::default();
        let waits = self
            .topic
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (floor, end) in group.iter().zip(ends) {
            let Some(offsets) = waits.get(&floor.partition) else {
                continue;
            };
            wanted.waited_on = true;
            let mut start: Option<u64> = None;
            for (&offset, waiters) in offsets {
                // Each later offset starts later.
                if start.is_some_and(|start| offset >= start) {
                    break;
                }
                for waiter in waiters {
                    if let Some((seen, expires)) = end
                        && (replaces(seen.incarnation, waiter.incarnation)
                            || seen.incarnation == waiter.incarnation && offset < seen.end)
                    {
                        let recheck_at = wanted.recheck_at.map_or(expires, |at| at.min(expires));
                        wanted.recheck_at = Some(recheck_at);
                        continue;
                    }
                    let from = if floor.incarnation == waiter.incarnation {
                        offset.max(floor.offset)
                    } else {
                        offset
                    };
                    start = Some(start.map_or(from, |start| start.min(from)));
                }
            }
            if let Some(start) = start {
                wanted.starts.push((floor.partition, start));
            }
        }
        drop(waits);
        wanted
    }

    /// The partitions that Fetches wait on now, in order.
    #[must_use]
    pub fn waited_on(&self) -> Vec<u32> {
        let waits = self
            .topic
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut partitions: Vec<u32> = waits.keys().copied().collect();
        drop(waits);
        partitions.sort_unstable();
        partitions
    }

    /// Whether a Fetch waits on a partition of the topic now.
    #[must_use]
    pub fn waiting(&self) -> bool {
        self.topic.waiting()
    }

    /// Waits up to `limit` for a Fetch to wait on the topic. Whether one does.
    pub async fn until_waiting(&self, limit: Duration) -> bool {
        let mut new_waits = pin!(self.new_waits());
        let _: bool = new_waits.as_mut().enable();
        if self.waiting() {
            return true;
        }
        // A Fetch can register as the timeout expires. Check the waiters in either case.
        let _: Option<()> = timeout(limit, new_waits).await.ok();
        self.waiting()
    }

    /// Ends the next time a Fetch starts to wait below the start of the watch on a partition, as
    /// a partition that gets its first waiting Fetch. Enable it before [`Self::wanted`], or it
    /// can miss one.
    pub fn new_waits(&self) -> Notified<'_> {
        self.topic.new_waits.notified()
    }

    /// Marks each partition of `starts` as covered by a record wait in Iggy from its start, until
    /// the returned cover drops. A write through this gateway then needs no probe for a Fetch that
    /// the wait covers, since the wait reads the records of the write. See [`WaitGuard::covered`].
    ///
    /// Wakes each Fetch that the wait before it covered and this one does not, so it probes for a
    /// write that it left to that wait.
    #[must_use]
    pub fn cover(&self, starts: Vec<WaitFrom>) -> Cover {
        let id = self.topic.next_cover.fetch_add(1, Ordering::Relaxed);
        let mut covers = self
            .topic
            .covers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut replaced = Vec::new();
        for &start in &starts {
            if let Some((ended, _)) = covers.insert(start.partition, (start, id))
                && ended != start
            {
                replaced.push((ended, Some(start)));
            }
        }
        drop(covers);
        self.topic.wake_uncovered(&replaced);
        Cover {
            topic: Arc::clone(&self.topic),
            id,
            starts,
        }
    }

    /// Offers each page in `pages` to the inbox of each Fetch that waits on its partition, in the
    /// same history, from an offset below the end of the page, so it serves the records with no
    /// poll. Its mailbox keeps the page when it holds the offset that the Fetch reads from, or the
    /// end of the run of pages that it keeps, as for a Fetch that has yet to wait past its first
    /// page. See [`Mailbox::offer`]. Call it before [`Self::observe`] wakes them.
    pub fn deliver(&self, pages: &[WaitPage]) {
        if pages.is_empty() {
            return;
        }
        let waits = self
            .topic
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for page in pages.iter().filter(|page| page.first < page.next()) {
            let Some(offsets) = waits.get(&page.partition()) else {
                continue;
            };
            let inboxes = offsets
                .range(..page.next())
                .flat_map(|(_, waiters)| waiters)
                .filter(|waiter| waiter.incarnation == page.incarnation())
                .filter_map(|waiter| waiter.inbox.as_ref());
            for inbox in inboxes {
                inbox.mailbox.offer(inbox.slot, page);
            }
        }
        drop(waits);
    }

    /// Marks the end of each partition in `ends`, which a record wait saw, and wakes the Fetches
    /// that wait on one of those partitions from an offset below its end, in the same history, or
    /// in an older one. See [`WaitGuard::replaced`].
    ///
    /// Returns the partitions on which a Fetch waits in a newer history. The node that served the
    /// record wait does not know yet that the topic was made again, so the same wait would read the
    /// same records again.
    ///
    /// Within one history an end never goes back. An end of another history replaces it.
    pub fn observe(&self, ends: &[SeenEnd]) -> Vec<u32> {
        if ends.is_empty() {
            return Vec::new();
        }
        let now = Instant::now();
        {
            let mut seen = self
                .topic
                .seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            seen.retain(|_, &mut (_, at)| now.saturating_duration_since(at) < SEEN_TTL);
            for &end in ends {
                match seen.entry(end.partition) {
                    Entry::Vacant(vacant) => {
                        let _: &mut (SeenEnd, Instant) = vacant.insert((end, now));
                    }
                    Entry::Occupied(mut occupied) => {
                        let (mark, at) = occupied.get_mut();
                        if mark.incarnation == end.incarnation && mark.end > end.end {
                            mark.record_size = end.record_size;
                        } else {
                            *mark = end;
                        }
                        *at = now;
                    }
                }
            }
            drop(seen);
        }
        let waits = self
            .topic
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut outdated = Vec::new();
        for end in ends {
            let Some(offsets) = waits.get(&end.partition) else {
                continue;
            };
            let mut newer = false;
            for (&offset, waiters) in offsets {
                for waiter in waiters {
                    let behind = waiter.incarnation == end.incarnation && offset < end.end;
                    if behind || replaces(end.incarnation, waiter.incarnation) {
                        waiter.wake.notify_one();
                    }
                    newer |= replaces(waiter.incarnation, end.incarnation);
                }
            }
            if newer {
                outdated.push(end.partition);
            }
        }
        drop(waits);
        outdated
    }

    /// Ends the watch, unless a Fetch waits on the topic and no new watch started. Whether it
    /// ended. A Fetch registers its wait before it starts a watch, so each one that waits finds
    /// a watch, this one or a new one.
    #[must_use]
    pub fn release(&self) -> bool {
        self.topic.watched.store(false, Ordering::SeqCst);
        if self.topic.waiting() && !self.topic.watched.swap(true, Ordering::SeqCst) {
            return false;
        }
        self.released.store(true, Ordering::SeqCst);
        true
    }
}

/// The partitions that one record wait in Iggy covers, until it drops. See [`TopicWatch::cover`].
pub struct Cover {
    topic: Arc<Topic>,
    id: u64,
    starts: Vec<WaitFrom>,
}

impl Drop for Cover {
    /// Wakes each Fetch that the wait covered on a partition that no newer wait covers, so it
    /// probes for a write that it left to the wait. See [`WaitGuard::covered`].
    fn drop(&mut self) {
        let mut covers = self
            .topic
            .covers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut ended = Vec::new();
        for &start in &self.starts {
            // Unless a newer wait of the partition covers it now.
            if let Entry::Occupied(cover) = covers.entry(start.partition)
                && cover.get().1 == self.id
            {
                let _: (WaitFrom, u64) = cover.remove();
                ended.push((start, None));
            }
        }
        drop(covers);
        self.topic.wake_uncovered(&ended);
    }
}

impl Drop for TopicWatch {
    fn drop(&mut self) {
        // A watch that ends without `release`, as when its task stops, frees its mark too.
        if !self.released.load(Ordering::SeqCst) {
            self.topic.watched.store(false, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code discards the results that it does not assert on and reuses names from one \
              step to the next"
)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::sync::Notify;
    use tokio::time::sleep;

    use super::*;
    use crate::bridge::iggy_bridge::{PartitionProbe, test_pages};

    /// A load that counts itself and ends when `release` says so.
    fn gated(
        loads: &Arc<AtomicUsize>,
        release: &Arc<Notify>,
    ) -> impl FnOnce() -> std::pin::Pin<Box<dyn Future<Output = TopicProbed> + Send>> {
        let (loads, release) = (Arc::clone(loads), Arc::clone(release));
        move || {
            loads.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                release.notified().await;
                Ok(Arc::new(TopicProbe::default()))
            })
        }
    }

    fn later(duration: Duration) -> Instant {
        Instant::now() + duration
    }

    /// A load that ends at once.
    fn done() -> std::future::Ready<TopicProbed> {
        std::future::ready(Ok(Arc::new(TopicProbe::default())))
    }

    fn names(board: &ProbeBoard) -> Vec<String> {
        let mut names: Vec<String> = board
            .topics
            .lock()
            .unwrap()
            .by_name
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn given_two_fetches_when_both_want_a_new_probe_should_share_one_load() {
        let board = ProbeBoard::default();
        let (loads, release) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
        let (since, deadline) = (Instant::now(), later(Duration::from_secs(5)));

        let (first, second, ()) = tokio::join!(
            board.probe("a", since, deadline, gated(&loads, &release)),
            board.probe("a", since, deadline, gated(&loads, &release)),
            async {
                sleep(Duration::from_millis(20)).await;
                release.notify_one();
            },
        );
        assert!(Arc::ptr_eq(&first.unwrap(), &second.unwrap()));
        assert_eq!(loads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn given_a_probe_when_a_newer_one_is_wanted_should_load_again() {
        let board = ProbeBoard::default();
        let (loads, release) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
        let deadline = later(Duration::from_secs(5));
        let probe = |since| {
            release.notify_one();
            board.probe("a", since, deadline, gated(&loads, &release))
        };

        let first = probe(Instant::now()).await.unwrap();
        let again = probe(first.started).await.unwrap();
        assert!(Arc::ptr_eq(&first, &again), "new enough");
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        sleep(Duration::from_millis(1)).await;
        let newer = probe(Instant::now()).await.unwrap();
        assert!(newer.started > first.started);
        assert_eq!(loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn given_a_load_that_hangs_when_the_deadline_passes_should_give_up() {
        let board = ProbeBoard::default();
        let deadline = later(Duration::from_millis(20));
        let hangs = || std::future::pending::<TopicProbed>();
        assert!(
            board
                .probe("a", Instant::now(), deadline, hangs)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn given_old_probes_when_the_board_sweeps_should_keep_only_topics_in_use() {
        let board = ProbeBoard::default();
        let deadline = later(Duration::from_secs(5));
        for name in ["a", "b"] {
            board
                .probe(name, Instant::now(), deadline, done)
                .await
                .unwrap();
        }
        let in_use = board.topic("b");
        board.topics.lock().unwrap().sweep(later(PROBE_INTERVAL));
        assert_eq!(names(&board), vec!["b"]);
        drop(in_use);
    }

    #[tokio::test]
    async fn given_a_waiting_fetch_when_the_board_sweeps_should_keep_its_topic_so_a_write_wakes_it()
    {
        let board = ProbeBoard::default();
        let deadline = later(Duration::from_secs(5));
        board
            .probe("a", Instant::now(), deadline, done)
            .await
            .unwrap();
        let mut writes = board.writes("a");
        board.topics.lock().unwrap().sweep(later(PROBE_INTERVAL));
        assert_eq!(names(&board), vec!["a"], "a watched topic stays");

        board.wrote("a");
        tokio::time::timeout(Duration::from_secs(1), writes.changed())
            .await
            .expect("the write wakes the wait")
            .expect("the sender is still on the board");
    }

    #[tokio::test]
    async fn given_a_refresh_that_fails_when_a_good_probe_came_before_should_keep_it() {
        let board = ProbeBoard::default();
        let deadline = later(Duration::from_secs(5));
        let fails = || std::future::ready::<TopicProbed>(Err(6));
        let first = board
            .probe("a", Instant::now(), deadline, done)
            .await
            .unwrap();
        let good = first.good().expect("the first probe succeeded");
        assert_eq!(good.started, first.started);

        for _ in 0..2 {
            sleep(Duration::from_millis(1)).await;
            let failed = board
                .probe("a", Instant::now(), deadline, fails)
                .await
                .unwrap();
            assert_eq!(failed.probe, Err(6));
            let kept = failed.good().expect("the last good probe");
            assert!(
                Arc::ptr_eq(&kept.probe, &good.probe),
                "kept through each failure"
            );
            assert_eq!(kept.started, first.started, "with the time it started");
        }

        sleep(Duration::from_millis(1)).await;
        let recovered = board
            .probe("a", Instant::now(), deadline, done)
            .await
            .unwrap();
        assert!(recovered.last_good.is_none(), "a success needs no fallback");
    }

    #[tokio::test]
    async fn given_many_new_names_when_their_probes_age_should_forget_them() {
        let board = ProbeBoard::default();
        let deadline = later(Duration::from_secs(5));
        for index in 0..MIN_SWEEP {
            let name = format!("t{index}");
            board
                .probe(&name, Instant::now(), deadline, done)
                .await
                .unwrap();
        }
        sleep(PROBE_INTERVAL * 2).await;
        board
            .probe("new", Instant::now(), deadline, done)
            .await
            .unwrap();
        assert_eq!(names(&board), vec!["new"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn given_waiters_for_a_newer_probe_when_a_refresh_ends_should_start_the_next_one() {
        let board = Arc::new(ProbeBoard::default());
        let (loads, release) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
        let running = tokio::spawn({
            let (board, loads, release) =
                (Arc::clone(&board), Arc::clone(&loads), Arc::clone(&release));
            let deadline = later(Duration::from_secs(5));
            async move {
                let load = gated(&loads, &release);
                board.probe("a", Instant::now(), deadline, load).await
            }
        });
        while loads.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(1)).await;
        }
        // The running refresh started before `since`, so its probe is too old for the waiters.
        sleep(Duration::from_millis(20)).await;
        let since = Instant::now();
        let waiters: Vec<_> = (0..4)
            .map(|_| {
                let board = Arc::clone(&board);
                let deadline = later(Duration::from_secs(1));
                tokio::spawn(async move { board.probe("a", since, deadline, done).await })
            })
            .collect();
        sleep(Duration::from_millis(20)).await;
        release.notify_one();
        assert!(running.await.unwrap().is_some());
        for waiter in waiters {
            let snapshot = waiter
                .await
                .unwrap()
                .expect("a newer probe before the deadline");
            assert!(snapshot.started >= since);
        }
    }

    /// Starts a watch of `topic` and hands it to the test.
    async fn watch_of(board: &ProbeBoard, topic: &str) -> TopicWatch {
        let (handed, watch) = tokio::sync::oneshot::channel();
        let started = board.watch(topic, move |watch| {
            Some(async move {
                let _ = handed.send(watch);
            })
        });
        assert!(started);
        watch.await.expect("the watch starts")
    }

    /// A Fetch's wake.
    fn wake() -> Arc<Notify> {
        Arc::new(Notify::new())
    }

    /// A Fetch that waits on `partition` from `offset`, in history 1.
    fn from(partition: u32, offset: u64) -> WaitFrom {
        WaitFrom {
            partition,
            offset,
            incarnation: 1,
        }
    }

    /// The floor of `partition` at `offset`, in history 1.
    fn floor(partition: u32, offset: u64) -> Floor {
        Floor {
            partition,
            offset,
            incarnation: 1,
        }
    }

    fn seen(partition: u32, end: u64) -> SeenEnd {
        SeenEnd {
            partition,
            end,
            incarnation: 1,
            record_size: 10,
        }
    }

    /// Whether `wake` was notified, without waiting.
    fn woken(wake: &Notify) -> bool {
        let notified = pin!(wake.notified());
        futures::FutureExt::now_or_never(notified).is_some()
    }

    #[tokio::test]
    async fn given_a_watch_when_it_ends_while_a_fetch_waits_should_keep_running() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        // A Fetch that waits now finds the watch running and starts none.
        let wait = board.wait_on("a", vec![from(0, 5)], &wake(), None);
        let started = AtomicUsize::new(0);
        let running = board.watch("a", |_| {
            started.fetch_add(1, Ordering::SeqCst);
            Some(async {})
        });
        assert!(running);
        assert_eq!(started.load(Ordering::SeqCst), 0, "one watch at a time");

        assert!(!watch.release(), "the waiting Fetch keeps it");
        assert!(board.watching("a"));
        drop(wait);
        assert!(watch.release(), "no Fetch waits any more");
        assert!(!board.watching("a"));
        drop(watch);
        assert!(
            !board.watching("a"),
            "a released watch leaves the mark alone"
        );
    }

    #[tokio::test]
    async fn given_a_declined_watch_should_free_its_mark() {
        let board = ProbeBoard::default();
        let running = board.watch("a", |_| None::<std::future::Ready<()>>);
        assert!(!running);
        assert!(!board.watching("a"));
        let started = board.watch("a", |watch| {
            Some(async move {
                let _watch = watch;
                std::future::pending::<()>().await;
            })
        });
        assert!(started);
        assert!(board.watching("a"));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_watch_when_a_fetch_starts_to_wait_should_see_it() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        assert!(
            !watch.until_waiting(Duration::from_secs(1)).await,
            "none waits"
        );

        let (seen, _wait) = tokio::join!(watch.until_waiting(Duration::from_secs(60)), async {
            sleep(Duration::from_millis(10)).await;
            board.wait_on("a", vec![from(0, 0)], &wake(), None)
        });
        assert!(seen);
        assert!(watch.waiting());
    }

    #[tokio::test]
    async fn given_fetches_that_wait_should_wait_from_the_lowest_offset_of_each_partition() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let now = Instant::now();
        let first = board.wait_on("a", vec![from(0, 7), from(1, 3)], &wake(), None);
        let second = board.wait_on("a", vec![from(0, 5)], &wake(), None);
        let wanted = watch.wanted(&[floor(0, 0), floor(1, 4), floor(2, 0)], now);
        assert_eq!(
            wanted.starts,
            vec![(0, 5), (1, 4)],
            "at least from the floor"
        );
        assert!(wanted.waited_on);
        assert_eq!(watch.waited_on(), vec![0, 1]);

        drop(second);
        assert_eq!(watch.wanted(&[floor(0, 0)], now).starts, vec![(0, 7)]);
        drop(first);
        assert_eq!(
            watch.wanted(&[floor(0, 0), floor(1, 0)], now),
            Wanted::default()
        );
        assert!(!watch.waiting());
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_fetch_below_a_seen_end_should_leave_it_out_until_the_end_expires() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let reading = board.wait_on("a", vec![from(0, 5)], &wake(), None);
        let _: Vec<u32> = watch.observe(&[seen(0, 9)]);
        let now = Instant::now();
        let wanted = watch.wanted(&[floor(0, 0)], now);
        assert_eq!(wanted.starts, Vec::new(), "it has records to read");
        assert!(wanted.waited_on);
        assert_eq!(wanted.recheck_at, Some(now + SEEN_TTL));

        let waits_on = board.wait_on("a", vec![from(0, 9)], &wake(), None);
        assert_eq!(watch.wanted(&[floor(0, 0)], now).starts, vec![(0, 9)]);
        drop(waits_on);
        let later = now + SEEN_TTL;
        assert_eq!(watch.wanted(&[floor(0, 0)], later).starts, vec![(0, 5)]);
        drop(reading);
    }

    #[tokio::test]
    async fn given_a_fetch_that_waits_below_the_watch_should_signal_a_new_wait() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let new_waits = |offset| {
            let mut new_waits = Box::pin(watch.new_waits());
            new_waits.as_mut().enable();
            let wait = board.wait_on("a", vec![from(0, offset)], &wake(), None);
            (futures::FutureExt::now_or_never(new_waits).is_some(), wait)
        };
        let (first, _first) = new_waits(5);
        assert!(first, "the first Fetch of a partition");
        let (higher, _higher) = new_waits(8);
        assert!(!higher, "the watch waits from 5 already");
        let (lower, _lower) = new_waits(3);
        assert!(lower);
        let _: Vec<u32> = watch.observe(&[seen(0, 20)]);
        let (reading, _reading) = new_waits(10);
        assert!(!reading, "below the end, it has records to read");
        let (past, _past) = new_waits(20);
        assert!(past, "past the end, it waits for a record");
    }

    #[tokio::test(start_paused = true)]
    async fn given_ends_that_a_record_wait_saw_should_wake_only_the_fetches_below_them() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let (behind, caught_up, other) = (wake(), wake(), wake());
        let _behind = board.wait_on("a", vec![from(0, 5)], &behind, None);
        let _caught_up = board.wait_on("a", vec![from(0, 9)], &caught_up, None);
        let _other = board.wait_on("a", vec![from(1, 0)], &other, None);

        let _: Vec<u32> = watch.observe(&[seen(0, 9)]);
        assert!(woken(&behind));
        assert!(!woken(&caught_up), "no record past its offset");
        assert!(!woken(&other), "no record on its partition");
        let now = Instant::now();
        assert_eq!(board.seen("a", now), vec![seen(0, 9)]);

        sleep(Duration::from_millis(10)).await;
        let _: Vec<u32> = watch.observe(&[seen(0, 8)]);
        let later = Instant::now();
        assert_eq!(
            board.seen("a", later),
            vec![seen(0, 9)],
            "an end never goes back"
        );
        assert_eq!(board.seen("a", later + SEEN_TTL), Vec::new());
    }

    /// The mailbox of a Fetch that reads each of `reads`, a partition of the topic in slot 0 and
    /// an offset, with no bound on bytes.
    fn mailbox(reads: &[(u32, u64)]) -> Arc<Mailbox> {
        let reads = reads
            .iter()
            .map(|&(partition, offset)| ((0, partition), offset, usize::MAX));
        Arc::new(Mailbox::new(usize::MAX, usize::MAX, reads))
    }

    /// The partition, offset and end of each run that `mailbox` holds.
    fn runs_of(mailbox: &Mailbox) -> Vec<(u32, u64, u64)> {
        let mut runs: Vec<(u32, u64, u64)> = mailbox
            .take()
            .into_iter()
            .map(|((_, partition), run)| (partition, run.offset(), run.end()))
            .collect();
        runs.sort_unstable();
        runs
    }

    /// A Fetch that waits on `partitions` of `topic`, whose records go to `mailbox`.
    fn wait_with(
        board: &ProbeBoard,
        topic: &str,
        partitions: Vec<WaitFrom>,
        mailbox: &Arc<Mailbox>,
    ) -> WaitGuard {
        let inbox = Inbox::new(Arc::clone(mailbox), 0);
        board.wait_on(topic, partitions, &wake(), Some(&inbox))
    }

    #[tokio::test]
    async fn given_a_page_that_a_record_wait_read_should_hand_it_only_to_the_fetches_inside_it() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let at_start = mailbox(&[(0, 5)]);
        let inside = mailbox(&[(0, 6), (1, 0)]);
        let below = mailbox(&[(0, 4)]);
        let past = mailbox(&[(0, 7)]);
        let recreated = mailbox(&[(0, 5)]);
        let other_history = WaitFrom {
            incarnation: 2,
            ..from(0, 5)
        };
        let _waits = [
            wait_with(&board, "a", vec![from(0, 5)], &at_start),
            wait_with(&board, "a", vec![from(0, 6), from(1, 0)], &inside),
            wait_with(&board, "a", vec![from(0, 4)], &below),
            wait_with(&board, "a", vec![from(0, 7)], &past),
            wait_with(&board, "a", vec![other_history], &recreated),
        ];

        watch.deliver(&[test_pages::page(0, 1, 5, &[b"x", b"y"])]);

        assert_eq!(runs_of(&at_start), vec![(0, 5, 7)]);
        assert_eq!(
            runs_of(&inside),
            vec![(0, 6, 7)],
            "only its partition 0 has a page"
        );
        assert_eq!(
            runs_of(&below),
            Vec::new(),
            "records below the page wait for a poll"
        );
        assert_eq!(
            runs_of(&past),
            Vec::new(),
            "no record of the page at its offset"
        );
        assert_eq!(
            runs_of(&recreated),
            Vec::new(),
            "the page is of another history"
        );
    }

    #[tokio::test]
    async fn given_pages_that_follow_each_other_should_keep_them_as_one_run() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let records = mailbox(&[(0, 5)]);
        let first = wait_with(&board, "a", vec![from(0, 5)], &records);
        watch.deliver(&[test_pages::page(0, 1, 5, &[b"x"])]);
        // Short of min_bytes, the Fetch waits on past the record that it holds.
        let _next = wait_with(&board, "a", vec![from(0, 6)], &records);
        drop(first);
        watch.deliver(&[test_pages::page(0, 1, 6, &[b"y", b"z"])]);

        let runs = records.take();
        let run = &runs[&(0, 0)];
        assert_eq!((run.offset(), run.end(), run.pages().len()), (5, 8, 2));
    }

    #[tokio::test]
    async fn given_a_fetch_that_has_yet_to_wait_past_its_first_page_should_still_get_the_next() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let ahead = mailbox(&[(0, 0)]);
        let behind = mailbox(&[(0, 0)]);
        let first_ahead = wait_with(&board, "a", vec![from(0, 0)], &ahead);
        let _behind = wait_with(&board, "a", vec![from(0, 0)], &behind);
        watch.deliver(&[test_pages::page(0, 1, 0, &[b"x"])]);
        // One Fetch waits on past its page, and the other has yet to.
        let _ahead = wait_with(&board, "a", vec![from(0, 1)], &ahead);
        drop(first_ahead);
        watch.deliver(&[test_pages::page(0, 1, 1, &[b"y"])]);

        assert_eq!(runs_of(&ahead), vec![(0, 0, 2)]);
        assert_eq!(
            runs_of(&behind),
            vec![(0, 0, 2)],
            "its run ends where the page starts"
        );
    }

    #[test]
    fn given_pages_of_a_partition_should_keep_only_those_that_extend_its_run() {
        let records = mailbox(&[(0, 5)]);
        records.offer(0, &test_pages::page(0, 1, 6, &[b"late"]));
        records.offer(0, &test_pages::page(0, 1, 5, &[b"x"]));
        records.offer(0, &test_pages::page(0, 2, 6, &[b"recreated"]));
        records.offer(0, &test_pages::page(0, 1, 9, &[b"gap"]));
        records.offer(1, &test_pages::page(0, 1, 6, &[b"other topic"]));
        records.offer(0, &test_pages::page(0, 1, 6, &[b"y", b"z"]));

        let runs = records.take();
        assert_eq!(runs.len(), 1);
        let run = &runs[&(0, 0)];
        assert_eq!((run.offset(), run.end(), run.pages().len()), (5, 8, 2));
        assert_eq!(run.incarnation(), 1);
        assert_eq!(
            run.stored(),
            run.pages().iter().map(WaitPage::bytes).sum::<usize>()
        );
    }

    #[test]
    fn given_pages_past_what_the_fetch_may_serve_should_leave_them_to_its_polls() {
        let large = vec![7; 1000];
        let page =
            |partition, offset, payload: &[u8]| test_pages::page(partition, 1, offset, &[payload]);
        let one = page(0, 0, &large).bytes();
        let reads = [
            ((0, 0), 0, usize::MAX),
            ((0, 1), 0, usize::MAX),
            ((0, 2), 0, 1),
        ];
        let records = Mailbox::new(one + one / 2, usize::MAX, reads);
        records.offer(0, &page(0, 0, &large));
        records.offer(0, &page(1, 0, &large));
        records.offer(0, &page(2, 0, b"small"));
        records.offer(0, &page(2, 1, b"next"));

        let runs = records.take();
        let mut kept: Vec<(u32, usize)> = runs
            .iter()
            .map(|(&(_, partition), run)| (partition, run.pages().len()))
            .collect();
        kept.sort_unstable();
        assert_eq!(
            kept,
            vec![(0, 1), (2, 1)],
            "partition 1 passes the size of the response, and partition 2 its own budget"
        );

        let tiny = Mailbox::new(10, usize::MAX, [((0, 0), 0, usize::MAX)]);
        tiny.offer(0, &page(0, 0, &large));
        assert_eq!(tiny.take().len(), 1, "the first page, whatever its size");
    }

    #[tokio::test]
    async fn given_records_seen_past_one_partition_should_not_cover_another_without_a_wait() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let both = board.wait_on("a", vec![from(0, 5), from(1, 5)], &wake(), None);
        let _: Vec<u32> = watch.observe(&[seen(0, 9)]);
        assert!(
            !both.covered(),
            "a write to partition 1 still needs a probe"
        );

        let _cover = watch.cover(vec![from(1, 5)]);
        assert!(both.covered(), "records past partition 0, and a wait on 1");
    }

    #[tokio::test(start_paused = true)]
    async fn given_records_seen_at_some_time_should_tell_them_from_older_ones() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let wait = board.wait_on("a", vec![from(0, 5)], &wake(), None);
        let _: Vec<u32> = watch.observe(&[seen(0, 9)]);
        let after = Instant::now() + Duration::from_millis(1);
        assert!(wait.records_since(0, Instant::now()));
        assert!(!wait.records_since(0, after), "they came before");

        sleep(Duration::from_millis(1)).await;
        let _: Vec<u32> = watch.observe(&[seen(0, 10)]);
        assert!(wait.records_since(0, after));
        let past = board.wait_on("a", vec![from(0, 10)], &wake(), None);
        assert!(!past.records_since(0, after), "none past its offset");
    }

    #[tokio::test]
    async fn given_a_record_wait_that_ends_should_wake_the_fetches_that_it_alone_covered() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let (covered, below) = (wake(), wake());
        let _covered = board.wait_on("a", vec![from(0, 5)], &covered, None);
        let _below = board.wait_on("a", vec![from(0, 4)], &below, None);

        let cover = watch.cover(vec![from(0, 5)]);
        let newer = watch.cover(vec![from(0, 5)]);
        drop(cover);
        assert!(!woken(&covered), "a newer wait covers it still");
        drop(newer);
        assert!(woken(&covered), "it probes for a write left to the wait");
        assert!(!woken(&below), "the wait never covered it");
    }

    #[tokio::test]
    async fn given_a_record_wait_in_flight_should_cover_only_the_fetches_at_or_past_its_start() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let at_start = board.wait_on("a", vec![from(0, 5)], &wake(), None);
        let past = board.wait_on("a", vec![from(0, 9)], &wake(), None);
        let below = board.wait_on("a", vec![from(0, 4)], &wake(), None);
        let two = board.wait_on("a", vec![from(0, 6), from(1, 0)], &wake(), None);
        assert!(!at_start.covered(), "no wait in flight");

        let cover = watch.cover(vec![from(0, 5)]);
        assert!(at_start.covered());
        assert!(past.covered());
        assert!(!below.covered(), "the wait reads nothing below its start");
        assert!(!two.covered(), "no wait on partition 1");

        let newer = watch.cover(vec![from(0, 3)]);
        drop(cover);
        assert!(
            below.covered(),
            "the end of the older wait leaves the newer one"
        );
        drop(newer);
        assert!(!at_start.covered(), "the last wait ended");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_fetch_of_a_new_history_should_wait_past_no_end_or_floor_of_the_old_one() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let _: Vec<u32> = watch.observe(&[seen(0, 50)]);
        let (old, new) = (wake(), wake());
        let _old = board.wait_on("a", vec![from(0, 10)], &old, None);

        let mut new_waits = Box::pin(watch.new_waits());
        new_waits.as_mut().enable();
        let recreated = WaitFrom {
            incarnation: 2,
            ..from(0, 0)
        };
        let _new = board.wait_on("a", vec![recreated], &new, None);
        assert!(
            futures::FutureExt::now_or_never(new_waits).is_some(),
            "a new wait at once"
        );
        let wanted = watch.wanted(&[floor(0, 30)], Instant::now());
        assert_eq!(
            wanted.starts,
            vec![(0, 0)],
            "the old end and floor keep it out of nothing"
        );

        let _: Vec<u32> = watch.observe(&[seen(0, 60)]);
        assert!(woken(&old));
        assert!(
            !woken(&new),
            "a record of the old history wakes no Fetch of the new one"
        );
    }

    #[tokio::test]
    async fn given_a_fetch_that_moves_to_a_new_history_should_keep_its_wait_there() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let other = board.wait_on("a", vec![from(0, 0)], &wake(), None);
        let moves = wake();
        let old = board.wait_on("a", vec![from(0, 0)], &moves, None);
        let recreated = WaitFrom {
            incarnation: 2,
            ..from(0, 0)
        };
        let _new = board.wait_on("a", vec![recreated], &moves, None);
        // The end of the first wait puts the newest one in its place, before the old one.
        drop(other);
        drop(old);

        let _: Vec<u32> = watch.observe(&[SeenEnd {
            incarnation: 2,
            ..seen(0, 1)
        }]);
        assert!(woken(&moves), "it waits on in the new history");
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_end_of_a_new_history_should_wake_each_fetch_of_the_old_one_to_probe() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let (old, past, new) = (wake(), wake(), wake());
        let on_old = board.wait_on("a", vec![from(0, 5)], &old, None);
        let past_the_end = board.wait_on("a", vec![from(0, 90)], &past, None);
        let recreated = WaitFrom {
            incarnation: 2,
            ..from(0, 3)
        };
        let on_new = board.wait_on("a", vec![recreated], &new, None);
        let _: Vec<u32> = watch.observe(&[seen(0, 4)]);
        assert_eq!(on_old.replaced(), None, "an end of its own history");

        sleep(Duration::from_millis(10)).await;
        let end = SeenEnd {
            incarnation: 2,
            ..seen(0, 3)
        };
        assert_eq!(watch.observe(&[end]), Vec::<u32>::new());
        let now = Instant::now();
        assert!(woken(&old));
        assert!(woken(&past), "whatever its offset");
        assert!(!woken(&new), "no record past its offset");
        assert_eq!(on_old.replaced(), Some(now));
        assert_eq!(past_the_end.replaced(), Some(now));
        assert_eq!(on_new.replaced(), None);
        assert_eq!(watch.wanted(&[floor(0, 0)], now).starts, vec![(0, 3)]);
        drop(on_new);
        assert_eq!(
            watch.wanted(&[floor(0, 0)], now),
            Wanted {
                starts: Vec::new(),
                waited_on: true,
                recheck_at: Some(now + SEEN_TTL),
            },
            "the Fetches of the old history probe, so they need no wait"
        );
    }

    #[tokio::test]
    async fn given_a_topic_made_again_when_a_probe_shows_it_should_need_no_later_probe() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let wait = board.wait_on("a", vec![from(0, 5), from(1, 5)], &wake(), None);
        // The record wait saw nothing of partition 1.
        let end = SeenEnd {
            incarnation: 3,
            ..seen(0, 1)
        };
        let _: Vec<u32> = watch.observe(&[end]);
        let probed = |incarnation: u64| {
            let partition = PartitionProbe {
                high_watermark: 0,
                average_size: 0,
                messages_count: 0,
                incarnation,
            };
            Arc::new([(0, partition), (1, partition)].into_iter().collect())
        };
        let started = Instant::now();
        let shows = |probe: TopicProbed, last_good: Option<Good>| {
            wait.shown_by(&Snapshot {
                started,
                probe,
                last_good,
            })
        };
        assert!(!shows(Ok(probed(1)), None));
        assert!(!shows(Ok(probed(2)), None), "made again since");
        assert!(shows(Ok(probed(3)), None));
        assert!(shows(Ok(probed(4)), None), "made again once more");
        let last_good = Good {
            started,
            probe: probed(3),
        };
        assert!(
            !shows(Err(3), Some(last_good)),
            "the newest probe failed, so the topic can be gone"
        );
    }

    #[tokio::test]
    async fn given_records_of_an_old_history_should_be_outdated_once_a_fetch_waits_on_a_new_one() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let recreated = WaitFrom {
            incarnation: 2,
            ..from(0, 0)
        };
        let _old = board.wait_on("a", vec![from(0, 9)], &wake(), None);
        assert_eq!(watch.observe(&[seen(0, 9)]), Vec::<u32>::new());
        let _new = board.wait_on("a", vec![recreated], &wake(), None);
        assert_eq!(
            watch.observe(&[seen(0, 9), seen(1, 9)]),
            vec![0],
            "the same wait reads the same records for it again, and no Fetch waits on partition 1"
        );
    }

    #[tokio::test]
    async fn given_a_wait_in_place_of_another_should_wake_the_fetches_that_only_the_old_one_covered()
     {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let (below, past, new) = (wake(), wake(), wake());
        let _below = board.wait_on("a", vec![from(0, 5)], &below, None);
        let _past = board.wait_on("a", vec![from(0, 7)], &past, None);
        let recreated = WaitFrom {
            incarnation: 2,
            ..from(0, 7)
        };
        let _new = board.wait_on("a", vec![recreated], &new, None);

        let first = watch.cover(vec![from(0, 5)]);
        let higher = watch.cover(vec![from(0, 7)]);
        drop(first);
        assert!(woken(&below), "the new wait starts past its offset");
        assert!(!woken(&past));
        let _of_the_new_history = watch.cover(vec![recreated]);
        drop(higher);
        assert!(woken(&past), "the new wait reads another history");
        assert!(!woken(&below), "no wait covered it any more");
        assert!(!woken(&new));
    }

    #[tokio::test]
    async fn given_a_record_wait_that_reads_another_history_should_not_cover_a_fetch() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let old = board.wait_on("a", vec![from(0, 5)], &wake(), None);
        let recreated = |incarnation| WaitFrom {
            incarnation,
            ..from(0, 0)
        };
        let new = board.wait_on("a", vec![recreated(2)], &wake(), None);

        let unknown = watch.cover(vec![recreated(0)]);
        assert!(old.covered(), "no answer told its history yet");
        assert!(new.covered());
        let _cover = watch.cover(vec![recreated(2)]);
        drop(unknown);
        assert!(!old.covered(), "it reads no record of the old history");
        assert!(new.covered());
    }

    #[tokio::test]
    async fn given_an_end_of_another_history_should_replace_the_old_one() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let _: Vec<u32> = watch.observe(&[seen(0, 90)]);
        let recreated = SeenEnd {
            incarnation: 2,
            ..seen(0, 3)
        };
        let _: Vec<u32> = watch.observe(&[recreated]);
        assert_eq!(board.seen("a", Instant::now()), vec![recreated]);
    }

    #[tokio::test]
    async fn given_a_probe_when_asked_for_the_newest_should_return_it_without_a_load() {
        let board = ProbeBoard::default();
        assert!(board.newest("a").is_none(), "nothing loads here");
        assert!(names(&board).is_empty(), "and no topic joins the board");
        let since = Instant::now();
        board
            .probe("a", since, later(Duration::from_secs(1)), done)
            .await
            .expect("the load ends at once");
        let newest = board.newest("a").expect("the probe is on the board");
        assert!(newest.started >= since);
    }
}
