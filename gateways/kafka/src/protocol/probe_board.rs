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
use std::sync::{Arc, Mutex, PoisonError};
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

/// Where a Fetch waits on one partition. See [`ProbeBoard::wait_on`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitFrom {
    pub partition: u32,
    /// The offset that the Fetch reads from.
    pub offset: u64,
    /// The history of the partition in the probe of the Fetch. See
    /// [`SeenEnd::incarnation`].
    pub incarnation: u64,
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
    pages: Arc<Pages>,
}

/// The records that record waits read for one registration of a Fetch, by partition. See
/// [`TopicWatch::deliver`].
type Pages = Mutex<HashMap<u32, WaitPage>>;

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
    /// Forgets each topic that no Fetch and no refresh holds, that no waiting Fetch watches for
    /// writes, and whose probe is too old to share. Any client can name topics, so the board must
    /// not keep them all.
    ///
    /// A waiting Fetch holds only its write receiver. Dropping its topic would drop the sender under
    /// it, and the next write would wake nothing. `since` is the oldest start of a new probe.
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
    /// Each waiting Fetch holds a receiver.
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
    covers: Mutex<HashMap<u32, (u64, u64)>>,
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
        let mut newest = self.newest.subscribe();
        let mut load = Some(load);
        loop {
            if let Some(snapshot) = newest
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
                tokio::spawn(async move {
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
                    topic.newest.send_replace(Some(Arc::new(Snapshot {
                        started,
                        probe,
                        last_good,
                    })));
                });
            }
            timeout_at(deadline, newest.changed()).await.ok()?.ok()?;
        }
    }

    /// The end of each partition that a record wait saw within [`SEEN_TTL`] before `now`.
    fn seen_ends(&self, now: Instant) -> Vec<SeenEnd> {
        let seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let ends = seen
            .values()
            .filter(|&&(_, at)| now.saturating_duration_since(at) < SEEN_TTL)
            .map(|&(end, _)| end)
            .collect();
        drop(seen);
        ends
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
            topic.written.send_replace(Some(Instant::now()));
        }
    }

    /// Changes on each [`Self::wrote`] for `topic` after this call, to the time of that write.
    pub fn writes(&self, topic: &str) -> watch::Receiver<Option<Instant>> {
        self.topic(topic).written.subscribe()
    }

    /// Registers a Fetch that waits on `partitions` of `topic` until the guard drops. A record
    /// watch of the topic waits from their offsets, and notifies `wake` when it sees a record
    /// past one, in the same history of the partition.
    pub fn wait_on(&self, topic: &str, partitions: Vec<WaitFrom>, wake: &Arc<Notify>) -> WaitGuard {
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
        let pages = Arc::new(Pages::default());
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
                    pages: Arc::clone(&pages),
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
            pages,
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
    pages: Arc<Pages>,
}

impl WaitGuard {
    /// Where the Fetch waits on each partition.
    #[must_use]
    pub fn partitions(&self) -> &[WaitFrom] {
        &self.partitions
    }

    /// Whether a record wait in Iggy covers each partition of this wait: it waits there from the
    /// offset of this wait or below, so it reads the next record there and wakes the Fetch with
    /// it. See [`TopicWatch::cover`].
    #[must_use]
    pub fn covered(&self) -> bool {
        let covers = self
            .topic
            .covers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let covered = self.partitions.iter().all(|from| {
            covers
                .get(&from.partition)
                .is_some_and(|&(start, _)| start <= from.offset)
        });
        drop(covers);
        covered
    }

    /// [`ProbeBoard::seen`] of the topic of this wait, with no look-up on the board.
    #[must_use]
    pub fn seen(&self, now: Instant) -> Vec<SeenEnd> {
        self.topic.seen_ends(now)
    }

    /// Whether a record wait handed this wait records that it did not take yet.
    #[must_use]
    pub fn has_pages(&self) -> bool {
        !self
            .pages
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    /// The records that record waits read for this wait so far, by partition, the newest of
    /// each. Takes them, so the next call returns only newer ones.
    #[must_use]
    pub fn take_pages(&self) -> HashMap<u32, WaitPage> {
        std::mem::take(&mut *self.pages.lock().unwrap_or_else(PoisonError::into_inner))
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
                if let Some(at) = waiters
                    .iter()
                    .position(|waiter| Arc::ptr_eq(&waiter.wake, &self.wake))
                {
                    waiters.swap_remove(at);
                }
                if waiters.is_empty() {
                    offsets.remove(&from.offset);
                }
            }
            if offsets.is_empty() {
                waits.remove(&from.partition);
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
    /// end. An end of another history keeps no Fetch out, as after the topic was made again.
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
                        && seen.incarnation == waiter.incarnation
                        && offset < seen.end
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
        new_waits.as_mut().enable();
        if self.waiting() {
            return true;
        }
        let _ = timeout(limit, new_waits).await;
        self.waiting()
    }

    /// Ends the next time a Fetch starts to wait below the start of the watch on a partition, as
    /// a partition that gets its first waiting Fetch. Enable it before [`Self::wanted`], or it
    /// can miss one.
    pub fn new_waits(&self) -> Notified<'_> {
        self.topic.new_waits.notified()
    }

    /// Marks each partition of `starts` as covered by a record wait in Iggy from its start, until
    /// the returned cover drops. A write through this gateway then wakes no Fetch that the wait
    /// covers, since the wait reads the records of the write. See [`WaitGuard::covered`].
    #[must_use]
    pub fn cover(&self, starts: &[(u32, u64)]) -> Cover {
        let id = self.topic.next_cover.fetch_add(1, Ordering::Relaxed);
        let mut covers = self
            .topic
            .covers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for &(partition, start) in starts {
            let _ = covers.insert(partition, (start, id));
        }
        drop(covers);
        Cover {
            topic: Arc::clone(&self.topic),
            id,
            partitions: starts.iter().map(|&(partition, _)| partition).collect(),
        }
    }

    /// Hands each page in `pages` to the Fetches that wait on its partition, in the same history,
    /// from an offset in the page, so they serve its records with no poll. Call it before
    /// [`Self::observe`] wakes them. A newer page of a partition replaces an older one.
    pub fn deliver(&self, pages: &[WaitPage]) {
        if pages.is_empty() {
            return;
        }
        let waits = self
            .topic
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for page in pages.iter().filter(|page| page.first < page.next) {
            let Some(offsets) = waits.get(&page.partition) else {
                continue;
            };
            let waiters = offsets
                .range(page.first..page.next)
                .flat_map(|(_, waiters)| waiters);
            for waiter in waiters.filter(|waiter| waiter.incarnation == page.incarnation) {
                let _ = waiter
                    .pages
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(page.partition, page.clone());
            }
        }
        drop(waits);
    }

    /// Marks the end of each partition in `ends`, which a record wait saw, and wakes the Fetches
    /// that wait on one of those partitions from an offset below its end, in the same history.
    ///
    /// Within one history an end never goes back. An end of another history replaces it.
    pub fn observe(&self, ends: &[SeenEnd]) {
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
                        vacant.insert((end, now));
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
        for end in ends {
            let Some(offsets) = waits.get(&end.partition) else {
                continue;
            };
            let waiters = offsets.range(..end.end).flat_map(|(_, waiters)| waiters);
            for waiter in waiters.filter(|waiter| waiter.incarnation == end.incarnation) {
                waiter.wake.notify_one();
            }
        }
        drop(waits);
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
    partitions: Vec<u32>,
}

impl Drop for Cover {
    fn drop(&mut self) {
        let mut covers = self
            .topic
            .covers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for partition in &self.partitions {
            // A newer wait of the partition covers it now.
            if covers.get(partition).is_some_and(|&(_, id)| id == self.id) {
                let _ = covers.remove(partition);
            }
        }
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
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::sync::Notify;
    use tokio::time::sleep;

    use super::*;
    use crate::bridge::iggy_bridge::test_pages;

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
        let wait = board.wait_on("a", vec![from(0, 5)], &wake());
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
            board.wait_on("a", vec![from(0, 0)], &wake())
        });
        assert!(seen);
        assert!(watch.waiting());
    }

    #[tokio::test]
    async fn given_fetches_that_wait_should_wait_from_the_lowest_offset_of_each_partition() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let now = Instant::now();
        let first = board.wait_on("a", vec![from(0, 7), from(1, 3)], &wake());
        let second = board.wait_on("a", vec![from(0, 5)], &wake());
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
        let reading = board.wait_on("a", vec![from(0, 5)], &wake());
        watch.observe(&[seen(0, 9)]);
        let now = Instant::now();
        let wanted = watch.wanted(&[floor(0, 0)], now);
        assert_eq!(wanted.starts, Vec::new(), "it has records to read");
        assert!(wanted.waited_on);
        assert_eq!(wanted.recheck_at, Some(now + SEEN_TTL));

        let waits_on = board.wait_on("a", vec![from(0, 9)], &wake());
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
            let wait = board.wait_on("a", vec![from(0, offset)], &wake());
            (futures::FutureExt::now_or_never(new_waits).is_some(), wait)
        };
        let (first, _first) = new_waits(5);
        assert!(first, "the first Fetch of a partition");
        let (higher, _higher) = new_waits(8);
        assert!(!higher, "the watch waits from 5 already");
        let (lower, _lower) = new_waits(3);
        assert!(lower);
        watch.observe(&[seen(0, 20)]);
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
        let _behind = board.wait_on("a", vec![from(0, 5)], &behind);
        let _caught_up = board.wait_on("a", vec![from(0, 9)], &caught_up);
        let _other = board.wait_on("a", vec![from(1, 0)], &other);

        watch.observe(&[seen(0, 9)]);
        assert!(woken(&behind));
        assert!(!woken(&caught_up), "no record past its offset");
        assert!(!woken(&other), "no record on its partition");
        let now = Instant::now();
        assert_eq!(board.seen("a", now), vec![seen(0, 9)]);

        sleep(Duration::from_millis(10)).await;
        watch.observe(&[seen(0, 8)]);
        let later = Instant::now();
        assert_eq!(
            board.seen("a", later),
            vec![seen(0, 9)],
            "an end never goes back"
        );
        assert_eq!(board.seen("a", later + SEEN_TTL), Vec::new());
    }

    /// The partitions and first offsets of the pages that `wait` got.
    fn pages_of(wait: &WaitGuard) -> Vec<(u32, u64)> {
        let mut pages: Vec<(u32, u64)> = wait
            .take_pages()
            .into_values()
            .map(|page| (page.partition, page.first))
            .collect();
        pages.sort_unstable();
        pages
    }

    #[tokio::test]
    async fn given_a_page_that_a_record_wait_read_should_hand_it_only_to_the_fetches_inside_it() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let at_start = board.wait_on("a", vec![from(0, 5)], &wake());
        let inside = board.wait_on("a", vec![from(0, 6), from(1, 0)], &wake());
        let below = board.wait_on("a", vec![from(0, 4)], &wake());
        let past = board.wait_on("a", vec![from(0, 7)], &wake());
        let other_history = WaitFrom {
            incarnation: 2,
            ..from(0, 5)
        };
        let recreated = board.wait_on("a", vec![other_history], &wake());

        watch.deliver(&[test_pages::page(0, 1, 5, &[b"x", b"y"])]);

        assert_eq!(pages_of(&at_start), vec![(0, 5)]);
        assert_eq!(
            pages_of(&inside),
            vec![(0, 5)],
            "only its partition 0 has a page"
        );
        assert_eq!(
            pages_of(&below),
            Vec::new(),
            "records below the page wait for a poll"
        );
        assert_eq!(
            pages_of(&past),
            Vec::new(),
            "no record of the page at its offset"
        );
        assert_eq!(
            pages_of(&recreated),
            Vec::new(),
            "the page is of another history"
        );
        assert_eq!(
            pages_of(&at_start),
            Vec::new(),
            "a take leaves nothing behind"
        );
    }

    #[tokio::test]
    async fn given_a_newer_page_of_a_partition_should_replace_the_older_one() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let wait = board.wait_on("a", vec![from(0, 5)], &wake());

        watch.deliver(&[test_pages::page(0, 1, 5, &[b"x"])]);
        watch.deliver(&[test_pages::page(0, 1, 4, &[b"w", b"x", b"y"])]);

        let pages = wait.take_pages();
        let page = pages.get(&0).expect("a page of partition 0");
        assert_eq!((page.first, page.next), (4, 7));
    }

    #[tokio::test]
    async fn given_a_record_wait_in_flight_should_cover_only_the_fetches_at_or_past_its_start() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        let at_start = board.wait_on("a", vec![from(0, 5)], &wake());
        let past = board.wait_on("a", vec![from(0, 9)], &wake());
        let below = board.wait_on("a", vec![from(0, 4)], &wake());
        let two = board.wait_on("a", vec![from(0, 6), from(1, 0)], &wake());
        assert!(!at_start.covered(), "no wait in flight");

        let cover = watch.cover(&[(0, 5)]);
        assert!(at_start.covered());
        assert!(past.covered());
        assert!(!below.covered(), "the wait reads nothing below its start");
        assert!(!two.covered(), "no wait on partition 1");

        let newer = watch.cover(&[(0, 3)]);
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
        watch.observe(&[seen(0, 50)]);
        let (old, new) = (wake(), wake());
        let _old = board.wait_on("a", vec![from(0, 10)], &old);

        let mut new_waits = Box::pin(watch.new_waits());
        new_waits.as_mut().enable();
        let recreated = WaitFrom {
            incarnation: 2,
            ..from(0, 0)
        };
        let _new = board.wait_on("a", vec![recreated], &new);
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

        watch.observe(&[seen(0, 60)]);
        assert!(woken(&old));
        assert!(
            !woken(&new),
            "a record of the old history wakes no Fetch of the new one"
        );
    }

    #[tokio::test]
    async fn given_an_end_of_another_history_should_replace_the_old_one() {
        let board = ProbeBoard::default();
        let watch = watch_of(&board, "a").await;
        watch.observe(&[seen(0, 90)]);
        let recreated = SeenEnd {
            incarnation: 2,
            ..seen(0, 3)
        };
        watch.observe(&[recreated]);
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
