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

//! The record watch of each topic that Fetches wait on.
//!
//! A waiting Fetch probes its topics every [`PROBE_INTERVAL`], and a Produce through this gateway
//! wakes it at once. A write through another gateway, or by a native Iggy client, showed only at
//! the next probe, up to about 200 ms later, and a chain of topics added that wait at each hop.
//! The watch holds waits in Iggy for the next record of the topic, one for each group of
//! partitions with the same Iggy primary. Iggy ends a wait as soon as it commits a record there,
//! and the watch then wakes the waiting Fetches as a Produce does. The probes stay as they were, so
//! a topic without a watch, or a watch that fails, waits as before.
//!
//! [`PROBE_INTERVAL`]: crate::protocol::probe_board::PROBE_INTERVAL

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::time::{Instant, sleep};

use crate::bridge::iggy_bridge::{Arrivals, RecordWaitPlace, TopicProbe};
use crate::bridge::{BridgeError, IggyBridge};
use crate::protocol::handlers::fetch::probe_load;
use crate::protocol::probe_board::{ProbeBoard, TopicProbed, TopicWatch, recent};

/// The longest one wait in Iggy lasts. Iggy shortens a longer one to its own maximum, 30 s by
/// default. A watch whose Fetches all left ends at most this long and [`IDLE_END`] later.
pub const RECORD_WAIT: Duration = Duration::from_secs(5);
/// How long a watch stays without a waiting Fetch. A consumer sends its next Fetch at once, so
/// the watch outlives the gap between two of them.
const IDLE_END: Duration = Duration::from_secs(2);
/// How long a watch pauses after a failure, at first. Each failure in a row doubles it, up to
/// [`MAX_RETRY_PAUSE`].
const RETRY_PAUSE: Duration = Duration::from_millis(250);
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(30);
/// How long a group waits before it asks again for a place of the waits.
const NO_PLACE_PAUSE: Duration = Duration::from_secs(1);
/// How long a wait waits for its probe. A slow `get_topic` then delays the next wait, not more.
const PROBE_WAIT: Duration = Duration::from_secs(2);
/// How long the watch trusts the end of a partition that a wait saw over an older probe. In a
/// cluster, a probe can read a node that lags. Without this, the next wait would start at the
/// same record and end at once until the probe shows it.
const SEEN_TTL: Duration = Duration::from_secs(1);

/// What a record watch needs of Iggy: the bridge, or a fake in the tests.
pub trait RecordSource: Send + Sync + 'static {
    /// A place of the waits that the gateway holds in Iggy at once.
    type Place: Send;

    /// A free place, if any.
    fn place(&self) -> Option<Self::Place>;

    /// A probe of `topic`, for [`ProbeBoard::probe`].
    fn probe(&self, topic: &str) -> impl Future<Output = TopicProbed> + Send + 'static;

    /// The partitions of `topic` in the groups that one wait can name.
    fn groups(
        &self,
        topic: &str,
        partitions: &[u32],
    ) -> impl Future<Output = Result<Vec<Vec<u32>>, BridgeError>> + Send;

    /// Waits up to `wait` for a record of `topic` at or past the start offsets.
    fn wait(
        &self,
        topic: &str,
        starts: &[(u32, u64)],
        wait: Duration,
    ) -> impl Future<Output = Result<Arrivals, BridgeError>> + Send;

    /// Ends when the watches must stop.
    fn closed(&self) -> impl Future<Output = ()> + Send;
}

impl RecordSource for Arc<IggyBridge> {
    type Place = RecordWaitPlace;

    fn place(&self) -> Option<Self::Place> {
        self.record_wait_place()
    }

    fn probe(&self, topic: &str) -> impl Future<Output = TopicProbed> + Send + 'static {
        probe_load(self, topic)
    }

    async fn groups(&self, topic: &str, partitions: &[u32]) -> Result<Vec<Vec<u32>>, BridgeError> {
        self.record_wait_groups(topic, partitions).await
    }

    async fn wait(
        &self,
        topic: &str,
        starts: &[(u32, u64)],
        wait: Duration,
    ) -> Result<Arrivals, BridgeError> {
        self.wait_for_records(topic, starts, wait).await
    }

    async fn closed(&self) {
        self.record_waits_closed().await;
    }
}

/// Starts the record watch of `topic` on `board`, unless one runs. Call it once a Fetch holds
/// the writes of `topic` (see [`ProbeBoard::writes`]).
pub fn start<S: RecordSource + Clone>(source: &S, board: &ProbeBoard, topic: &str) {
    let (source, name) = (source.clone(), topic.to_owned());
    board.watch(topic, move |watch| run(source, watch, name));
}

/// How one round of a watch ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// No Fetch waited for [`IDLE_END`].
    Idle,
    /// Partitions moved, or their count changed. The groups need a new look-up.
    Regroup,
    /// A probe, a look-up or a wait failed.
    Failed,
}

/// The watch of `topic` until no Fetch waits on it, or the source closes.
async fn run<S: RecordSource>(source: S, mut watch: TopicWatch, topic: String) {
    let mut pause = RETRY_PAUSE;
    loop {
        let started = Instant::now();
        let ended = tokio::select! {
            biased;
            () = source.closed() => return,
            ended = round(&source, &watch, &topic) => ended,
        };
        // A round that lasted a whole wait worked for a while, so its failure is the first.
        if started.elapsed() >= RECORD_WAIT {
            pause = RETRY_PAUSE;
        }
        let paused = match ended {
            Ended::Idle => None,
            // A primary that moved takes the routes a moment to follow.
            Ended::Regroup => Some(RETRY_PAUSE),
            Ended::Failed => {
                let paused = pause;
                pause = pause.saturating_mul(2).min(MAX_RETRY_PAUSE);
                Some(paused)
            }
        };
        if let Some(paused) = paused {
            tokio::select! {
                biased;
                () = source.closed() => return,
                () = sleep(paused) => {}
            }
        }
        if !watch.waiting() {
            match watch.release() {
                Some(kept) => watch = kept,
                None => return,
            }
        }
    }
}

/// Looks the groups of the topic up, then waits on each until the first group ends.
async fn round<S: RecordSource>(source: &S, watch: &TopicWatch, topic: &str) -> Ended {
    let Some(probe) = good_probe(source, watch, topic, recent(Instant::now())).await else {
        return Ended::Failed;
    };
    let partitions: Vec<u32> = probe.partition_ids().collect();
    if partitions.is_empty() {
        return Ended::Failed;
    }
    let groups = match source.groups(topic, &partitions).await {
        Ok(groups) => groups,
        Err(error) => {
            tracing::debug!(%error, topic, "record watch could not group the partitions");
            return Ended::Failed;
        }
    };
    let count = probe.partitions_count();
    let mut groups: FuturesUnordered<_> = groups
        .iter()
        .map(|group| watch_group(source, watch, topic, (group, count)))
        .collect();
    // The other groups end soon after an idle one, and a move or a failure needs new groups.
    groups.next().await.unwrap_or(Ended::Failed)
}

/// Waits in Iggy for the next record of the partitions of `group`, again after each one, and
/// wakes the waiting Fetches at each. `count` is the partition count of the topic when the groups
/// were made. Partitions added since need new groups.
async fn watch_group<S: RecordSource>(
    source: &S,
    watch: &TopicWatch,
    topic: &str,
    (group, count): (&[u32], u32),
) -> Ended {
    let Some(_place) = place(source, watch).await else {
        return Ended::Idle;
    };
    // The end of each partition that a wait saw, and when, while the probes may not show it yet.
    let mut seen: HashMap<u32, (u64, Instant)> = HashMap::new();
    let mut since = recent(Instant::now());
    loop {
        if !watch.waiting() && !watch.until_waiting(IDLE_END).await {
            return Ended::Idle;
        }
        let Some(probe) = good_probe(source, watch, topic, since).await else {
            return Ended::Failed;
        };
        if probe.partitions_count() != count {
            return Ended::Regroup;
        }
        let now = Instant::now();
        seen.retain(|_, (_, at)| now.duration_since(*at) < SEEN_TTL);
        let Some(starts) = starts(group, &probe, &seen) else {
            return Ended::Regroup;
        };
        let arrivals = match source.wait(topic, &starts, RECORD_WAIT).await {
            Ok(arrivals) => arrivals,
            Err(error) => {
                tracing::debug!(%error, topic, "record wait failed");
                return Ended::Failed;
            }
        };
        let woke = !arrivals.records.is_empty();
        if woke {
            // The next probe must start after this, so the Fetches and the next wait see the
            // record. They share it.
            since = watch.wrote();
            for (partition, after) in arrivals.records {
                let end = seen.entry(partition).or_insert((after, since));
                *end = (end.0.max(after), since);
            }
        }
        if !arrivals.moved.is_empty() {
            return Ended::Regroup;
        }
        // A refusal can end a wait at once, so a wait that saw nothing else pauses.
        if !woke && let Some((partition, error)) = arrivals.refused.first() {
            tracing::debug!(%error, topic, partition, "Iggy refused a record wait");
            return Ended::Failed;
        }
    }
}

/// A place of the waits, asked for again each [`NO_PLACE_PAUSE`] while every place is taken.
/// `None` once no Fetch waits on the topic for [`IDLE_END`].
async fn place<S: RecordSource>(source: &S, watch: &TopicWatch) -> Option<S::Place> {
    let mut idle_since = None;
    loop {
        if let Some(place) = source.place() {
            return Some(place);
        }
        if watch.waiting() {
            idle_since = None;
        } else if idle_since.get_or_insert_with(Instant::now).elapsed() >= IDLE_END {
            return None;
        }
        sleep(NO_PLACE_PAUSE).await;
    }
}

/// Where each partition of `group` starts its wait: at the end that `probe` shows, or at the end
/// that a wait saw if it is past that. `None` if `probe` lacks a partition of the group.
fn starts(
    group: &[u32],
    probe: &TopicProbe,
    seen: &HashMap<u32, (u64, Instant)>,
) -> Option<Vec<(u32, u64)>> {
    group
        .iter()
        .map(|&partition| {
            let high_watermark = probe.get(partition)?.high_watermark;
            let seen = seen.get(&partition).map_or(0, |&(end, _)| end);
            Some((partition, high_watermark.max(seen)))
        })
        .collect()
}

/// The partitions of the probe of the topic that started at `since` or later: that probe, or the
/// last good one if it failed. `None` if none comes within [`PROBE_WAIT`], or none was good.
async fn good_probe<S: RecordSource>(
    source: &S,
    watch: &TopicWatch,
    topic: &str,
    since: Instant,
) -> Option<Arc<TopicProbe>> {
    let deadline = Instant::now() + PROBE_WAIT;
    let snapshot = watch.probe(since, deadline, || source.probe(topic)).await?;
    snapshot.good().map(|good| good.probe)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::pin::pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use iggy::prelude::IggyError;
    use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::bridge::iggy_bridge::PartitionProbe;

    const TOPIC: &str = "orders";

    /// The starts of one wait, and when it started.
    type Started = (Vec<(u32, u64)>, Instant);

    /// A source whose waits end when the test answers them.
    struct Fake {
        /// The high watermark of each partition, in every probe.
        ends: Mutex<Vec<(u32, u64)>>,
        groups: Mutex<Vec<Vec<u32>>>,
        lookups: AtomicUsize,
        places: Arc<Semaphore>,
        /// The answers of the next waits, in turn. A wait without one waits for it.
        answers: Mutex<VecDeque<Result<Arrivals, BridgeError>>>,
        answered: Notify,
        waits: Mutex<Vec<Started>>,
        closed: CancellationToken,
    }

    impl Fake {
        fn new(ends: &[(u32, u64)], groups: &[&[u32]], places: usize) -> Arc<Self> {
            Arc::new(Self {
                ends: Mutex::new(ends.to_vec()),
                groups: Mutex::new(groups.iter().map(|group| group.to_vec()).collect()),
                lookups: AtomicUsize::new(0),
                places: Arc::new(Semaphore::new(places)),
                answers: Mutex::default(),
                answered: Notify::new(),
                waits: Mutex::default(),
                closed: CancellationToken::new(),
            })
        }

        fn answer(&self, answer: Result<Arrivals, BridgeError>) {
            self.answers.lock().unwrap().push_back(answer);
            self.answered.notify_waiters();
        }

        fn waits(&self) -> Vec<Started> {
            self.waits.lock().unwrap().clone()
        }

        /// Waits until `count` waits started.
        async fn until_waits(&self, count: usize) {
            timeout(Duration::from_secs(60), async {
                while self.waits.lock().unwrap().len() < count {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the waits start");
        }
    }

    impl RecordSource for Arc<Fake> {
        type Place = OwnedSemaphorePermit;

        fn place(&self) -> Option<Self::Place> {
            Arc::clone(&self.places).try_acquire_owned().ok()
        }

        fn probe(&self, _topic: &str) -> impl Future<Output = TopicProbed> + Send + 'static {
            let probe: TopicProbe = self
                .ends
                .lock()
                .unwrap()
                .iter()
                .map(|&(partition, end)| {
                    let probe = PartitionProbe {
                        high_watermark: end,
                        average_size: 1,
                        messages_count: end,
                    };
                    (partition, probe)
                })
                .collect();
            std::future::ready(Ok(Arc::new(probe)))
        }

        fn groups(
            &self,
            _topic: &str,
            _partitions: &[u32],
        ) -> impl Future<Output = Result<Vec<Vec<u32>>, BridgeError>> + Send {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(self.groups.lock().unwrap().clone()))
        }

        async fn wait(
            &self,
            _topic: &str,
            starts: &[(u32, u64)],
            _wait: Duration,
        ) -> Result<Arrivals, BridgeError> {
            self.waits
                .lock()
                .unwrap()
                .push((starts.to_vec(), Instant::now()));
            loop {
                let mut answered = pin!(self.answered.notified());
                answered.as_mut().enable();
                let answer = self.answers.lock().unwrap().pop_front();
                if let Some(answer) = answer {
                    return answer;
                }
                answered.await;
            }
        }

        async fn closed(&self) {
            self.closed.cancelled().await;
        }
    }

    fn records(records: &[(u32, u64)]) -> Arrivals {
        Arrivals {
            records: records.to_vec(),
            ..Arrivals::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_waiting_fetch_when_a_record_commits_should_wake_it_at_once() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5), (1, 2)], &[&[0, 1]], 1);
        let mut writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(1).await;
        assert_eq!(fake.waits()[0].0, vec![(0, 5), (1, 2)], "from the probe");

        let committed = Instant::now();
        fake.answer(Ok(records(&[(1, 3)])));
        writes.changed().await.expect("the board keeps the topic");
        let written = writes.borrow_and_update().expect("a write time");
        assert_eq!(written, committed, "no probe round in between");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_probe_that_lags_when_a_wait_saw_records_should_start_the_next_past_them() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5)], &[&[0]], 1);
        let _writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(1).await;

        fake.answer(Ok(records(&[(0, 8)])));
        fake.until_waits(2).await;
        assert_eq!(fake.waits()[1].0, vec![(0, 8)], "not at 5 again");
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_waiting_fetch_when_the_wait_ends_should_end_the_watch_and_free_its_place() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5)], &[&[0]], 1);
        let writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(1).await;
        assert_eq!(fake.places.available_permits(), 0);

        drop(writes);
        fake.answer(Ok(Arrivals::default()));
        sleep(IDLE_END * 2).await;
        assert!(!board.watching(TOPIC), "the watch ended");
        assert_eq!(fake.places.available_permits(), 1, "and freed its place");
        assert_eq!(fake.waits().len(), 1, "with no wait after the Fetch left");

        let _writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(2).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_running_watch_when_another_fetch_waits_should_keep_one_watch() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5)], &[&[0]], 2);
        let _first = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        let _second = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(1).await;
        sleep(Duration::from_secs(1)).await;
        assert_eq!(fake.waits().len(), 1);
        assert_eq!(fake.lookups.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_partition_that_moved_should_look_the_groups_up_again() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5), (1, 5)], &[&[0, 1]], 2);
        let _writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(1).await;

        *fake.groups.lock().unwrap() = vec![vec![0], vec![1]];
        fake.answer(Ok(Arrivals {
            moved: vec![1],
            ..Arrivals::default()
        }));
        fake.until_waits(3).await;
        assert_eq!(fake.lookups.load(Ordering::SeqCst), 2);
        let mut regrouped: Vec<_> = fake.waits()[1..]
            .iter()
            .map(|(starts, _)| starts.clone())
            .collect();
        regrouped.sort();
        assert_eq!(
            regrouped,
            vec![vec![(0, 5)], vec![(1, 5)]],
            "one wait per group"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_failed_wait_should_pause_before_the_next() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5)], &[&[0]], 1);
        let _writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(1).await;

        fake.answer(Err(BridgeError::Timeout));
        fake.until_waits(2).await;
        fake.answer(Ok(Arrivals {
            refused: vec![(0, IggyError::Unauthorized)],
            ..Arrivals::default()
        }));
        fake.until_waits(3).await;
        let waits = fake.waits();
        assert!(waits[1].1 - waits[0].1 >= RETRY_PAUSE);
        assert!(
            waits[2].1 - waits[1].1 >= RETRY_PAUSE * 2,
            "longer after each"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_every_place_taken_should_wait_once_one_frees() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5)], &[&[0]], 0);
        let _writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        sleep(Duration::from_secs(5)).await;
        assert!(fake.waits().is_empty(), "no wait without a place");

        fake.places.add_permits(1);
        fake.until_waits(1).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_the_source_closes_should_end_the_watch() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 5)], &[&[0]], 1);
        let _writes = board.writes(TOPIC);
        start(&fake, &board, TOPIC);
        fake.until_waits(1).await;

        fake.closed.cancel();
        sleep(Duration::from_millis(10)).await;
        assert!(!board.watching(TOPIC));
        assert_eq!(fake.places.available_permits(), 1);
    }
}
