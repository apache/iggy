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
//! A waiting Fetch probes its topics each probe interval, and a Produce through this gateway
//! wakes it at once. A write through another gateway, or by a native Iggy client, showed only at
//! the next probe, and a chain of topics added that wait at each hop. The watch holds waits in
//! Iggy for the partitions that Fetches wait on, from the lowest offset that one reads each from:
//! one wait for each group of those partitions with the same Iggy primary. When Iggy commits a
//! record there, it ends the wait. The watch then marks the end of the partition on the probe
//! board and wakes the waiting Fetches, which read it with no probe. The probe rounds stay, so a
//! topic without a watch, or a wait that fails, waits as before.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::{Instant, sleep};

use crate::bridge::iggy_bridge::Arrivals;
use crate::bridge::{BridgeError, IggyBridge};
use crate::protocol::probe_board::{ProbeBoard, SEEN_TTL, TopicWatch};

/// The longest one wait in Iggy lasts. Iggy shortens a longer one to its own maximum, 30 s by
/// default. A wait whose Fetches all left ends at most this long and [`IDLE_END`] later.
pub const RECORD_WAIT: Duration = Duration::from_secs(5);
/// How long a wait stays after the last Fetch of its partitions stopped waiting. A consumer sends
/// its next Fetch at once, so the wait outlives the gap between two of them.
const IDLE_END: Duration = Duration::from_secs(2);
/// How long a wait pauses after a failure, a refusal or an early end with nothing, at first.
/// Each one in a row doubles it, up to [`MAX_RETRY_PAUSE`].
const RETRY_PAUSE: Duration = Duration::from_millis(250);
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(30);
/// How long a wait that has no place waits before it asks again.
const NO_PLACE_PAUSE: Duration = Duration::from_secs(1);
/// A wait that ends sooner with nothing ends early, as when Iggy holds waits for less time or
/// refuses one on a shard. Without a pause, the watch would send the same wait again and again.
const EARLY_END: Duration = Duration::from_millis(100);

/// What a record watch needs of Iggy: the bridge, or a fake in the tests.
pub trait RecordSource: Send + Sync + 'static {
    /// A place of the waits that the gateway holds in Iggy at once.
    type Place: Send;

    /// A free place, if any.
    fn place(&self) -> Option<Self::Place>;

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
    type Place = OwnedSemaphorePermit;

    fn place(&self) -> Option<Self::Place> {
        self.record_wait_place()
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

/// Starts the record watch of `topic` on `board`, unless one runs. Whether a watch runs then:
/// `false` while every place is taken, and the topic keeps to the probe rounds. Call it once a
/// Fetch registered its wait (see [`ProbeBoard::wait_on`]).
pub fn start<S: RecordSource + Clone>(source: &S, board: &ProbeBoard, topic: &str) -> bool {
    // The place comes first, so a topic without one costs Iggy no call. Only a new watch clones.
    board.watch(topic, |watch| {
        let place = source.place()?;
        Some(run(source.clone(), watch, topic.to_owned(), place))
    })
}

/// How one task of a watch ended.
enum Event<P> {
    /// No Fetch waited on these partitions for [`IDLE_END`].
    Idle(Vec<u32>),
    /// Iggy moved `moved` to another primary. `kept` keep the group, and its place.
    Moved {
        kept: Vec<u32>,
        moved: Vec<u32>,
        place: P,
    },
    /// A pause ended, so the partitions without a group can get one.
    Retry,
}

type Task<'a, P> = Pin<Box<dyn Future<Output = Event<P>> + Send + 'a>>;

/// The watch of `topic` until no Fetch waits on it for [`IDLE_END`], or the source closes. Each
/// group waits on its own, so a group that fails or moves leaves the others waiting.
async fn run<S: RecordSource>(source: S, watch: TopicWatch, topic: String, place: S::Place) {
    let mut place = Some(place);
    let mut grouped: HashSet<u32> = HashSet::new();
    let mut tasks: FuturesUnordered<Task<'_, S::Place>> = FuturesUnordered::new();
    let mut look_up = true;
    let mut lookup_pause = RETRY_PAUSE;
    loop {
        // Before the waits are read, so a wait that starts meanwhile ends the select below.
        let mut new_waits = pin!(watch.new_waits());
        new_waits.as_mut().enable();
        let waits = watch.waits();
        let ungrouped: Vec<u32> = waits
            .iter()
            .map(|&(partition, _)| partition)
            .filter(|partition| !grouped.contains(partition))
            .collect();
        if look_up && !ungrouped.is_empty() {
            match source.groups(&topic, &ungrouped).await {
                Ok(groups) => {
                    for group in groups {
                        grouped.extend(&group);
                        let waited = waits_of(&waits, &group);
                        let task =
                            watch_group(&source, &watch, &topic, group, waited, place.take());
                        tasks.push(Box::pin(task));
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, topic, "record watch could not group partitions");
                }
            }
            // A failed look-up, or one that leaves a partition out, comes again after a pause.
            if ungrouped
                .iter()
                .all(|partition| grouped.contains(partition))
            {
                lookup_pause = RETRY_PAUSE;
            } else {
                look_up = false;
                tasks.push(Box::pin(retry_after(lookup_pause)));
                lookup_pause = lookup_pause.saturating_mul(2).min(MAX_RETRY_PAUSE);
            }
        }
        if tasks.is_empty() {
            if !watch.until_waiting(IDLE_END).await && watch.release() {
                return;
            }
            continue;
        }
        let event = tokio::select! {
            biased;
            () = source.closed() => return,
            Some(event) = tasks.next() => Some(event),
            () = &mut new_waits => None,
        };
        match event {
            // A partition got its first waiting Fetch, and the loop groups it.
            None => {}
            Some(Event::Idle(partitions)) => {
                for partition in &partitions {
                    grouped.remove(partition);
                }
            }
            Some(Event::Moved {
                kept,
                moved,
                place: kept_place,
            }) => {
                if !kept.is_empty() {
                    let waited = waits_of(&watch.waits(), &kept);
                    let task = watch_group(&source, &watch, &topic, kept, waited, Some(kept_place));
                    tasks.push(Box::pin(task));
                }
                for partition in &moved {
                    grouped.remove(partition);
                }
                // The routes of the moved partitions take a moment to follow.
                look_up = false;
                tasks.push(Box::pin(retry_after(RETRY_PAUSE)));
            }
            Some(Event::Retry) => look_up = true,
        }
    }
}

/// Waits in Iggy for the next record of the partitions of `group`, from the lowest offset that a
/// waiting Fetch reads each from, again after each wait, and wakes the Fetches at each record.
/// `waits` are the waits on its partitions when the group was made. Ends when no Fetch waited on
/// its partitions for [`IDLE_END`], or when some move to another primary.
async fn watch_group<S: RecordSource>(
    source: &S,
    watch: &TopicWatch,
    topic: &str,
    mut group: Vec<u32>,
    waits: Vec<(u32, u64)>,
    place: Option<S::Place>,
) -> Event<S::Place> {
    // The lowest offset that a Fetch waits on each partition from, and when one last did. A Fetch
    // that stopped waiting since the group was made still counts for a while.
    let made = Instant::now();
    let mut waited: HashMap<u32, (u64, Instant)> = waits
        .into_iter()
        .map(|(partition, offset)| (partition, (offset, made)))
        .collect();
    let place = match place {
        Some(place) => place,
        None => match free_place(source, watch, &group).await {
            Some(place) => place,
            None => return Event::Idle(group),
        },
    };
    // The end of each partition that a wait saw, and when. The next wait starts past it until the
    // Fetches read past it.
    let mut ends: HashMap<u32, (u64, Instant)> = HashMap::new();
    let mut pause = RETRY_PAUSE;
    loop {
        let now = Instant::now();
        for (partition, offset) in watch.waits() {
            if group.contains(&partition) {
                let _ = waited.insert(partition, (offset, now));
            }
        }
        waited.retain(|_, &mut (_, at)| now.saturating_duration_since(at) < IDLE_END);
        if waited.is_empty() {
            return Event::Idle(group);
        }
        ends.retain(|_, &mut (_, at)| now.saturating_duration_since(at) < SEEN_TTL);
        let starts = starts(&waited, &ends);
        let asked = Instant::now();
        let ended_early = match source.wait(topic, &starts, RECORD_WAIT).await {
            Ok(arrivals) => {
                if !arrivals.records.is_empty() {
                    let at = watch.observe(&arrivals.records);
                    mark(&mut ends, &arrivals.records, at);
                }
                mark(&mut ends, &arrivals.advanced, Instant::now());
                if !arrivals.moved.is_empty() {
                    group.retain(|partition| !arrivals.moved.contains(partition));
                    return Event::Moved {
                        kept: group,
                        moved: arrivals.moved,
                        place,
                    };
                }
                let progressed = !arrivals.records.is_empty() || !arrivals.advanced.is_empty();
                if let Some((partition, error)) = arrivals.refused.first() {
                    tracing::debug!(%error, topic, partition, "Iggy refused a record wait");
                }
                !progressed && (!arrivals.refused.is_empty() || asked.elapsed() < EARLY_END)
            }
            Err(error) => {
                tracing::debug!(%error, topic, "record wait failed");
                true
            }
        };
        if ended_early {
            sleep(pause).await;
            pause = pause.saturating_mul(2).min(MAX_RETRY_PAUSE);
        } else {
            pause = RETRY_PAUSE;
        }
    }
}

/// A place of the waits, asked for again each [`NO_PLACE_PAUSE`] while every place is taken.
/// `None` once no Fetch waited on a partition of `group` for [`IDLE_END`].
async fn free_place<S: RecordSource>(
    source: &S,
    watch: &TopicWatch,
    group: &[u32],
) -> Option<S::Place> {
    let mut idle_since = None;
    loop {
        if let Some(place) = source.place() {
            return Some(place);
        }
        let waited_on = watch
            .waits()
            .iter()
            .any(|(partition, _)| group.contains(partition));
        if waited_on {
            idle_since = None;
        } else if idle_since.get_or_insert_with(Instant::now).elapsed() >= IDLE_END {
            return None;
        }
        sleep(NO_PLACE_PAUSE).await;
    }
}

/// The waits of `waits` on the partitions of `group`.
fn waits_of(waits: &[(u32, u64)], group: &[u32]) -> Vec<(u32, u64)> {
    waits
        .iter()
        .filter(|(partition, _)| group.contains(partition))
        .copied()
        .collect()
}

async fn retry_after<P>(pause: Duration) -> Event<P> {
    sleep(pause).await;
    Event::Retry
}

/// Where each partition starts its wait: at the lowest offset that a Fetch waits on it from, or
/// past the end that a wait saw there, in partition order.
fn starts(
    waited: &HashMap<u32, (u64, Instant)>,
    ends: &HashMap<u32, (u64, Instant)>,
) -> Vec<(u32, u64)> {
    let mut starts: Vec<(u32, u64)> = waited
        .iter()
        .map(|(&partition, &(offset, _))| {
            let end = ends.get(&partition).map_or(0, |&(end, _)| end);
            (partition, offset.max(end))
        })
        .collect();
    starts.sort_unstable();
    starts
}

/// Raises the mark of each partition in `seen` to its end there, at `at`.
fn mark(marks: &mut HashMap<u32, (u64, Instant)>, seen: &[(u32, u64)], at: Instant) {
    for &(partition, end) in seen {
        let mark = marks.entry(partition).or_insert((end, at));
        *mark = (mark.0.max(end), at);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::sync::{Notify, Semaphore};
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    use super::*;

    const TOPIC: &str = "orders";

    /// The starts of one wait, and when it started.
    type Started = (Vec<(u32, u64)>, Instant);

    /// A source whose waits end when the test answers them, or empty when their time runs out.
    struct Fake {
        /// The primary of each partition.
        primaries: Mutex<HashMap<u32, u8>>,
        lookups: AtomicUsize,
        places: Arc<Semaphore>,
        /// The answers of the next waits, by the first partition of the wait. A wait without one
        /// waits for it.
        answers: Mutex<HashMap<u32, VecDeque<Result<Arrivals, BridgeError>>>>,
        answered: Notify,
        waits: Mutex<Vec<Started>>,
        /// The waits in flight now.
        in_flight: Arc<AtomicUsize>,
        closed: CancellationToken,
    }

    /// Counts a wait in flight until it ends or drops.
    struct InFlight(Arc<AtomicUsize>);

    impl Drop for InFlight {
        fn drop(&mut self) {
            let _ = self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl Fake {
        fn new(primaries: &[(u32, u8)], places: usize) -> Arc<Self> {
            Arc::new(Self {
                primaries: Mutex::new(primaries.iter().copied().collect()),
                lookups: AtomicUsize::new(0),
                places: Arc::new(Semaphore::new(places)),
                answers: Mutex::default(),
                answered: Notify::new(),
                waits: Mutex::default(),
                in_flight: Arc::default(),
                closed: CancellationToken::new(),
            })
        }

        fn answer(&self, first: u32, answer: Result<Arrivals, BridgeError>) {
            self.answers
                .lock()
                .unwrap()
                .entry(first)
                .or_default()
                .push_back(answer);
            self.answered.notify_waiters();
        }

        fn waits(&self) -> Vec<Started> {
            self.waits.lock().unwrap().clone()
        }

        /// The starts of each wait, in order.
        fn starts(&self) -> Vec<Vec<(u32, u64)>> {
            self.waits().into_iter().map(|(starts, _)| starts).collect()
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

        fn groups(
            &self,
            _topic: &str,
            partitions: &[u32],
        ) -> impl Future<Output = Result<Vec<Vec<u32>>, BridgeError>> + Send {
            let _ = self.lookups.fetch_add(1, Ordering::SeqCst);
            let primaries = self.primaries.lock().unwrap();
            let mut groups: HashMap<u8, Vec<u32>> = HashMap::new();
            for partition in partitions {
                let primary = primaries.get(partition).copied().unwrap_or_default();
                groups.entry(primary).or_default().push(*partition);
            }
            drop(primaries);
            let mut groups: Vec<Vec<u32>> = groups.into_values().collect();
            groups.sort();
            std::future::ready(Ok(groups))
        }

        async fn wait(
            &self,
            _topic: &str,
            starts: &[(u32, u64)],
            wait: Duration,
        ) -> Result<Arrivals, BridgeError> {
            let first = starts.first().map_or(0, |&(partition, _)| partition);
            self.waits
                .lock()
                .unwrap()
                .push((starts.to_vec(), Instant::now()));
            let _ = self.in_flight.fetch_add(1, Ordering::SeqCst);
            let _in_flight = InFlight(Arc::clone(&self.in_flight));
            let answer = async {
                loop {
                    let mut answered = pin!(self.answered.notified());
                    answered.as_mut().enable();
                    let answer = self
                        .answers
                        .lock()
                        .unwrap()
                        .get_mut(&first)
                        .and_then(VecDeque::pop_front);
                    if let Some(answer) = answer {
                        return answer;
                    }
                    answered.await;
                }
            };
            timeout(wait, answer)
                .await
                .unwrap_or_else(|_| Ok(Arrivals::default()))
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
    async fn given_a_waiting_fetch_should_wait_from_its_offsets_and_wake_it_at_a_record() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1), (1, 1)], 1);
        let _wait = board.wait_on(TOPIC, &[(0, 5), (1, 2)]);
        let mut writes = board.writes(TOPIC);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;
        assert_eq!(
            fake.starts(),
            vec![vec![(0, 5), (1, 2)]],
            "from the offsets"
        );

        let committed = Instant::now();
        fake.answer(0, Ok(records(&[(1, 3)])));
        writes.changed().await.expect("the board keeps the topic");
        let written = writes.borrow_and_update().expect("a write time");
        assert_eq!(written, committed, "no probe round in between");
        assert_eq!(board.seen(TOPIC, written), vec![(1, 3, written)]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_record_that_the_fetch_has_not_read_should_start_the_next_wait_past_it() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1)], 1);
        let _wait = board.wait_on(TOPIC, &[(0, 5)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;

        fake.answer(0, Ok(records(&[(0, 8)])));
        fake.until_waits(2).await;
        assert_eq!(fake.starts()[1], vec![(0, 8)], "not at 5 again");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_start_that_moved_on_without_a_record_should_wait_past_it_and_wake_nothing() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1)], 1);
        let _wait = board.wait_on(TOPIC, &[(0, 0)]);
        let writes = board.writes(TOPIC);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;

        fake.answer(
            0,
            Ok(Arrivals {
                advanced: vec![(0, 1)],
                ..Arrivals::default()
            }),
        );
        fake.until_waits(2).await;
        assert_eq!(fake.starts()[1], vec![(0, 1)]);
        assert!(!writes.has_changed().unwrap(), "no record arrived");
        let waits = fake.waits();
        assert!(waits[1].1 - waits[0].1 < RETRY_PAUSE, "with no pause");
    }

    #[tokio::test(start_paused = true)]
    async fn given_waits_that_end_early_with_nothing_should_pause_more_each_time() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1)], 1);
        let _wait = board.wait_on(TOPIC, &[(0, 5)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;

        fake.answer(0, Ok(Arrivals::default()));
        fake.until_waits(2).await;
        fake.answer(0, Ok(Arrivals::default()));
        fake.until_waits(3).await;
        fake.answer(0, Ok(records(&[(0, 6)])));
        fake.until_waits(4).await;
        let waits = fake.waits();
        assert!(waits[1].1 - waits[0].1 >= RETRY_PAUSE);
        assert!(
            waits[2].1 - waits[1].1 >= RETRY_PAUSE * 2,
            "longer after each"
        );
        assert!(
            waits[3].1 - waits[2].1 < RETRY_PAUSE,
            "at once after a record"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_two_primaries_when_one_wait_fails_should_keep_the_other_waiting() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1), (1, 2)], 2);
        let _wait = board.wait_on(TOPIC, &[(0, 5), (1, 5)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(2).await;
        assert_eq!(fake.in_flight.load(Ordering::SeqCst), 2);

        fake.answer(1, Err(BridgeError::Timeout));
        sleep(RETRY_PAUSE / 2).await;
        assert_eq!(
            fake.in_flight.load(Ordering::SeqCst),
            1,
            "the other still waits"
        );
        fake.until_waits(3).await;
        assert_eq!(fake.starts()[2], vec![(1, 5)], "the failed one waits again");
        assert_eq!(
            fake.lookups.load(Ordering::SeqCst),
            1,
            "with no new look-up"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_partition_that_moved_should_regroup_it_alone() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1), (1, 1)], 2);
        let _wait = board.wait_on(TOPIC, &[(0, 5), (1, 5)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;

        let _ = fake.primaries.lock().unwrap().insert(1, 2);
        fake.answer(
            0,
            Ok(Arrivals {
                moved: vec![1],
                ..Arrivals::default()
            }),
        );
        fake.until_waits(3).await;
        let waits = fake.waits();
        assert_eq!(waits[1].0, vec![(0, 5)], "the rest wait again at once");
        assert!(waits[1].1 - waits[0].1 < RETRY_PAUSE);
        assert_eq!(
            waits[2].0,
            vec![(1, 5)],
            "the moved one after the routes follow"
        );
        assert_eq!(fake.lookups.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_fetches_on_some_partitions_should_wait_on_those_only() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1), (1, 1)], 2);
        let _first = board.wait_on(TOPIC, &[(0, 5)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;
        assert_eq!(fake.starts(), vec![vec![(0, 5)]], "not partition 1");

        let _second = board.wait_on(TOPIC, &[(1, 9)]);
        assert!(start(&fake, &board, TOPIC), "the running watch takes it");
        fake.until_waits(2).await;
        assert_eq!(fake.starts()[1], vec![(1, 9)]);
        assert_eq!(
            fake.in_flight.load(Ordering::SeqCst),
            2,
            "the first still waits"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_every_place_taken_should_start_no_watch() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1)], 0);
        let _wait = board.wait_on(TOPIC, &[(0, 5)]);
        assert!(!start(&fake, &board, TOPIC));
        assert!(!board.watching(TOPIC));
        sleep(Duration::from_secs(5)).await;
        assert_eq!(fake.lookups.load(Ordering::SeqCst), 0, "no call to Iggy");
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_waiting_fetch_when_the_wait_ends_should_end_the_watch_and_free_its_place() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1)], 1);
        let wait = board.wait_on(TOPIC, &[(0, 5)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;
        assert_eq!(fake.places.available_permits(), 0);

        drop(wait);
        sleep(EARLY_END).await;
        fake.answer(0, Ok(Arrivals::default()));
        // The next wait runs out, then the watch waits for a Fetch for a while.
        sleep(RECORD_WAIT + IDLE_END * 2).await;
        assert!(!board.watching(TOPIC), "the watch ended");
        assert_eq!(fake.places.available_permits(), 1, "and freed its place");

        let _wait = board.wait_on(TOPIC, &[(0, 6)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(fake.waits().len() + 1).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_the_source_closes_should_end_the_watch() {
        let board = ProbeBoard::default();
        let fake = Fake::new(&[(0, 1)], 1);
        let _wait = board.wait_on(TOPIC, &[(0, 5)]);
        assert!(start(&fake, &board, TOPIC));
        fake.until_waits(1).await;

        fake.closed.cancel();
        sleep(Duration::from_millis(10)).await;
        assert!(!board.watching(TOPIC));
        assert_eq!(fake.places.available_permits(), 1);
        assert_eq!(fake.in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn given_an_end_past_the_lowest_offset_should_start_past_it() {
        let now = Instant::now();
        let waited = HashMap::from([(0, (5, now)), (1, (2, now))]);
        let ends = HashMap::from([(0, (8, now)), (1, (1, now))]);
        assert_eq!(starts(&waited, &ends), vec![(0, 8), (1, 2)]);
    }

    #[test]
    fn given_a_lower_end_should_keep_the_higher_mark() {
        let now = Instant::now();
        let mut marks = HashMap::new();
        mark(&mut marks, &[(0, 9)], now);
        mark(&mut marks, &[(0, 7), (1, 3)], now);
        assert_eq!(marks, HashMap::from([(0, (9, now)), (1, (3, now))]));
    }
}
