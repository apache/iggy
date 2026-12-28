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
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use iggy::prelude::IggyError;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::bridge::iggy_bridge::SeenEnd;
use crate::protocol::probe_board::SEEN_TTL;

const TOPIC: &str = "orders";

/// The starts of one wait, and when it started.
type Started = (Vec<(u32, u64)>, Instant);

/// A source whose waits end when the test answers them, or empty when their time runs out.
struct Fake {
    /// The primary of each partition.
    primaries: Mutex<HashMap<u32, u8>>,
    lookups: AtomicUsize,
    /// The record-wait client of each look-up, in order.
    lookup_clients: Mutex<Vec<usize>>,
    /// While set, each look-up waits until the test notifies it.
    held_lookups: Mutex<Option<Arc<Notify>>>,
    places: Arc<Semaphore>,
    /// The record-wait client of each place.
    client: AtomicUsize,
    /// The answers of the next waits. Each goes to the next wait that names its partition.
    answers: Mutex<VecDeque<(u32, Result<Arrivals, BridgeError>)>>,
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
            lookup_clients: Mutex::default(),
            held_lookups: Mutex::default(),
            places: Arc::new(Semaphore::new(places)),
            client: AtomicUsize::new(0),
            answers: Mutex::default(),
            answered: Notify::new(),
            waits: Mutex::default(),
            in_flight: Arc::default(),
            closed: CancellationToken::new(),
        })
    }

    fn answer(&self, partition: u32, answer: Result<Arrivals, BridgeError>) {
        self.answers.lock().unwrap().push_back((partition, answer));
        self.answered.notify_waiters();
    }

    /// Holds every later look-up until the returned gate is notified.
    fn hold_lookups(&self) -> Arc<Notify> {
        let gate = Arc::new(Notify::new());
        *self.held_lookups.lock().unwrap() = Some(Arc::clone(&gate));
        gate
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

    /// Waits until `count` look-ups started.
    async fn until_lookups(&self, count: usize) {
        timeout(Duration::from_secs(60), async {
            while self.lookups.load(Ordering::SeqCst) < count {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the look-ups start");
    }
}

impl RecordSource for Arc<Fake> {
    fn place(&self) -> Option<WaitPlace> {
        let permit = Arc::clone(&self.places).try_acquire_owned().ok()?;
        let client = self.client.load(Ordering::SeqCst);
        Some(WaitPlace::detached(client, permit))
    }

    async fn groups(
        &self,
        _topic: &str,
        partitions: &[u32],
        client: usize,
    ) -> Result<Vec<Vec<u32>>, BridgeError> {
        let _ = self.lookups.fetch_add(1, Ordering::SeqCst);
        self.lookup_clients.lock().unwrap().push(client);
        let held = self.held_lookups.lock().unwrap().clone();
        if let Some(gate) = held {
            gate.notified().await;
        }
        let primaries = self.primaries.lock().unwrap();
        let mut groups: HashMap<u8, Vec<u32>> = HashMap::new();
        for partition in partitions {
            let primary = primaries.get(partition).copied().unwrap_or_default();
            groups.entry(primary).or_default().push(*partition);
        }
        drop(primaries);
        let mut groups: Vec<Vec<u32>> = groups.into_values().collect();
        groups.sort();
        Ok(groups)
    }

    async fn wait(
        &self,
        _topic: &str,
        starts: &[(u32, u64)],
        wait: Duration,
        _client: usize,
    ) -> Result<Arrivals, BridgeError> {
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
                let answer = {
                    let mut answers = self.answers.lock().unwrap();
                    answers
                        .iter()
                        .position(|(partition, _)| {
                            starts.iter().any(|(named, _)| named == partition)
                        })
                        .and_then(|at| answers.remove(at))
                };
                if let Some((_, answer)) = answer {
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

/// A Fetch that waits on each partition from its offset, in history 1.
fn from(offsets: &[(u32, u64)]) -> Vec<WaitFrom> {
    offsets
        .iter()
        .map(|&(partition, offset)| WaitFrom {
            partition,
            offset,
            incarnation: 1,
        })
        .collect()
}

/// A Fetch's wake.
fn wake() -> Arc<Notify> {
    Arc::new(Notify::new())
}

/// The record watches that one connection can start.
fn share() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(8))
}

fn end(partition: u32, end: u64) -> SeenEnd {
    SeenEnd {
        partition,
        end,
        incarnation: 1,
        record_size: 10,
    }
}

/// A wait that saw records up to each end.
fn records(ends: &[(u32, u64)]) -> Arrivals {
    Arrivals {
        records: ends
            .iter()
            .map(|&(partition, at)| end(partition, at))
            .collect(),
        histories: ends.iter().map(|&(partition, _)| (partition, 1)).collect(),
        ..Arrivals::default()
    }
}

/// [`records`], in history `incarnation`.
fn records_of(incarnation: u64, ends: &[(u32, u64)]) -> Arrivals {
    let mut arrivals = records(ends);
    for record in &mut arrivals.records {
        record.incarnation = incarnation;
    }
    for (_, served) in &mut arrivals.histories {
        *served = incarnation;
    }
    arrivals
}

/// A Fetch that waits on `partition` from `offset`, in history 2.
fn from_new(partition: u32, offset: u64) -> Vec<WaitFrom> {
    vec![WaitFrom {
        partition,
        offset,
        incarnation: 2,
    }]
}

/// A wait that saw the reads of `partition` start at `next`, with no record.
fn advanced(partition: u32, next: u64) -> Arrivals {
    Arrivals {
        advanced: vec![(partition, next)],
        histories: vec![(partition, 1)],
        ..Arrivals::default()
    }
}

/// When the Fetch with `wake` woke, if it does within a second.
async fn woken(wake: &Notify) -> Option<Instant> {
    timeout(Duration::from_secs(1), wake.notified())
        .await
        .ok()
        .map(|()| Instant::now())
}

/// Whether the Fetch with `wake` was woken, without waiting.
fn was_woken(wake: &Notify) -> bool {
    pin!(wake.notified()).now_or_never().is_some()
}

#[tokio::test(start_paused = true)]
async fn given_a_waiting_fetch_should_wait_from_its_offsets_and_wake_it_at_a_record() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 1)], 1);
    let fetch = wake();
    let _wait = board.wait_on(TOPIC, from(&[(0, 5), (1, 2)]), &fetch, None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;
    assert_eq!(
        fake.starts(),
        vec![vec![(0, 5), (1, 2)]],
        "from the offsets"
    );

    let committed = Instant::now();
    fake.answer(1, Ok(records(&[(1, 3)])));
    let woke = woken(&fetch).await.expect("the record wakes the Fetch");
    assert_eq!(woke, committed, "no probe round in between");
    assert_eq!(board.seen(TOPIC, woke), vec![end(1, 3)]);
}

#[tokio::test(start_paused = true)]
async fn given_a_record_that_the_fetch_reads_should_wait_again_once_a_fetch_waits_past_it() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let first = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    fake.answer(0, Ok(records(&[(0, 8)])));
    sleep(EARLY_END).await;
    assert_eq!(
        fake.waits().len(),
        1,
        "the Fetch has records to read, so no wait reads them again"
    );

    drop(first);
    let _next = board.wait_on(TOPIC, from(&[(0, 8)]), &wake(), None);
    fake.until_waits(2).await;
    assert_eq!(fake.starts()[1], vec![(0, 8)]);
}

/// A wait names its topic, so once the topic is made again it reads the new one. A Fetch of the old
/// one can use none of those records, and each further wait would read them again.
#[tokio::test(start_paused = true)]
async fn given_a_topic_made_again_when_a_fetch_waits_on_the_old_one_should_wake_it_and_read_once() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let fetch = wake();
    let old = board.wait_on(TOPIC, from(&[(0, 10)]), &fetch, None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;
    for _ in 0..4 {
        fake.answer(0, Ok(records_of(2, &[(0, 1500)])));
    }
    let read = Instant::now();
    assert_eq!(woken(&fetch).await, Some(read), "the Fetch learns of it");
    assert_eq!(old.replaced(), Some(read));
    sleep(SEEN_TTL / 2).await;
    assert_eq!(fake.waits().len(), 1, "no wait reads them again");
    // While no probe shows the Fetch the new topic, the watch tells it once in that time.
    sleep(SEEN_TTL).await;
    assert_eq!(fake.waits().len(), 2);

    let probed = Instant::now();
    let _new = board.wait_on(TOPIC, from_new(0, 1500), &fetch, None);
    drop(old);
    fake.until_waits(3).await;
    let (starts, at) = fake.waits()[2].clone();
    assert_eq!(starts, vec![(0, 1500)]);
    assert_eq!(at, probed, "with no pause");
}

/// A node can read the old topic for a while after the metadata shows the new one.
#[tokio::test(start_paused = true)]
async fn given_a_wait_that_still_reads_the_old_topic_should_pause_its_partition() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 1)], 1);
    let fetch = wake();
    let _new = board.wait_on(TOPIC, from_new(0, 0), &fetch, None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;
    for _ in 0..2 {
        fake.answer(0, Ok(records(&[(0, 8)])));
    }
    fake.until_waits(3).await;
    let waits = fake.waits();
    assert!(waits[1].1 - waits[0].1 >= RETRY_PAUSE);
    assert!(
        waits[2].1 - waits[1].1 >= 2 * RETRY_PAUSE,
        "each time in a row, longer"
    );
    // A pause leaves the Fetch with no wait, which wakes it to look for writes.
    let _: bool = was_woken(&fetch);

    fake.answer(0, Ok(records_of(2, &[(0, 1)])));
    let read = Instant::now();
    assert_eq!(woken(&fetch).await, Some(read), "the node caught up");
}

#[tokio::test(start_paused = true)]
async fn given_a_start_that_moved_on_without_a_record_should_wait_past_it() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let fetch = wake();
    let _wait = board.wait_on(TOPIC, from(&[(0, 0)]), &fetch, None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    fake.answer(0, Ok(advanced(0, 1)));
    fake.until_waits(2).await;
    assert_eq!(fake.starts()[1], vec![(0, 1)]);
    assert!(
        was_woken(&fetch),
        "the new wait starts past its offset, so it probes for writes itself"
    );
    let waits = fake.waits();
    assert!(waits[1].1 - waits[0].1 < RETRY_PAUSE, "with no pause");
}

#[tokio::test(start_paused = true)]
async fn given_an_advance_should_keep_it_until_the_partition_history_changes() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let _wait = board.wait_on(TOPIC, from(&[(0, 0)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    fake.answer(0, Ok(advanced(0, 5)));
    // The next wait runs out with nothing, long after a seen end would expire.
    fake.until_waits(3).await;
    assert_eq!(
        fake.starts()[2],
        vec![(0, 5)],
        "still past the removed records"
    );

    let recreated = Arrivals {
        histories: vec![(0, 2)],
        ..Arrivals::default()
    };
    fake.answer(0, Ok(recreated));
    fake.until_waits(4).await;
    assert_eq!(
        fake.starts()[3],
        vec![(0, 0)],
        "a new history waits from the Fetch again"
    );
}

#[tokio::test(start_paused = true)]
async fn given_waits_that_end_early_with_nothing_should_pause_more_each_time() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let _wait = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    fake.answer(0, Ok(Arrivals::default()));
    fake.until_waits(2).await;
    fake.answer(0, Ok(Arrivals::default()));
    fake.until_waits(3).await;
    fake.answer(0, Ok(advanced(0, 6)));
    fake.until_waits(4).await;
    let waits = fake.waits();
    assert!(waits[1].1 - waits[0].1 >= RETRY_PAUSE);
    assert!(
        waits[2].1 - waits[1].1 >= RETRY_PAUSE * 2,
        "longer after each"
    );
    assert!(
        waits[3].1 - waits[2].1 < RETRY_PAUSE,
        "at once after progress"
    );
}

#[tokio::test(start_paused = true)]
async fn given_two_primaries_when_one_wait_fails_should_keep_the_other_waiting() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 2)], 2);
    let _wait = board.wait_on(TOPIC, from(&[(0, 5), (1, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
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
    let _wait = board.wait_on(TOPIC, from(&[(0, 5), (1, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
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
    assert!(waits[2].1 - waits[0].1 >= RETRY_PAUSE);
    assert_eq!(fake.lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_that_moved_should_look_its_group_up_on_the_client_that_saw_it_move() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 1)], 2);
    fake.client.store(3, Ordering::SeqCst);
    let _wait = board.wait_on(TOPIC, from(&[(0, 5), (1, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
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
    assert_eq!(
        *fake.lookup_clients.lock().unwrap(),
        vec![0, 3],
        "only client 3 looks the route up again"
    );
    assert_eq!(fake.starts()[2], vec![(1, 5)]);
}

#[tokio::test(start_paused = true)]
async fn given_fetches_that_come_one_by_one_on_one_primary_should_share_one_wait() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 1), (2, 1)], 3);
    let _first = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;
    assert_eq!(fake.starts(), vec![vec![(0, 5)]], "not partition 1");

    let _second = board.wait_on(TOPIC, from(&[(1, 9)]), &wake(), None);
    fake.until_waits(2).await;
    let joined = Instant::now();
    let _third = board.wait_on(TOPIC, from(&[(2, 4)]), &wake(), None);
    fake.until_waits(3).await;
    let merged = &fake.waits()[2];
    assert_eq!(merged.0, vec![(0, 5), (1, 9), (2, 4)]);
    assert!(merged.1 - joined < RETRY_PAUSE, "the wait re-arms at once");
    sleep(EARLY_END).await;
    assert_eq!(
        fake.in_flight.load(Ordering::SeqCst),
        1,
        "one wait for the primary"
    );
    assert_eq!(fake.places.available_permits(), 2, "on one place");
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_that_had_the_last_record_should_name_it_last() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 1)], 1);
    let first = board.wait_on(TOPIC, from(&[(0, 5), (1, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;
    assert_eq!(fake.starts()[0], vec![(0, 5), (1, 5)]);

    fake.answer(0, Ok(records(&[(0, 6)])));
    // The consumer reads partition 0 and waits again past its record.
    drop(first);
    let _next = board.wait_on(TOPIC, from(&[(0, 6), (1, 5)]), &wake(), None);
    fake.until_waits(2).await;
    assert_eq!(
        fake.starts()[1],
        vec![(1, 5), (0, 6)],
        "a busy partition goes last"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_whose_fetch_comes_back_should_wait_on_it_again_at_once() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 1)], 1);
    let stays = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    let leaves = board.wait_on(TOPIC, from(&[(1, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    drop(leaves);
    fake.answer(0, Ok(records(&[(0, 6)])));
    drop(stays);
    let _stays = board.wait_on(TOPIC, from(&[(0, 6)]), &wake(), None);
    fake.until_waits(2).await;
    assert_eq!(
        fake.starts()[1],
        vec![(0, 6)],
        "no wait on a partition that no Fetch waits on"
    );

    let came_back = Instant::now();
    let _back = board.wait_on(TOPIC, from(&[(1, 5)]), &wake(), None);
    fake.until_waits(3).await;
    let waits = fake.waits();
    assert_eq!(waits[2].0, vec![(1, 5), (0, 6)]);
    assert!(
        waits[2].1 - came_back < RETRY_PAUSE,
        "at once, not when the wait in flight ends"
    );
    sleep(EARLY_END).await;
    assert_eq!(fake.in_flight.load(Ordering::SeqCst), 1, "in its place");
}

#[tokio::test(start_paused = true)]
async fn given_a_slow_look_up_should_keep_waking_the_fetches_of_the_other_groups() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 2)], 2);
    let fetch = wake();
    let _first = board.wait_on(TOPIC, from(&[(0, 5)]), &fetch, None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    let held = fake.hold_lookups();
    let _second = board.wait_on(TOPIC, from(&[(1, 5)]), &wake(), None);
    fake.until_lookups(2).await;
    fake.answer(0, Ok(records(&[(0, 6)])));
    assert!(
        woken(&fetch).await.is_some(),
        "the record wakes the Fetch while the look-up waits"
    );
    held.notify_waiters();
    fake.until_waits(2).await;
    assert_eq!(fake.starts()[1], vec![(1, 5)]);
}

#[tokio::test(start_paused = true)]
async fn given_a_paused_group_when_its_fetches_leave_should_free_its_place_before_the_pause_ends() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let wait = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    for failures in 1..=6 {
        fake.until_waits(failures).await;
        fake.answer(0, Err(BridgeError::Timeout));
    }
    // The sixth failure in a row pauses the group for 8 s.
    sleep(EARLY_END).await;
    drop(wait);
    sleep(IDLE_END * 2 + EARLY_END).await;
    assert!(!board.watching(TOPIC), "the watch ended");
    assert_eq!(fake.places.available_permits(), 1, "and freed its place");
    assert_eq!(fake.waits().len(), 6, "with no wait after the pause");
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_that_iggy_refuses_for_now_should_hold_it_back_alone() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 1)], 1);
    let _wait = board.wait_on(TOPIC, from(&[(0, 5), (1, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    let refused = || {
        Ok(Arrivals {
            histories: vec![(0, 1)],
            refused: vec![(1, IggyError::TransientNotAccepted)],
            ..Arrivals::default()
        })
    };
    fake.answer(1, refused());
    fake.until_waits(2).await;
    fake.until_waits(3).await;
    fake.answer(1, refused());
    fake.until_waits(4).await;
    fake.until_waits(5).await;
    let waits = fake.waits();
    assert_eq!(
        waits[1].0,
        vec![(0, 5)],
        "the other partition waits on at once"
    );
    assert!(waits[1].1 - waits[0].1 < RETRY_PAUSE);
    assert_eq!(
        waits[2].0,
        vec![(0, 5), (1, 5)],
        "the refused one after its pause"
    );
    assert!(waits[2].1 - waits[1].1 >= RETRY_PAUSE);
    assert!(
        waits[4].1 - waits[3].1 >= RETRY_PAUSE * 2,
        "twice as long after the next refusal"
    );
    assert_eq!(fake.lookups.load(Ordering::SeqCst), 1, "its route stands");
}

#[tokio::test(start_paused = true)]
async fn given_groups_on_many_primaries_should_charge_each_place_to_the_connection() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1), (1, 2), (2, 3)], 8);
    let connection = Arc::new(Semaphore::new(2));
    let _wait = board.wait_on(TOPIC, from(&[(0, 5), (1, 5), (2, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &connection));
    fake.until_waits(2).await;
    sleep(NO_PLACE_PAUSE * 2).await;
    assert_eq!(fake.waits().len(), 2, "the third group has no share left");
    assert_eq!(connection.available_permits(), 0);
    assert_eq!(fake.places.available_permits(), 6, "and takes no place");
}

#[tokio::test(start_paused = true)]
async fn given_every_place_taken_should_start_no_watch() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 0);
    let _wait = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    assert!(!start(&fake, &board, TOPIC, &share()));
    assert!(!board.watching(TOPIC));
    sleep(Duration::from_secs(5)).await;
    assert_eq!(fake.lookups.load(Ordering::SeqCst), 0, "no call to Iggy");
}

#[tokio::test(start_paused = true)]
async fn given_a_connection_that_used_its_share_should_start_no_more_watches() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 4);
    let connection = Arc::new(Semaphore::new(1));
    let _first = board.wait_on("first", from(&[(0, 0)]), &wake(), None);
    assert!(start(&fake, &board, "first", &connection));
    let _second = board.wait_on("second", from(&[(0, 0)]), &wake(), None);
    assert!(
        !start(&fake, &board, "second", &connection),
        "its share is taken"
    );
    assert!(
        start(&fake, &board, "second", &share()),
        "another connection starts it"
    );
    assert_eq!(fake.places.available_permits(), 2);
}

#[tokio::test(start_paused = true)]
async fn given_no_waiting_fetch_should_end_the_watch_cancel_its_wait_and_free_its_place() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let wait = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;
    assert_eq!(fake.places.available_permits(), 0);

    drop(wait);
    sleep(IDLE_END * 2 + EARLY_END).await;
    assert!(!board.watching(TOPIC), "the watch ended");
    assert_eq!(fake.places.available_permits(), 1, "and freed its place");
    assert_eq!(fake.in_flight.load(Ordering::SeqCst), 0, "with no wait");

    let _wait = board.wait_on(TOPIC, from(&[(0, 6)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(2).await;
}

#[tokio::test(start_paused = true)]
async fn given_the_source_closes_should_end_the_watch() {
    let board = ProbeBoard::default();
    let fake = Fake::new(&[(0, 1)], 1);
    let _wait = board.wait_on(TOPIC, from(&[(0, 5)]), &wake(), None);
    assert!(start(&fake, &board, TOPIC, &share()));
    fake.until_waits(1).await;

    fake.closed.cancel();
    sleep(Duration::from_millis(10)).await;
    assert!(!board.watching(TOPIC));
    assert_eq!(fake.places.available_permits(), 1);
    assert_eq!(fake.in_flight.load(Ordering::SeqCst), 0);
}
