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
//! board and wakes the Fetches below it, which read it with no probe. The probe rounds stay, so a
//! topic without a watch, or a wait that fails, waits as before.
//!
//! One task runs the watch of a topic. It starts, re-arms and cancels the waits of its groups as
//! Fetches come and go, and looks groups up beside the waits. A wait reads the records that end it
//! and hands them to the Fetches that it wakes, which serve them with no poll. So the watch waits
//! only on the partitions where a Fetch waits for a record, not on the ones where the Fetches have
//! records to read.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use futures::future::{AbortHandle, Abortable};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep_until};

use crate::bridge::iggy_bridge::{Arrivals, WaitPlace};
use crate::bridge::{BridgeError, IggyBridge};
use crate::protocol::probe_board::{Cover, Floor, ProbeBoard, TopicWatch, WaitFrom};

/// The longest one wait in Iggy lasts. Iggy shortens a longer one to its own maximum, 30 s by
/// default.
pub const RECORD_WAIT: Duration = Duration::from_secs(5);
/// How long a group stays after the last Fetch of its partitions stopped waiting. A consumer sends
/// its next Fetch at once, so the group outlives the gap between two of them.
const IDLE_END: Duration = Duration::from_secs(2);
/// How long a group pauses after a failure, a refusal or an early end with nothing, at first.
/// Each one in a row doubles it, up to [`MAX_RETRY_PAUSE`]. A failed look-up pauses the same way.
const RETRY_PAUSE: Duration = Duration::from_millis(250);
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(30);
/// How long a group without a place waits before it asks again.
const NO_PLACE_PAUSE: Duration = Duration::from_secs(1);
/// A wait that ends sooner with nothing ends early, as when Iggy holds waits for less time or
/// refuses one on a shard. Without a pause, the watch would send the same wait again and again.
const EARLY_END: Duration = Duration::from_millis(100);
/// Most partitions in one group. Iggy takes no more in one wait (`MAX_PARTITIONS_PER_REQUEST`).
const MAX_GROUP: usize = 1000;

/// What a record watch needs of Iggy: the bridge, or a fake in the tests.
pub trait RecordSource: Send + Sync + 'static {
    /// A free place of the waits that the gateway holds in Iggy at once, if any, on one of the
    /// record-wait clients.
    fn place(&self) -> Option<WaitPlace>;

    /// The partitions of `topic` in the groups that one wait can name, by the routes of
    /// record-wait client `client`.
    fn groups(
        &self,
        topic: &str,
        partitions: &[u32],
        client: usize,
    ) -> impl Future<Output = Result<Vec<Vec<u32>>, BridgeError>> + Send;

    /// Waits up to `wait`, on record-wait client `client`, for a record of `topic` at or past the
    /// start offsets.
    fn wait(
        &self,
        topic: &str,
        starts: &[(u32, u64)],
        wait: Duration,
        client: usize,
    ) -> impl Future<Output = Result<Arrivals, BridgeError>> + Send;

    /// Ends when the watches must stop.
    fn closed(&self) -> impl Future<Output = ()> + Send;
}

impl RecordSource for Arc<IggyBridge> {
    fn place(&self) -> Option<WaitPlace> {
        self.record_wait_place()
    }

    async fn groups(
        &self,
        topic: &str,
        partitions: &[u32],
        client: usize,
    ) -> Result<Vec<Vec<u32>>, BridgeError> {
        self.record_wait_groups(topic, partitions, client).await
    }

    async fn wait(
        &self,
        topic: &str,
        starts: &[(u32, u64)],
        wait: Duration,
        client: usize,
    ) -> Result<Arrivals, BridgeError> {
        self.wait_for_records(topic, starts, wait, client).await
    }

    async fn closed(&self) {
        self.record_waits_closed().await;
    }
}

/// Starts the record watch of `topic` on `board`, unless one runs. Whether a watch runs then:
/// `false` while every place is taken, or every share of `connection`, and the topic keeps to the
/// probe rounds. Each place of the watch takes a share of `connection`. Call it once a Fetch
/// registered its wait (see [`ProbeBoard::wait_on`]).
pub fn start<S: RecordSource + Clone>(
    source: &S,
    board: &ProbeBoard,
    topic: &str,
    connection: &Arc<Semaphore>,
) -> bool {
    // The place comes first, so a topic without one costs Iggy no call. Only a new watch clones.
    board.watch(topic, |watch| {
        let place = Place::take(source, connection)?;
        let shares = Arc::clone(connection);
        Some(run(source.clone(), watch, topic.to_owned(), place, shares))
    })
}

/// A place of the record waits, on one of their clients, and the share of it that the connection
/// that started the watch gave up.
struct Place {
    wait: WaitPlace,
    _share: OwnedSemaphorePermit,
}

impl Place {
    /// A free place, if the connection behind `shares` has a share left. The share comes first,
    /// so a connection with none takes no place from the others.
    fn take<S: RecordSource>(source: &S, shares: &Arc<Semaphore>) -> Option<Self> {
        let share = Arc::clone(shares).try_acquire_owned().ok()?;
        let wait = source.place()?;
        Some(Self {
            wait,
            _share: share,
        })
    }

    /// The record-wait client of the waits of this place.
    const fn client(&self) -> usize {
        self.wait.client()
    }
}

/// How a task of a watch ended.
enum Event {
    /// Wait `wait` of group `group`, sent at `asked`, answered.
    Waited {
        group: u64,
        wait: u64,
        asked: Instant,
        answer: Result<Arrivals, BridgeError>,
    },
    /// The look-up of the groups of `asked` answered.
    Grouped {
        asked: Vec<u32>,
        answer: Result<Vec<Vec<u32>>, BridgeError>,
    },
    /// A wait stopped, because its group re-armed or ended.
    Cancelled,
}

type Task<'a> = Pin<Box<dyn Future<Output = Event> + Send + 'a>>;

/// The watch of `topic` until no Fetch waits on it for [`IDLE_END`], or the source closes.
/// `shares` are those of the connection that started it.
async fn run<S: RecordSource>(
    source: S,
    watch: TopicWatch,
    topic: String,
    place: Place,
    shares: Arc<Semaphore>,
) {
    let mut watcher = Watcher::new(place, shares);
    let mut tasks: FuturesUnordered<Task<'_>> = FuturesUnordered::new();
    // One timer for the whole watch, reset when the next look moves, so an event costs no timer.
    let mut look = pin!(sleep_until(Instant::now() + RECORD_WAIT));
    loop {
        // Before the waits are read, so a Fetch that starts to wait meanwhile ends the select.
        let mut new_waits = pin!(watch.new_waits());
        let _: bool = new_waits.as_mut().enable();
        let now = Instant::now();
        let next = watcher.plan(&source, &watch, &topic, &tasks, now);
        if tasks.is_empty() && watcher.groups.is_empty() && !watch.waiting() {
            if !watch.until_waiting(IDLE_END).await && watch.release() {
                return;
            }
            continue;
        }
        if look.deadline() != next {
            look.as_mut().reset(next);
        }
        let event = tokio::select! {
            biased;
            () = source.closed() => return,
            Some(event) = tasks.next() => Some(event),
            () = &mut new_waits => None,
            () = &mut look => None,
        };
        if let Some(event) = event {
            watcher.handle(event, &watch, &topic, Instant::now());
        }
    }
}

/// What a watch knows: its groups, and the history of each partition that Iggy served.
struct Watcher {
    groups: Vec<Group>,
    histories: HashMap<u32, History>,
    /// The place that the watch started with, until a group takes it.
    spare: Option<Place>,
    /// The shares of the connection that started the watch, which each place takes one of.
    shares: Arc<Semaphore>,
    looking_up: bool,
    /// No look-up before then.
    look_up_at: Option<Instant>,
    look_up_pause: Duration,
    /// The answers of the waits so far, to tell which partitions were served last.
    answers: u64,
    /// The id of the last group or wait.
    last_id: u64,
    /// The record-wait client whose wait saw each partition move. Each client keeps routes of its
    /// own, and only that one looks the route of the partition up again, so the look-up of the
    /// partition asks it.
    moved_on: HashMap<u32, usize>,
}

/// Partitions with the same Iggy primary, which one wait names.
struct Group {
    id: u64,
    partitions: Vec<u32>,
    /// `None` until a place is free.
    place: Option<Place>,
    waiting: Option<Waiting>,
    /// The next wait goes out then, after a failure or an early end with nothing.
    paused_until: Option<Instant>,
    pause: Duration,
    /// Each partition that Iggy refused, or read from a history older than the one that its
    /// Fetches wait on, when it can wait again, and its pause, which doubles each time in a row.
    /// Its route stands, so it stays in the group.
    held: HashMap<u32, (Instant, Duration)>,
    /// When a Fetch last waited on one of its partitions.
    waited_at: Instant,
    /// The answer in which each partition last had a record. Iggy reads the first partition of a
    /// wait that holds a record, so a wait names the others first.
    served: HashMap<u32, u64>,
    /// Covers the partitions of the last wait on the board, from its start until the next wait
    /// starts or the group stops waiting, as after a failure. So the answer of a wait that the
    /// group sends again at once leaves no gap. See [`TopicWatch::cover`].
    cover: Option<Cover>,
}

/// The wait of a group in Iggy. Dropping it cancels the wait.
struct Waiting {
    id: u64,
    /// The offset that the wait starts each partition at.
    starts: HashMap<u32, u64>,
    abort: AbortHandle,
}

/// What the watch knows of one partition, besides the ends on the board.
#[derive(Debug, Default)]
struct History {
    /// The history that Iggy last served. See `PartitionContext::incarnation`.
    incarnation: u64,
    /// The offset past the records that retention removed, where reads start. See
    /// [`Arrivals::advanced`].
    floor: u64,
}

impl Watcher {
    fn new(place: Place, shares: Arc<Semaphore>) -> Self {
        Self {
            groups: Vec::new(),
            histories: HashMap::new(),
            spare: Some(place),
            shares,
            looking_up: false,
            look_up_at: None,
            look_up_pause: RETRY_PAUSE,
            answers: 0,
            last_id: 0,
            moved_on: HashMap::new(),
        }
    }

    /// Ends the groups that no Fetch waited on for [`IDLE_END`], starts and re-arms the waits that
    /// the waiting Fetches need, and looks up the partitions without a group. Returns when to look
    /// again.
    fn plan<'a, S: RecordSource>(
        &mut self,
        source: &'a S,
        watch: &TopicWatch,
        topic: &'a str,
        tasks: &FuturesUnordered<Task<'a>>,
        now: Instant,
    ) -> Instant {
        let mut next = now + RECORD_WAIT;
        let Self {
            groups,
            histories,
            spare,
            shares,
            last_id,
            ..
        } = self;
        let histories = &*histories;
        let mut arm = Arm {
            source,
            topic,
            watch,
            tasks,
            histories,
            spare,
            shares,
            last_id,
            now,
        };
        groups.retain_mut(|group| {
            let floors: Vec<Floor> = group
                .partitions
                .iter()
                .map(|&partition| {
                    let history = histories.get(&partition);
                    Floor {
                        partition,
                        offset: history.map_or(0, |history| history.floor),
                        incarnation: history.map_or(0, |history| history.incarnation),
                    }
                })
                .collect();
            let wanted = watch.wanted(&floors, now);
            if wanted.waited_on {
                group.waited_at = now;
            }
            let idle_at = group.waited_at + IDLE_END;
            if now >= idle_at {
                // Dropping the group cancels its wait and frees its place.
                return false;
            }
            next = next.min(idle_at);
            if let Some(recheck_at) = wanted.recheck_at {
                next = next.min(recheck_at);
            }
            if let Some(again) = group.arm(&mut arm, wanted.starts) {
                next = next.min(again);
            }
            if group.waiting.is_none() {
                group.cover = None;
            }
            true
        });
        if self.looking_up {
            return next;
        }
        if let Some(at) = self.look_up_at.filter(|&at| now < at) {
            return next.min(at);
        }
        let grouped = self.grouped();
        let mut asked: Vec<u32> = watch
            .waited_on()
            .into_iter()
            .filter(|partition| !grouped.contains(partition))
            .collect();
        // The partitions that moved go to the client that saw them move, one client at a time.
        let moved_on = &self.moved_on;
        let client = asked
            .iter()
            .find_map(|partition| moved_on.get(partition).copied())
            .unwrap_or(0);
        asked.retain(|partition| moved_on.get(partition).is_none_or(|&on| on == client));
        if !asked.is_empty() {
            // One partition of each group with room, so that a new partition with the same
            // primary joins that group.
            asked.extend(
                self.groups
                    .iter()
                    .filter(|group| group.partitions.len() < MAX_GROUP)
                    .filter_map(|group| group.partitions.first().copied()),
            );
            self.looking_up = true;
            tasks.push(Box::pin(look_up(source, topic, asked, client)));
        }
        next
    }

    fn handle(&mut self, event: Event, watch: &TopicWatch, topic: &str, now: Instant) {
        match event {
            Event::Waited {
                group,
                wait,
                asked,
                answer,
            } => self.waited((group, wait), asked, answer, watch, topic, now),
            Event::Grouped { asked, answer } => self.found(&asked, answer, topic, now),
            Event::Cancelled => {}
        }
    }

    /// Puts each found group of partitions with a group of the same primary, or into a new
    /// group. A failed look-up, or one that leaves a partition out, comes again after a pause.
    fn found(
        &mut self,
        asked: &[u32],
        answer: Result<Vec<Vec<u32>>, BridgeError>,
        topic: &str,
        now: Instant,
    ) {
        self.looking_up = false;
        match answer {
            Ok(found) => {
                let mut homes: HashMap<u32, usize> = HashMap::new();
                for (at, group) in self.groups.iter().enumerate() {
                    homes.extend(group.partitions.iter().map(|&partition| (partition, at)));
                }
                for members in found {
                    self.join(members, &mut homes, now);
                }
            }
            Err(error) => {
                tracing::debug!(%error, topic, "record watch could not group partitions");
            }
        }
        let grouped = self.grouped();
        self.moved_on
            .retain(|partition, _| !grouped.contains(partition));
        if asked.iter().all(|partition| grouped.contains(partition)) {
            self.look_up_pause = RETRY_PAUSE;
        } else {
            self.look_up_at = Some(now + self.look_up_pause);
            self.look_up_pause = self.look_up_pause.saturating_mul(2).min(MAX_RETRY_PAUSE);
        }
    }

    /// Puts the new partitions of `members`, which share a primary, into the group that holds
    /// one of the others, or into a new group. `homes` gives the group of each grouped partition.
    fn join(&mut self, members: Vec<u32>, homes: &mut HashMap<u32, usize>, now: Instant) {
        let (known, new): (Vec<u32>, Vec<u32>) = members
            .into_iter()
            .partition(|partition| homes.contains_key(partition));
        if new.is_empty() {
            return;
        }
        let home = known
            .iter()
            .filter_map(|partition| homes.get(partition).copied())
            .find(|&at| self.groups[at].partitions.len() + new.len() <= MAX_GROUP);
        let at = home.unwrap_or_else(|| {
            self.last_id += 1;
            self.groups
                .push(Group::new(self.last_id, Vec::with_capacity(new.len()), now));
            self.groups.len() - 1
        });
        homes.extend(new.iter().map(|&partition| (partition, at)));
        self.groups[at].partitions.extend(new);
    }

    /// Takes in the answer of a wait of a group, given by their ids: keeps the histories and the
    /// advances, marks the records on the board, which wakes their Fetches, and drops the
    /// partitions that moved. A failure, or an early end with nothing, pauses the group, longer
    /// each time in a row. A refused partition waits out a pause of its own.
    fn waited(
        &mut self,
        (group_id, wait): (u64, u64),
        asked: Instant,
        answer: Result<Arrivals, BridgeError>,
        watch: &TopicWatch,
        topic: &str,
        now: Instant,
    ) {
        let Some(at) = self.groups.iter().position(|found| {
            found.id == group_id
                && found
                    .waiting
                    .as_ref()
                    .is_some_and(|waiting| waiting.id == wait)
        }) else {
            return;
        };
        self.answers += 1;
        let ended_early = match answer {
            Ok(arrivals) => {
                self.learn(&arrivals);
                if !arrivals.records.is_empty() {
                    // The records first, so each Fetch that the ends wake finds them.
                    watch.deliver(&arrivals.pages);
                    watch.observe(&arrivals.records);
                }
                let answers = self.answers;
                let served = arrivals
                    .records
                    .iter()
                    .map(|record| (record.partition, answers));
                self.groups[at].served.extend(served);
                let outdated = watch.outdated(&arrivals.records);
                self.groups[at].hold(&arrivals, &outdated, now);
                if !arrivals.moved.is_empty() {
                    let client = self.groups[at].place.as_ref().map_or(0, Place::client);
                    self.moved_on
                        .extend(arrivals.moved.iter().map(|&partition| (partition, client)));
                    self.groups[at]
                        .partitions
                        .retain(|partition| !arrivals.moved.contains(partition));
                    // The routes of the moved partitions take a moment to follow.
                    let after = now + RETRY_PAUSE;
                    self.look_up_at = Some(
                        self.look_up_at
                            .map_or(after, |scheduled| scheduled.max(after)),
                    );
                }
                if let Some((partition, error)) = arrivals.refused.first() {
                    tracing::debug!(%error, topic, partition, "Iggy refused a record wait");
                }
                let progressed = !arrivals.records.is_empty()
                    || !arrivals.advanced.is_empty()
                    || !arrivals.moved.is_empty();
                let early = now.saturating_duration_since(asked) < EARLY_END;
                !progressed && arrivals.refused.is_empty() && early
            }
            Err(error) => {
                tracing::debug!(%error, topic, "record wait failed");
                true
            }
        };
        let group = &mut self.groups[at];
        group.waiting = None;
        if ended_early {
            group.paused_until = Some(now + group.pause);
            group.pause = group.pause.saturating_mul(2).min(MAX_RETRY_PAUSE);
        } else {
            group.paused_until = None;
            group.pause = RETRY_PAUSE;
        }
        if group.partitions.is_empty() {
            // Its place goes back too.
            let _: Group = self.groups.swap_remove(at);
        }
    }

    /// Keeps the history and the floor of each partition that `arrivals` served. A new history
    /// drops what the watch knew of the old one.
    fn learn(&mut self, arrivals: &Arrivals) {
        for &(partition, incarnation) in &arrivals.histories {
            let history = self.histories.entry(partition).or_default();
            if history.incarnation != incarnation {
                *history = History {
                    incarnation,
                    floor: 0,
                };
            }
        }
        for &(partition, next) in &arrivals.advanced {
            let history = self.histories.entry(partition).or_default();
            history.floor = history.floor.max(next);
        }
    }

    fn grouped(&self) -> HashSet<u32> {
        self.groups
            .iter()
            .flat_map(|group| group.partitions.iter().copied())
            .collect()
    }
}

/// What a group needs to start a wait.
struct Arm<'a, 'p, S> {
    source: &'a S,
    topic: &'a str,
    watch: &'p TopicWatch,
    tasks: &'p FuturesUnordered<Task<'a>>,
    histories: &'p HashMap<u32, History>,
    spare: &'p mut Option<Place>,
    shares: &'p Arc<Semaphore>,
    last_id: &'p mut u64,
    now: Instant,
}

impl Group {
    fn new(id: u64, partitions: Vec<u32>, now: Instant) -> Self {
        Self {
            id,
            partitions,
            place: None,
            waiting: None,
            paused_until: None,
            pause: RETRY_PAUSE,
            held: HashMap::new(),
            waited_at: now,
            served: HashMap::new(),
            cover: None,
        }
    }

    /// Holds back each partition that `arrivals` refused, and each `outdated` one, for a pause that
    /// doubles each time in a row, and lets each other one that Iggy served wait again. See
    /// [`TopicWatch::outdated`].
    fn hold(&mut self, arrivals: &Arrivals, outdated: &[u32], now: Instant) {
        for (partition, _) in &arrivals.histories {
            if !outdated.contains(partition) {
                let _: Option<(Instant, Duration)> = self.held.remove(partition);
            }
        }
        let refused = arrivals.refused.iter().map(|(partition, _)| partition);
        for partition in refused.chain(outdated) {
            let pause = self.held.get(partition).map_or(RETRY_PAUSE, |&(_, pause)| {
                pause.saturating_mul(2).min(MAX_RETRY_PAUSE)
            });
            let _: Option<(Instant, Duration)> = self.held.insert(*partition, (now + pause, pause));
        }
        for partition in &arrivals.moved {
            let _: Option<(Instant, Duration)> = self.held.remove(partition);
        }
    }

    /// Starts a wait from `starts` in place of the one in flight, unless that one covers them,
    /// the group pauses, or it has no place. A partition that Iggy refused waits out its own
    /// pause. Returns when to look again, while something waits for a time.
    fn arm<S: RecordSource>(
        &mut self,
        arm: &mut Arm<'_, '_, S>,
        mut starts: Vec<(u32, u64)>,
    ) -> Option<Instant> {
        let mut held_until: Option<Instant> = None;
        starts.retain(|(partition, _)| match self.held.get(partition) {
            Some(&(until, _)) if arm.now < until => {
                held_until = Some(held_until.map_or(until, |at| at.min(until)));
                false
            }
            _ => true,
        });
        if starts.is_empty()
            || self
                .waiting
                .as_ref()
                .is_some_and(|waiting| waiting.covers(&starts))
        {
            return held_until;
        }
        if let Some(until) = self.paused_until.filter(|&until| arm.now < until) {
            return Some(held_until.map_or(until, |at| at.min(until)));
        }
        if self.place.is_none() {
            self.place = arm
                .spare
                .take()
                .or_else(|| Place::take(arm.source, arm.shares));
            if self.place.is_none() {
                let again = arm.now + NO_PLACE_PAUSE;
                return Some(held_until.map_or(again, |at| at.min(again)));
            }
        }
        starts.sort_by_key(|&(partition, _)| {
            (self.served.get(&partition).copied().unwrap_or(0), partition)
        });
        *arm.last_id += 1;
        let id = *arm.last_id;
        let client = self.place.as_ref().map_or(0, Place::client);
        let (abort, registration) = AbortHandle::new_pair();
        let wait = wait_for(arm.source, arm.topic, (starts.clone(), client), self.id, id);
        let wait = Abortable::new(wait, registration);
        arm.tasks.push(Box::pin(
            wait.map(|answered| answered.unwrap_or(Event::Cancelled)),
        ));
        let covers = starts.iter().map(|&(partition, offset)| WaitFrom {
            partition,
            offset,
            incarnation: arm
                .histories
                .get(&partition)
                .map_or(0, |history| history.incarnation),
        });
        // The new cover before the old one drops, so a partition of both never looks uncovered.
        self.cover = Some(arm.watch.cover(covers.collect()));
        // Dropping the wait in flight cancels it.
        self.waiting = Some(Waiting {
            id,
            starts: starts.into_iter().collect(),
            abort,
        });
        held_until
    }
}

impl Waiting {
    /// Whether a record at any of `starts` ends this wait: it names each of their partitions from
    /// that offset or a lower one.
    fn covers(&self, starts: &[(u32, u64)]) -> bool {
        starts
            .iter()
            .all(|(partition, start)| self.starts.get(partition).is_some_and(|from| from <= start))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

/// The wait `wait` of group `group`, from `starts` on record-wait client `client`.
async fn wait_for<S: RecordSource>(
    source: &S,
    topic: &str,
    (starts, client): (Vec<(u32, u64)>, usize),
    group: u64,
    wait: u64,
) -> Event {
    let asked = Instant::now();
    let answer = source.wait(topic, &starts, RECORD_WAIT, client).await;
    Event::Waited {
        group,
        wait,
        asked,
        answer,
    }
}

/// The groups of `asked`, by the routes of record-wait client `client`.
async fn look_up<S: RecordSource>(
    source: &S,
    topic: &str,
    asked: Vec<u32>,
    client: usize,
) -> Event {
    let answer = source.groups(topic, &asked, client).await;
    Event::Grouped { asked, answer }
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_untyped,
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests;
