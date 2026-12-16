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

//! What decides when a shard starts an upload and how fast it reads: a slot
//! count and a read rate shared by every partition of the shard, and a wait
//! per partition after a failed upload. Every decision takes the time it is
//! made at, so nothing here reads a clock.
//!
//! An upload reads a sealed segment from the disk that sends wait for, and
//! partitions that take the same load seal in the same minute. So the shard
//! reads at the rate at which its partitions fill segments, plus a margin:
//! the uploads of one wave of seals end shortly before the next wave, and the
//! disk gets no more reads than the uploads need. The rate follows the sends,
//! so a lasting load never leaves a backlog that grows.

use futures::future::{FutureExt, LocalBoxFuture};
use message_bus::MessageBus;
use partitions::{UploadDemand, UploadPace};
use server_common::sharding::IggyNamespace;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Bytes per second a shard's uploads read at least, so the segments of
/// partitions that fill slowly do not take as long to upload.
pub const UPLOAD_RATE_MIN: u64 = 16 * 1024 * 1024;

/// The read rate in percent of the rate at which the shard's partitions fill
/// segments. The part above 100 is what ends a wave before the next one.
pub const UPLOAD_RATE_PERCENT: u64 = 125;

/// Bytes a shard's uploads may read at once after a quiet period. It only
/// makes up for timers that fire late.
pub const UPLOAD_BURST_BYTES: u64 = 4 * 1024 * 1024;

/// What the uploads of a shard may take when it was given no other limits.
const UPLOAD_LIMITS: UploadLimits = UploadLimits {
    uploads: 1,
    bytes: u64::MAX,
};

/// The most uploads of a shard that run at once. They share one rate, and
/// with more of them a single one would wait longer for its next piece, which
/// the store client may take for a put that stands still.
const UPLOADS_LIMIT: usize = 8;

/// The wait after a first transient failure, doubled by each one that follows.
pub const UPLOAD_RETRY_BASE: Duration = Duration::from_secs(1);

/// The longest wait between two attempts, and the wait after a failure that
/// no retry is expected to change.
pub const UPLOAD_RETRY_CAP: Duration = Duration::from_secs(60);

/// The upload lag of one partition from which it is reported.
pub const UPLOAD_LAG_ALARM: Duration = Duration::from_mins(10);

const NANOS_PER_SEC: u128 = 1_000_000_000;
const MICROS_PER_SEC: u128 = 1_000_000;

/// A budget in bytes that refills at a rate up to [`UPLOAD_BURST_BYTES`], and
/// the reads that wait for their bytes, in the order they asked.
#[derive(Debug)]
pub struct ReadBudget {
    rate_per_sec: u64,
    /// Below zero after a read larger than the burst.
    tokens: i128,
    refilled_at: Instant,
    /// The reads that were not granted yet, each with its bytes.
    queue: VecDeque<(ReadTicket, u64)>,
    next_ticket: u64,
}

/// A read that asked a [`ReadBudget`] for its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadTicket(u64);

impl ReadBudget {
    pub fn full(rate_per_sec: u64, now: Instant) -> Self {
        Self {
            rate_per_sec,
            tokens: i128::from(UPLOAD_BURST_BYTES),
            refilled_at: now,
            queue: VecDeque::new(),
            next_ticket: 0,
        }
    }

    /// Put a read of `bytes` behind the ones that asked before it.
    pub fn ask(&mut self, bytes: u64) -> ReadTicket {
        let ticket = ReadTicket(self.next_ticket);
        self.next_ticket += 1;
        self.queue.push_back((ticket, bytes));
        ticket
    }

    /// How long the read of `ticket` still has to wait, zero once it was
    /// granted. Grants what the budget holds at `now` to the first reads of
    /// the queue, whichever of them asks, so one that resumes late holds up
    /// none of the others.
    pub fn wait(&mut self, ticket: ReadTicket, now: Instant) -> Duration {
        self.refill(now);
        while let Some(&(_, bytes)) = self.queue.front()
            && self.tokens >= i128::from(bytes.min(UPLOAD_BURST_BYTES))
        {
            self.tokens -= i128::from(bytes);
            let _: Option<(ReadTicket, u64)> = self.queue.pop_front();
        }
        let Some(place) = self.queue.iter().position(|&(queued, _)| queued == ticket) else {
            return Duration::ZERO;
        };
        let asked: i128 = self
            .queue
            .range(..=place)
            .map(|&(_, bytes)| i128::from(bytes))
            .sum();
        let owed = u128::try_from(asked - self.tokens).unwrap_or(0);
        // Rounded up to what every timer can tell apart: a shorter sleep could
        // end at the time it began.
        let micros = (owed * MICROS_PER_SEC).div_ceil(u128::from(self.rate_per_sec));
        Duration::from_micros(u64::try_from(micros).unwrap_or(u64::MAX))
    }

    /// Forget a read that was given up before it was granted.
    pub fn leave(&mut self, ticket: ReadTicket) {
        self.queue.retain(|&(queued, _)| queued != ticket);
    }

    /// Refill at `rate_per_sec` from `now` on.
    pub fn set_rate(&mut self, rate_per_sec: u64, now: Instant) {
        self.refill(now);
        self.rate_per_sec = rate_per_sec;
    }

    #[cfg(test)]
    pub const fn rate(&self) -> u64 {
        self.rate_per_sec
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.refilled_at);
        let earned = u128::from(self.rate_per_sec) * elapsed.as_nanos() / NANOS_PER_SEC;
        if earned == 0 {
            return;
        }
        let tokens = self
            .tokens
            .saturating_add(i128::try_from(earned).unwrap_or(i128::MAX));
        if tokens >= i128::from(UPLOAD_BURST_BYTES) {
            self.tokens = i128::from(UPLOAD_BURST_BYTES);
            self.refilled_at = now;
            return;
        }
        // Only the time that the whole tokens cost leaves the clock, so calls
        // closer together than one token do not starve the budget.
        let paid = earned * NANOS_PER_SEC / u128::from(self.rate_per_sec);
        self.tokens = tokens;
        self.refilled_at += Duration::from_nanos(u64::try_from(paid).unwrap_or(u64::MAX));
    }
}

/// Holds the reads of a shard's uploads to its [`ReadBudget`].
pub struct PacedReads<B> {
    bus: B,
    budget: Rc<RefCell<ReadBudget>>,
}

impl<B> PacedReads<B> {
    pub const fn new(bus: B, budget: Rc<RefCell<ReadBudget>>) -> Self {
        Self { bus, budget }
    }
}

impl<B: MessageBus + Clone + 'static> UploadPace for PacedReads<B> {
    fn admit(&self, bytes: u64) -> LocalBoxFuture<'static, ()> {
        let read = PacedRead {
            ticket: self.budget.borrow_mut().ask(bytes),
            budget: Rc::clone(&self.budget),
        };
        let bus = self.bus.clone();
        async move {
            loop {
                // Asked again after each sleep: after a pause of the shard
                // every read that waits wakes at once.
                let wait = read.wait(bus.monotonic_now());
                if wait.is_zero() {
                    return;
                }
                bus.sleep(wait).await;
            }
        }
        .boxed_local()
    }
}

/// A read in the queue of a [`ReadBudget`], which leaves it when dropped.
struct PacedRead {
    budget: Rc<RefCell<ReadBudget>>,
    ticket: ReadTicket,
}

impl PacedRead {
    fn wait(&self, now: Instant) -> Duration {
        self.budget.borrow_mut().wait(self.ticket, now)
    }
}

impl Drop for PacedRead {
    fn drop(&mut self) {
        self.budget.borrow_mut().leave(self.ticket);
    }
}

/// What the uploads of a shard may take at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UploadLimits {
    pub uploads: usize,
    /// The bytes of the segments they send. A larger segment uploads alone.
    pub bytes: u64,
}

/// The wait of one partition after its uploads failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UploadBackoff {
    wait: Duration,
    retry_at: Instant,
}

impl UploadBackoff {
    /// The backoff after a failure at `now` that follows `previous`.
    pub fn after_failure(previous: Option<Self>, transient: bool, now: Instant) -> Self {
        let wait = match previous {
            _ if !transient => UPLOAD_RETRY_CAP,
            None => UPLOAD_RETRY_BASE,
            Some(previous) => previous.wait.saturating_mul(2).min(UPLOAD_RETRY_CAP),
        };
        Self {
            wait,
            retry_at: now + wait,
        }
    }

    pub fn allows(&self, now: Instant) -> bool {
        now >= self.retry_at
    }
}

/// A change in whether a partition's upload lag is over the alarm line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LagChange {
    Raised,
    Recovered,
}

#[derive(Debug)]
pub struct UploadPacing {
    /// What the reads of every upload of the shard draw from.
    pub budget: Rc<RefCell<ReadBudget>>,
    /// What each partition's uploads have to read to keep up.
    demands: HashMap<IggyNamespace, UploadDemand>,
    /// The sum of the rates in `demands`.
    demanded: u128,
    limits: UploadLimits,
    running: usize,
    running_bytes: u64,
    /// The partitions that found no free slot, each with the creation revision
    /// that asked, in the order they get one.
    waiting: VecDeque<(IggyNamespace, u64)>,
    /// The size of the segment that each of `waiting` asked for.
    waiting_bytes: HashMap<(IggyNamespace, u64), u64>,
    /// Keyed with the partition's creation revision: slab ids are reused, and
    /// a new partition does not inherit the wait of the one it replaced.
    backoffs: HashMap<IggyNamespace, (u64, UploadBackoff)>,
    /// The partitions whose lag was last seen over the alarm line, so the
    /// crossing is reported once and not on every pass.
    lagging: HashSet<IggyNamespace>,
}

impl UploadPacing {
    pub fn new(now: Instant) -> Self {
        Self {
            budget: Rc::new(RefCell::new(ReadBudget::full(UPLOAD_RATE_MIN, now))),
            demands: HashMap::new(),
            demanded: 0,
            limits: UPLOAD_LIMITS,
            running: 0,
            running_bytes: 0,
            waiting: VecDeque::new(),
            waiting_bytes: HashMap::new(),
            backoffs: HashMap::new(),
            lagging: HashSet::new(),
        }
    }

    /// Take the limits of the uploads that start from now on. At least one
    /// upload runs, and at most [`UPLOADS_LIMIT`].
    pub fn set_limits(&mut self, limits: UploadLimits) {
        self.limits = UploadLimits {
            uploads: limits.uploads.clamp(1, UPLOADS_LIMIT),
            bytes: limits.bytes,
        };
    }

    /// Take what the uploads of a partition have to read, and set the shard's
    /// rate from what all of them have to.
    pub fn note_demand(&mut self, namespace: IggyNamespace, demand: UploadDemand, now: Instant) {
        let before = if demand == UploadDemand::default() {
            self.demands.remove(&namespace)
        } else {
            self.demands.insert(namespace, demand)
        };
        let before = before.unwrap_or_default().bytes_per_sec;
        if before != demand.bytes_per_sec {
            self.demanded = self.demanded - u128::from(before) + u128::from(demand.bytes_per_sec);
            self.set_rate(now);
        }
    }

    fn set_rate(&self, now: Instant) {
        self.budget.borrow_mut().set_rate(self.rate(), now);
    }

    fn rate(&self) -> u64 {
        let rate = self.demanded * u128::from(UPLOAD_RATE_PERCENT) / 100;
        u64::try_from(rate).unwrap_or(u64::MAX).max(UPLOAD_RATE_MIN)
    }

    /// The lag from which the uploads of a partition count as behind:
    /// [`UPLOAD_LAG_ALARM`], or longer when the shard needs longer to read
    /// one segment of each of its partitions at its rate.
    pub fn lag_alarm(&self) -> Duration {
        let wave: u128 = self
            .demands
            .values()
            .map(|demand| u128::from(demand.segment_bytes))
            .sum();
        let secs = wave.div_ceil(u128::from(self.rate()));
        Duration::from_secs(u64::try_from(secs).unwrap_or(u64::MAX)).max(UPLOAD_LAG_ALARM)
    }

    /// Whether the partition may start the upload of a segment of `bytes` at
    /// `now`. One that finds no free slot is remembered for
    /// [`Self::next_waiting`]. One that waits out a failure is not: the timed
    /// pass asks again.
    pub fn admit(
        &mut self,
        namespace: IggyNamespace,
        created_revision: u64,
        bytes: u64,
        now: Instant,
    ) -> bool {
        // Smaller segments must not keep the bytes taken that the first one
        // waits for.
        let first_waits = self.waiting.front().is_some_and(|first| {
            *first != (namespace, created_revision) && !self.fits(self.waiting_bytes[first])
        });
        self.take_slot(namespace, created_revision, bytes, !first_waits, now)
    }

    /// [`Self::admit`] for the partition that [`Self::next_waiting`] just
    /// returned, whose turn it is whatever the next one waits for.
    pub fn admit_in_turn(
        &mut self,
        namespace: IggyNamespace,
        created_revision: u64,
        bytes: u64,
        now: Instant,
    ) -> bool {
        self.take_slot(namespace, created_revision, bytes, true, now)
    }

    fn take_slot(
        &mut self,
        namespace: IggyNamespace,
        created_revision: u64,
        bytes: u64,
        has_turn: bool,
        now: Instant,
    ) -> bool {
        let backs_off = self
            .backoffs
            .get(&namespace)
            .is_some_and(|(revision, backoff)| {
                *revision == created_revision && !backoff.allows(now)
            });
        if backs_off {
            return false;
        }
        if !has_turn || !self.fits(bytes) {
            let asks = (namespace, created_revision);
            if self.waiting_bytes.insert(asks, bytes).is_none() {
                self.waiting.push_back(asks);
            }
            return false;
        }
        self.running += 1;
        self.running_bytes = self.running_bytes.saturating_add(bytes);
        true
    }

    const fn fits(&self, bytes: u64) -> bool {
        self.running == 0
            || (self.running < self.limits.uploads
                && self.running_bytes.saturating_add(bytes) <= self.limits.bytes)
    }

    /// An admitted upload of a segment of `bytes` ended, whatever its outcome.
    pub const fn upload_ended(&mut self, bytes: u64) {
        self.running = self.running.saturating_sub(1);
        self.running_bytes = self.running_bytes.saturating_sub(bytes);
    }

    /// The partition that waited longest for a slot, with the creation
    /// revision it asked for, once its segment fits. The caller asks again
    /// until this is `None`: a partition that has nothing to upload any more
    /// leaves the slot to the next one.
    pub fn next_waiting(&mut self) -> Option<(IggyNamespace, u64)> {
        let first = *self.waiting.front()?;
        if !self.fits(self.waiting_bytes[&first]) {
            return None;
        }
        let _: Option<u64> = self.waiting_bytes.remove(&first);
        self.waiting.pop_front()
    }

    /// Put the partitions that wait for a slot in the order of `order`, and
    /// forget those that are not in it.
    pub fn reorder(&mut self, order: impl Iterator<Item = (IggyNamespace, u64)>) {
        self.waiting = order
            .filter(|asks| self.waiting_bytes.contains_key(asks))
            .collect();
        let waiting: HashSet<_> = self.waiting.iter().collect();
        self.waiting_bytes.retain(|asks, _| waiting.contains(asks));
    }

    pub fn upload_failed(
        &mut self,
        namespace: IggyNamespace,
        created_revision: u64,
        transient: bool,
        now: Instant,
    ) {
        let previous = self
            .backoffs
            .get(&namespace)
            .filter(|(revision, _)| *revision == created_revision)
            .map(|(_, backoff)| *backoff);
        let _: Option<(u64, UploadBackoff)> = self.backoffs.insert(
            namespace,
            (
                created_revision,
                UploadBackoff::after_failure(previous, transient, now),
            ),
        );
    }

    pub fn upload_stored(&mut self, namespace: IggyNamespace) {
        let _: Option<(u64, UploadBackoff)> = self.backoffs.remove(&namespace);
    }

    /// Take the lag a timed pass measured for a partition. Returns the change
    /// to report, if this lag crossed `alarm`, the [`Self::lag_alarm`] of the
    /// pass, either way.
    pub fn observe_lag(
        &mut self,
        namespace: IggyNamespace,
        lag: Duration,
        alarm: Duration,
    ) -> Option<LagChange> {
        if lag >= alarm {
            self.lagging.insert(namespace).then_some(LagChange::Raised)
        } else {
            self.lagging
                .remove(&namespace)
                .then_some(LagChange::Recovered)
        }
    }

    /// Drop what is kept for partitions this shard no longer hosts.
    pub fn retain(&mut self, hosted: &[IggyNamespace], now: Instant) {
        let hosted: HashSet<_> = hosted.iter().collect();
        self.backoffs
            .retain(|namespace, _| hosted.contains(namespace));
        self.lagging.retain(|namespace| hosted.contains(namespace));
        self.demands
            .retain(|namespace, _| hosted.contains(namespace));
        self.demanded = self
            .demands
            .values()
            .map(|demand| u128::from(demand.bytes_per_sec))
            .sum();
        self.set_rate(now);
    }

    #[cfg(test)]
    pub fn is_lagging(&self, namespace: IggyNamespace) -> bool {
        self.lagging.contains(&namespace)
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    fn namespace() -> IggyNamespace {
        IggyNamespace::new(0, 0, 0)
    }

    fn other() -> IggyNamespace {
        IggyNamespace::new(0, 0, 1)
    }

    /// Ask for a read of `bytes`, and how long it waits.
    fn take(budget: &mut ReadBudget, bytes: u64, now: Instant) -> Duration {
        let ticket = budget.ask(bytes);
        budget.wait(ticket, now)
    }

    /// A budget of one MiB per second with nothing left in it.
    fn drained(now: Instant) -> ReadBudget {
        let mut budget = ReadBudget::full(MIB, now);
        assert_eq!(take(&mut budget, UPLOAD_BURST_BYTES, now), Duration::ZERO);
        budget
    }

    fn rate(pacing: &UploadPacing) -> u64 {
        pacing.budget.borrow().rate()
    }

    fn demand(bytes_per_sec: u64) -> UploadDemand {
        UploadDemand {
            bytes_per_sec,
            segment_bytes: 1024 * MIB,
        }
    }

    #[test]
    fn given_a_drained_budget_when_reads_take_from_it_should_space_them_at_the_rate() {
        let start = Instant::now();
        let mut budget = drained(start);

        assert_eq!(take(&mut budget, MIB, start), Duration::from_secs(1));
        assert_eq!(take(&mut budget, MIB, start), Duration::from_secs(2));
        let later = start + Duration::from_secs(2);
        assert_eq!(take(&mut budget, MIB, later), Duration::from_secs(1));
    }

    #[test]
    fn given_a_long_quiet_period_when_reads_resume_should_let_only_the_burst_through_at_once() {
        let start = Instant::now();
        let mut budget = drained(start);
        let resumed = start + Duration::from_secs(3_600);

        assert_eq!(
            take(&mut budget, UPLOAD_BURST_BYTES, resumed),
            Duration::ZERO
        );
        assert_eq!(take(&mut budget, MIB, resumed), Duration::from_secs(1));
    }

    #[test]
    fn given_calls_closer_than_one_token_when_refilling_should_not_lose_the_time_between_them() {
        let start = Instant::now();
        let mut budget = ReadBudget::full(100, start);
        take(&mut budget, UPLOAD_BURST_BYTES, start);
        let step = Duration::from_millis(4);

        for call in 1..=5 {
            take(&mut budget, 0, start + step * call);
        }

        assert_eq!(
            take(&mut budget, 2, start + step * 5),
            Duration::ZERO,
            "20 ms at 100 bytes per second"
        );
    }

    #[test]
    fn given_a_read_that_waits_when_the_rate_rises_should_pay_the_rest_at_the_new_rate() {
        let start = Instant::now();
        let mut budget = drained(start);
        take(&mut budget, 4 * MIB, start);

        let later = start + Duration::from_secs(2);
        budget.set_rate(2 * MIB, later);

        assert_eq!(take(&mut budget, 0, later), Duration::from_secs(1));
    }

    #[test]
    fn given_a_time_before_the_last_refill_when_taking_should_not_refill() {
        let start = Instant::now();
        let mut budget = drained(start + Duration::from_secs(1));

        assert_eq!(take(&mut budget, MIB, start), Duration::from_secs(1));
    }

    /// The reads wake in the opposite order of the one they asked in.
    #[test]
    fn given_reads_that_wake_together_after_a_pause_when_they_resume_should_not_pass_the_burst() {
        let start = Instant::now();
        let mut budget = drained(start);
        let mut waiting: Vec<_> = (0..8).map(|_| budget.ask(MIB)).collect();
        waiting.reverse();
        let resumed = start + Duration::from_secs(3_600);

        waiting.retain(|&ticket| !budget.wait(ticket, resumed).is_zero());

        assert_eq!(waiting.len() as u64, 8 - UPLOAD_BURST_BYTES / MIB);
        for second in 1..=4 {
            let now = resumed + Duration::from_secs(second);
            waiting.retain(|&ticket| !budget.wait(ticket, now).is_zero());
            assert_eq!(waiting.len() as u64, 4 - second, "one MiB a second");
        }
    }

    #[test]
    fn given_a_read_that_is_given_up_when_another_waits_should_not_make_it_wait_longer() {
        let start = Instant::now();
        let mut budget = drained(start);
        let given_up = budget.ask(MIB);
        let next = budget.ask(MIB);
        assert_eq!(budget.wait(next, start), Duration::from_secs(2));

        budget.leave(given_up);

        assert_eq!(budget.wait(next, start), Duration::from_secs(1));
    }

    #[test]
    fn given_partitions_that_fill_segments_when_their_demands_change_should_read_faster_than_they_fill()
     {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        assert_eq!(rate(&pacing), UPLOAD_RATE_MIN);

        pacing.note_demand(namespace(), demand(100 * MIB), start);
        pacing.note_demand(other(), demand(60 * MIB), start);
        assert_eq!(rate(&pacing), 160 * MIB * UPLOAD_RATE_PERCENT / 100);

        pacing.note_demand(namespace(), UploadDemand::default(), start);
        assert_eq!(rate(&pacing), 60 * MIB * UPLOAD_RATE_PERCENT / 100);
        pacing.retain(&[namespace()], start);
        assert_eq!(rate(&pacing), UPLOAD_RATE_MIN);
    }

    #[test]
    fn given_every_slot_taken_when_partitions_ask_should_hand_a_freed_slot_to_the_first() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        let third = IggyNamespace::new(0, 0, 2);
        assert!(pacing.admit(namespace(), 7, 1, start));

        assert!(!pacing.admit(other(), 7, 1, start));
        assert!(!pacing.admit(third, 7, 1, start));
        assert!(
            !pacing.admit(other(), 7, 1, start),
            "asks twice, waits once"
        );
        assert_eq!(pacing.next_waiting(), None, "no slot is free");

        pacing.upload_ended(1);
        assert_eq!(pacing.next_waiting(), Some((other(), 7)));
        assert!(pacing.admit(other(), 7, 1, start));
        assert_eq!(pacing.next_waiting(), None);
        pacing.upload_ended(1);
        assert_eq!(pacing.next_waiting(), Some((third, 7)));
        assert_eq!(pacing.next_waiting(), None, "nobody waits");
    }

    #[test]
    fn given_a_higher_cap_when_partitions_ask_should_admit_that_many() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        let limit = |uploads| UploadLimits {
            uploads,
            bytes: u64::MAX,
        };
        pacing.set_limits(limit(2));

        assert!(pacing.admit(namespace(), 7, 1, start));
        assert!(pacing.admit(other(), 7, 1, start));
        assert!(!pacing.admit(IggyNamespace::new(0, 0, 2), 7, 1, start));

        pacing.set_limits(limit(0));
        pacing.upload_ended(1);
        pacing.upload_ended(1);
        assert!(pacing.admit(namespace(), 7, 1, start), "at least one");
    }

    #[test]
    fn given_a_segment_over_the_byte_limit_when_it_waits_should_start_once_it_fits_and_in_its_turn()
    {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        let third = IggyNamespace::new(0, 0, 2);
        pacing.set_limits(UploadLimits {
            uploads: 3,
            bytes: 10,
        });

        assert!(pacing.admit(namespace(), 7, 6, start));
        assert!(!pacing.admit(other(), 7, 20, start));
        assert_eq!(pacing.next_waiting(), None, "20 do not fit beside 6");
        assert!(!pacing.admit(third, 7, 4, start), "another one is first");

        pacing.upload_ended(6);
        assert_eq!(pacing.next_waiting(), Some((other(), 7)));
        assert!(pacing.admit(other(), 7, 20, start), "alone");
        assert_eq!(pacing.next_waiting(), None);
        pacing.upload_ended(20);
        assert_eq!(pacing.next_waiting(), Some((third, 7)));
        assert!(pacing.admit(third, 7, 4, start));
        assert!(pacing.admit(namespace(), 7, 6, start), "6 fit beside 4");
    }

    #[test]
    fn given_a_larger_segment_that_waits_behind_when_a_turn_comes_should_leave_no_slot_idle() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        let [third, fourth] = [2, 3].map(|partition| IggyNamespace::new(0, 0, partition));
        pacing.set_limits(UploadLimits {
            uploads: 3,
            bytes: 8,
        });
        assert!(pacing.admit(namespace(), 7, 4, start));
        assert!(pacing.admit(other(), 7, 4, start));
        assert!(!pacing.admit(third, 7, 4, start));
        assert!(!pacing.admit(fourth, 7, 8, start));

        pacing.upload_ended(4);

        assert_eq!(pacing.next_waiting(), Some((third, 7)));
        assert!(pacing.admit_in_turn(third, 7, 4, start));
        assert_eq!(pacing.next_waiting(), None, "8 do not fit beside 4");
        pacing.upload_ended(4);
        pacing.upload_ended(4);
        assert_eq!(pacing.next_waiting(), Some((fourth, 7)));
    }

    #[test]
    fn given_partitions_that_wait_when_they_are_reordered_should_keep_each_that_is_in_the_order() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        let [third, fourth] = [2, 3].map(|partition| IggyNamespace::new(0, 0, partition));
        assert!(pacing.admit(namespace(), 7, 1, start));
        for waiting in [other(), third, fourth] {
            assert!(!pacing.admit(waiting, 7, 1, start));
        }

        pacing.reorder([(third, 7), (namespace(), 7), (other(), 7), (fourth, 8)].into_iter());

        pacing.upload_ended(1);
        assert_eq!(pacing.next_waiting(), Some((third, 7)));
        assert_eq!(pacing.next_waiting(), Some((other(), 7)));
        assert_eq!(pacing.next_waiting(), None, "the last one was replaced");
    }

    /// The store client counts the wait for a piece as no progress, so it has
    /// to stay below the shortest `progress_timeout` a node accepts.
    #[test]
    fn given_the_most_uploads_at_the_lowest_rate_when_each_reads_a_piece_should_wait_below_a_second()
     {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        pacing.set_limits(UploadLimits {
            uploads: usize::MAX,
            bytes: u64::MAX,
        });
        let mut uploads = 0;
        while pacing.admit(IggyNamespace::new(0, 0, uploads), 7, MIB, start) {
            uploads += 1;
        }

        let mut budget = pacing.budget.borrow_mut();
        take(&mut budget, UPLOAD_BURST_BYTES, start);
        let waits = (0..uploads).map(|_| take(&mut budget, MIB, start));

        assert!(waits.max().unwrap() < Duration::from_secs(1));
    }

    #[test]
    fn given_transient_failures_when_they_repeat_should_double_the_wait_up_to_the_cap() {
        let start = Instant::now();
        let mut backoff = None;
        let mut waits = Vec::new();

        for _ in 0..8 {
            let next = UploadBackoff::after_failure(backoff, true, start);
            waits.push(next.wait.as_secs());
            backoff = Some(next);
        }

        assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60]);
    }

    #[test]
    fn given_a_failure_when_its_wait_has_not_passed_should_refuse_the_attempt() {
        let start = Instant::now();
        let backoff = UploadBackoff::after_failure(None, true, start);

        assert!(!backoff.allows(start));
        assert!(
            !backoff.allows(start + UPLOAD_RETRY_BASE.saturating_sub(Duration::from_millis(1)))
        );
        assert!(backoff.allows(start + UPLOAD_RETRY_BASE));
    }

    #[test]
    fn given_a_permanent_failure_when_it_is_the_first_should_wait_the_cap() {
        let start = Instant::now();
        let backoff = UploadBackoff::after_failure(None, false, start);

        assert!(!backoff.allows(start + UPLOAD_RETRY_CAP.saturating_sub(Duration::from_millis(1))));
        assert!(backoff.allows(start + UPLOAD_RETRY_CAP));
    }

    #[test]
    fn given_a_failed_partition_when_an_upload_is_stored_should_start_the_wait_over() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        pacing.upload_failed(namespace(), 7, true, start);
        pacing.upload_failed(namespace(), 7, true, start);
        assert!(!pacing.admit(namespace(), 7, 1, start + UPLOAD_RETRY_BASE));
        assert!(pacing.admit(namespace(), 7, 1, start + UPLOAD_RETRY_BASE * 2));
        pacing.upload_ended(1);

        pacing.upload_stored(namespace());

        assert!(pacing.admit(namespace(), 7, 1, start));
        pacing.upload_ended(1);
        pacing.upload_failed(namespace(), 7, true, start);
        assert!(pacing.admit(namespace(), 7, 1, start + UPLOAD_RETRY_BASE));
    }

    #[test]
    fn given_a_failed_partition_when_another_one_asks_should_admit_it() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        pacing.upload_failed(namespace(), 7, true, start);

        assert!(!pacing.admit(namespace(), 7, 1, start));
        assert!(pacing.admit(other(), 7, 1, start));
        pacing.upload_ended(1);
        assert_eq!(pacing.next_waiting(), None, "a backoff waits for no slot");
    }

    #[test]
    fn given_a_failed_partition_when_its_slot_holds_a_new_one_should_not_make_that_one_wait() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        pacing.upload_failed(namespace(), 7, false, start);

        assert!(pacing.admit(namespace(), 8, 1, start));
        pacing.upload_ended(1);
        pacing.upload_failed(namespace(), 8, true, start);
        assert!(pacing.admit(namespace(), 8, 1, start + UPLOAD_RETRY_BASE));
    }

    #[test]
    fn given_a_partition_no_longer_hosted_when_retaining_should_forget_its_wait_and_alarm() {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        pacing.upload_failed(namespace(), 7, false, start);
        pacing.observe_lag(namespace(), UPLOAD_LAG_ALARM, pacing.lag_alarm());

        pacing.retain(&[other()], start);

        assert!(pacing.admit(namespace(), 7, 1, start));
        assert_eq!(
            pacing.observe_lag(namespace(), UPLOAD_LAG_ALARM, pacing.lag_alarm()),
            Some(LagChange::Raised)
        );
    }

    /// Sixteen segments of one GiB at the lowest rate take longer than
    /// [`UPLOAD_LAG_ALARM`].
    #[test]
    fn given_a_wave_that_takes_longer_than_the_alarm_line_when_a_segment_waits_should_not_report_it()
     {
        let start = Instant::now();
        let mut pacing = UploadPacing::new(start);
        for partition in 0..16 {
            pacing.note_demand(IggyNamespace::new(0, 0, partition), demand(1), start);
        }
        let wave = Duration::from_secs(16 * 1024 * MIB / UPLOAD_RATE_MIN);
        assert!(wave > UPLOAD_LAG_ALARM);

        assert_eq!(
            pacing.observe_lag(namespace(), UPLOAD_LAG_ALARM, pacing.lag_alarm()),
            None
        );
        assert_eq!(
            pacing.observe_lag(namespace(), wave, pacing.lag_alarm()),
            Some(LagChange::Raised)
        );
    }

    #[test]
    fn given_a_lag_over_the_alarm_line_when_it_is_seen_again_should_report_each_crossing_once() {
        let mut pacing = UploadPacing::new(Instant::now());
        let under = UPLOAD_LAG_ALARM.saturating_sub(Duration::from_secs(1));

        assert_eq!(
            pacing.observe_lag(namespace(), under, pacing.lag_alarm()),
            None
        );
        assert_eq!(
            pacing.observe_lag(namespace(), UPLOAD_LAG_ALARM, pacing.lag_alarm()),
            Some(LagChange::Raised)
        );
        assert_eq!(
            pacing.observe_lag(namespace(), UPLOAD_LAG_ALARM * 2, pacing.lag_alarm()),
            None
        );
        assert_eq!(
            pacing.observe_lag(namespace(), under, pacing.lag_alarm()),
            Some(LagChange::Recovered)
        );
        assert_eq!(
            pacing.observe_lag(namespace(), Duration::ZERO, pacing.lag_alarm()),
            None
        );
    }
}
