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

//! The node-wide applied metadata frontier and the wait a read parks on.

use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

/// Highest metadata op whose apply has been PUBLISHED on this node, shared by
/// every shard, plus the wakers of the reads waiting for it to reach them.
///
/// `consensus.commit_min()` answers the same question but exists only on shard
/// 0, so a read served by a peer shard has no way to tell whether the node
/// caught up to an op its client already saw committed. One process-wide cell
/// does, for one `Acquire` load on the read fast path.
///
/// The op is `Release`-written right after each apply's `publish()` and
/// `Acquire`-read; observing `>= op` therefore happens-after that publish, so a
/// following left-right `enter()` is guaranteed to see the op. `fetch_max`
/// rather than `store` because three writers move it -- the commit loop, the
/// recovery seed, and a state-transfer install -- and only monotonicity makes
/// their order irrelevant.
///
/// A `std::sync::Mutex` guards the waiter list, not a `tokio` one: it is taken
/// and dropped inside [`Self::advance`] and inside one `poll`, never across an
/// `.await`, and it has to be `Sync` because the writer is shard 0's thread
/// while the sleepers are on every shard. Advancing takes the same lock as
/// registration so a waiter cannot miss an advance before it is published.
///
/// Carries the read gates' budget too: it is config-derived (see the server's
/// `dispatch::reads`), and this cell is the one object minted before the shards
/// spawn that all of them can read, including peer shards with no consensus.
#[derive(Debug)]
pub struct AppliedFrontier {
    op: AtomicU64,
    recovered_revision: AtomicU64,
    storage_verified: AtomicBool,
    waiters: Mutex<Waiters>,
    read_budget: Duration,
    partition_request_budget: Duration,
    partition_freshness: Option<PartitionFreshness>,
    tiered_storage_ready: AtomicBool,
    store_identity_verified: AtomicBool,
    store_claimed_by_another: AtomicBool,
    origin_recovery_pending: AtomicBool,
    origin_recovery_running: AtomicBool,
    store_mutations: AtomicU64,
    applied_settled_primary_hint: AtomicBool,
}

const STORE_MUTATIONS_FENCED: u64 = 1 << 63;

/// One object store mutation of this node in flight, counted until it drops.
pub struct StoreMutation<'a>(&'a AtomicU64);

impl Drop for StoreMutation<'_> {
    fn drop(&mut self) {
        let _: u64 = self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Active origin recovery run on shard 0, cleared on drop.
pub struct OriginRecoveryGuard<'a>(&'a AtomicBool);

impl Drop for OriginRecoveryGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Volatile quorum evidence. Recovery restores metadata, never freshness.
#[derive(Debug)]
struct PartitionFreshness {
    epoch: Instant,
    window: Duration,
    until_ns: AtomicU64,
    /// Since when the node waits for its first credit: the last clear or the
    /// end of the last storage verification, 0 for the arming. Read only
    /// while `until_ns` is 0.
    awaited_since_ns: AtomicU64,
}

impl Default for AppliedFrontier {
    fn default() -> Self {
        Self::new(Self::DEFAULT_READ_BUDGET)
    }
}

/// Registered waits, keyed by an id so a re-poll can refresh its own waker and
/// a dropped wait (an HTTP client that disconnected mid-read) can remove it.
#[derive(Debug, Default)]
struct Waiters {
    next_id: u64,
    entries: Vec<Waiter>,
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    target: u64,
    waker: Waker,
}

impl AppliedFrontier {
    /// A partition request may use quorum evidence for this long beyond the
    /// configured metadata heartbeat timeout.
    pub const PARTITION_FRESHNESS_MARGIN: Duration = Duration::from_secs(3);

    /// The budget a held read gets when nothing sizes it from config: six
    /// commit broadcasts at the built-in `COMMIT_MESSAGE_TICKS` interval.
    ///
    /// The server always overrides this from `[cluster]
    /// commit_busy_heartbeat_interval`, and a test asserts the two agree at the
    /// config default; this is what the simulator and unit fixtures get.
    pub const DEFAULT_READ_BUDGET: Duration = Duration::from_millis(3_000);

    /// The budget of a partition request ahead of this frontier when nothing
    /// sizes it from config: two commit broadcasts at the built-in
    /// `COMMIT_MESSAGE_TICKS` interval.
    pub const DEFAULT_PARTITION_REQUEST_BUDGET: Duration = Duration::from_millis(1_000);

    /// A frontier at zero whose held reads get `read_budget` before they fail
    /// retryable.
    #[must_use]
    pub const fn new(read_budget: Duration) -> Self {
        Self {
            op: AtomicU64::new(0),
            recovered_revision: AtomicU64::new(0),
            storage_verified: AtomicBool::new(true),
            waiters: Mutex::new(Waiters {
                next_id: 0,
                entries: Vec::new(),
            }),
            read_budget,
            partition_request_budget: Self::DEFAULT_PARTITION_REQUEST_BUDGET,
            partition_freshness: None,
            tiered_storage_ready: AtomicBool::new(false),
            store_identity_verified: AtomicBool::new(false),
            store_claimed_by_another: AtomicBool::new(false),
            origin_recovery_pending: AtomicBool::new(false),
            origin_recovery_running: AtomicBool::new(false),
            store_mutations: AtomicU64::new(0),
            applied_settled_primary_hint: AtomicBool::new(false),
        }
    }

    /// Mark the storage of this node unverified. Held reads and partition
    /// requests are refused until [`Self::finish_storage_verification`]. The
    /// server calls it at boot when the node has peers or joins a cluster.
    pub fn begin_storage_verification(&self) {
        self.storage_verified.store(false, Ordering::Release);
    }

    /// Mark the storage of this node verified again at `now`, on the clock
    /// that armed admission. The partition reconciler calls it once the
    /// metadata replica committed through its storage recovery head, or a
    /// learner through the head of the view it adopted.
    pub fn finish_storage_verification(&self, now: Instant) {
        if let Some(freshness) = &self.partition_freshness {
            freshness.await_credit_from(now);
        }
        self.storage_verified.store(true, Ordering::Release);
    }

    /// Whether the storage of this node is verified: true on a new frontier,
    /// false from [`Self::begin_storage_verification`] until
    /// [`Self::finish_storage_verification`].
    #[must_use]
    pub fn storage_verified(&self) -> bool {
        self.storage_verified.load(Ordering::Acquire)
    }

    /// Count one object store mutation of this node for as long as the guard
    /// lives. `None` while the store writes of this node are fenced. The
    /// shards admit each object put, copy inside the store, delete and
    /// upload sweep through it.
    pub fn try_store_mutation(&self) -> Option<StoreMutation<'_>> {
        self.store_mutations
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state < STORE_MUTATIONS_FENCED - 1).then(|| state + 1)
            })
            .ok()
            .map(|_| StoreMutation(&self.store_mutations))
    }

    /// Fence or unfence the store writes of this node. True when no store
    /// mutation was in flight before the call.
    pub(crate) fn fence_store_mutations(&self, fenced: bool) -> bool {
        let before = if fenced {
            self.store_mutations
                .fetch_or(STORE_MUTATIONS_FENCED, Ordering::AcqRel)
        } else {
            self.store_mutations
                .fetch_and(!STORE_MUTATIONS_FENCED, Ordering::AcqRel)
        };
        before & !STORE_MUTATIONS_FENCED == 0
    }

    /// Fence or unfence the store writes of this node as its store duties
    /// do, for the tests of the shards that admit the mutations. True when
    /// no store mutation was in flight before the call.
    #[cfg(any(test, feature = "simulator"))]
    pub fn fence_store_mutations_for_tests(&self, fenced: bool) -> bool {
        self.fence_store_mutations(fenced)
    }

    /// Record whether the partitions of this node can read their remote
    /// segments back. False until set, which the server does once it gave
    /// them a store to read from.
    pub fn set_tiered_storage_ready(&self, ready: bool) {
        self.tiered_storage_ready.store(ready, Ordering::Release);
    }

    /// Whether this node can tier topics: [`Self::set_tiered_storage_ready`]
    /// last recorded true and the node passes the store identity check.
    /// Shard 0 reports it to the metadata primary, which admits a tiered
    /// topic only once every member reports true, and each shard stages
    /// evictions only while it holds.
    #[must_use]
    pub fn tiered_storage_ready(&self) -> bool {
        self.tiered_storage_ready.load(Ordering::Acquire) && self.store_identity_verified()
    }

    /// Record whether this node passes the store identity check: it read back
    /// its cluster's store identity object since it booted, and no check
    /// since found that object missing or changed. False until the server's
    /// identity check sets it. Each shard runs its uploads and object deletes
    /// only while it holds.
    pub fn set_store_identity_verified(&self, verified: bool) {
        self.store_identity_verified
            .store(verified, Ordering::Release);
    }

    /// Whether this node passes the store identity check, as
    /// [`Self::set_store_identity_verified`] last recorded it.
    #[must_use]
    pub fn store_identity_verified(&self) -> bool {
        self.store_identity_verified.load(Ordering::Acquire)
    }

    /// Record whether the last check that read this node's store identity
    /// object found it naming another cluster, or holding bytes no cluster
    /// wrote. False until the server's identity check sets it.
    pub fn set_store_claimed_by_another(&self, claimed: bool) {
        self.store_claimed_by_another
            .store(claimed, Ordering::Release);
    }

    /// Whether this node's store names another cluster, as
    /// [`Self::set_store_claimed_by_another`] last recorded it.
    #[must_use]
    pub fn store_claimed_by_another(&self) -> bool {
        self.store_claimed_by_another.load(Ordering::Acquire)
    }

    /// Record whether the geo topics of a lost cluster wait for their
    /// recovery from this node's store: the last check that read the store
    /// identity found it naming that cluster, and this node is told to
    /// recover it or holds topics restored from it. Before such a check, as
    /// after a restart while the store does not answer, whether this node is
    /// told to recover one or holds topics of an unfinished restore. False
    /// until the server's identity check sets it.
    pub fn set_origin_recovery_pending(&self, pending: bool) {
        self.origin_recovery_pending
            .store(pending, Ordering::Release);
    }

    /// Whether an origin recovery is under way, as
    /// [`Self::set_origin_recovery_pending`] last recorded it. The metadata
    /// primary then admits no placement operation and no voter change.
    #[must_use]
    pub fn origin_recovery_pending(&self) -> bool {
        self.origin_recovery_pending.load(Ordering::Acquire)
    }

    /// Mark an origin recovery run as actively executing until the returned
    /// guard drops. While held, placement coordination holds back new metadata
    /// voter changes without blocking placements that recovery waits for.
    #[must_use]
    pub fn begin_origin_recovery(&self) -> OriginRecoveryGuard<'_> {
        self.origin_recovery_running.store(true, Ordering::Release);
        OriginRecoveryGuard(&self.origin_recovery_running)
    }

    /// Whether an origin recovery run is actively executing on this node.
    #[must_use]
    pub fn origin_recovery_running(&self) -> bool {
        self.origin_recovery_running.load(Ordering::Acquire)
    }

    /// Record shard 0's current `is_applied_settled_primary` answer so peer
    /// shards can reject non-primary logins locally without messaging shard 0.
    pub fn set_applied_settled_primary_hint(&self, primary: bool) {
        self.applied_settled_primary_hint
            .store(primary, Ordering::Release);
    }

    /// Fast-path hint published by shard 0. `false` lets peer shards reject
    /// non-primary logins locally; `true` still confirms authoritatively on
    /// shard 0.
    #[must_use]
    pub fn applied_settled_primary_hint(&self) -> bool {
        self.applied_settled_primary_hint.load(Ordering::Acquire)
    }

    /// Arm admission for a multi-node process. `epoch` must use the bus clock;
    /// a newly constructed frontier has no credit, including after recovery.
    #[must_use]
    pub const fn with_partition_freshness(
        mut self,
        epoch: Instant,
        heartbeat_timeout: Duration,
    ) -> Self {
        self.partition_freshness = Some(PartitionFreshness {
            epoch,
            window: heartbeat_timeout.saturating_add(Self::PARTITION_FRESHNESS_MARGIN),
            until_ns: AtomicU64::new(0),
            awaited_since_ns: AtomicU64::new(0),
        });
        self
    }

    /// Size the wait of a partition request ahead of this frontier from
    /// config, as the server sizes `read_budget`.
    #[must_use]
    pub const fn with_partition_request_budget(mut self, budget: Duration) -> Self {
        self.partition_request_budget = budget;
        self
    }

    /// Unarmed single-node frontiers never require network evidence.
    #[must_use]
    pub fn partition_requests_allowed(&self, now: Instant) -> bool {
        self.storage_verified()
            && self.partition_freshness.as_ref().is_none_or(|freshness| {
                freshness.until_ns.load(Ordering::Acquire)
                    > duration_ns(now.saturating_duration_since(freshness.epoch))
            })
    }

    /// How long ago the last quorum credit ran out. `None` while it lasts and
    /// on an unarmed frontier. With no credit since the frontier was armed,
    /// cleared or its storage verified, the credit counts as run out one
    /// freshness window after that, and `None` while the storage is still
    /// unverified.
    #[must_use]
    pub fn partition_freshness_lapsed_for(&self, now: Instant) -> Option<Duration> {
        let freshness = self.partition_freshness.as_ref()?;
        let ran_out = self.partition_freshness_ran_out_ns(freshness)?;
        let elapsed = duration_ns(now.saturating_duration_since(freshness.epoch));
        (ran_out <= elapsed).then(|| Duration::from_nanos(elapsed - ran_out))
    }

    /// When the quorum credit ran out that is still out at `now`, which names
    /// the lapse: every later credit that runs out starts another. `None`
    /// whenever [`Self::partition_freshness_lapsed_for`] is.
    #[must_use]
    pub fn partition_freshness_ran_out_at(&self, now: Instant) -> Option<Instant> {
        let freshness = self.partition_freshness.as_ref()?;
        let ran_out = self.partition_freshness_ran_out_ns(freshness)?;
        let ran_out_at = freshness.epoch.checked_add(Duration::from_nanos(ran_out))?;
        (ran_out_at <= now).then_some(ran_out_at)
    }

    /// Publish only after the metadata represented by the evidence is applied.
    /// Release/Acquire carries that publication to every shard's admission gate.
    /// Older evidence cannot shorten credit across role or view changes.
    /// Returns true when this credit opens admission that was closed.
    pub fn credit_partition_freshness(&self, now: Instant, evidence_age: Duration) -> bool {
        if !self.storage_verified() {
            return false;
        }
        let Some(freshness) = self.partition_freshness.as_ref() else {
            return false;
        };
        let Some(remaining) = freshness.window.checked_sub(evidence_age) else {
            return false;
        };
        if remaining.is_zero() {
            return false;
        }
        let elapsed = now.saturating_duration_since(freshness.epoch);
        let previous = freshness.until_ns.fetch_max(
            duration_ns(elapsed.saturating_add(remaining)),
            Ordering::Release,
        );
        previous <= duration_ns(elapsed)
    }

    /// The oldest evidence [`Self::credit_partition_freshness`] still accepts.
    /// `None` on an unarmed frontier, which needs no network evidence. Shard 0
    /// uses it to drop freshness evidence that outran the window.
    #[must_use]
    pub fn partition_freshness_window(&self) -> Option<Duration> {
        self.partition_freshness
            .as_ref()
            .map(|freshness| freshness.window)
    }

    /// Drop the quorum credit at `now`, so partition requests stay closed
    /// until the next [`Self::credit_partition_freshness`]. Shard 0 calls it
    /// when the metadata group installs a new configuration. No-op on an
    /// unarmed frontier.
    pub fn clear_partition_freshness(&self, now: Instant) {
        if let Some(freshness) = &self.partition_freshness {
            freshness.await_credit_from(now);
            freshness.until_ns.store(0, Ordering::Release);
        }
    }

    /// How long a read may be held before it must fail retryable. Read by both
    /// planes' gates, which arm their own timers with it.
    #[must_use]
    pub const fn read_budget(&self) -> Duration {
        self.read_budget
    }

    /// How long a partition request ahead of this frontier may wait for it.
    /// Shorter than [`Self::read_budget`], because the wait holds back the
    /// requests that its connection sent after it.
    #[must_use]
    pub const fn partition_request_budget(&self) -> Duration {
        self.partition_request_budget
    }

    /// Highest metadata op this NODE has applied and published.
    #[must_use]
    pub fn get(&self) -> u64 {
        self.op.load(Ordering::Acquire)
    }

    /// Highest stream revision imported from recovery or transfer. A missing
    /// partition at or below it requires recovery rather than fresh bootstrap.
    #[cfg(any(test, feature = "simulator"))]
    pub fn recovered_revision(&self) -> u64 {
        self.recovered_revision.load(Ordering::Acquire)
    }

    pub(crate) fn record_recovery_revision(&self, revision: u64) {
        let _: u64 = self
            .recovered_revision
            .fetch_max(revision, Ordering::Release);
    }

    /// Publish `op` as applied and wake every read waiting at or below it.
    /// Monotone, so a lower value is a no-op and wakes nobody.
    ///
    /// Must run AFTER the apply's `publish()` and, on the commit path, in the
    /// same await-free region as `advance_commit_min`: a reader that sees the
    /// frontier must be guaranteed to see the op's effects.
    pub fn advance(&self, op: u64) {
        if self.op.fetch_max(op, Ordering::Release) >= op {
            return;
        }
        let woken = {
            let mut waiters = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
            let mut woken = Vec::new();
            waiters.entries.retain(|waiter| {
                if waiter.target > op {
                    return true;
                }
                woken.push(waiter.waker.clone());
                false
            });
            woken
        };
        // Woken OUTSIDE the guard: each waker's task deregisters through this
        // same mutex, so waking under it would hand every reader a lock the
        // commit path is still holding.
        for waker in woken {
            waker.wake();
        }
    }

    /// A future that completes once the frontier covers `target`.
    ///
    /// Event-driven, not polled: the commit path wakes it, so a read resumes on
    /// the commit it was waiting for rather than on the next tick. It has no
    /// deadline of its own -- the caller composes one, because the two read
    /// planes measure time differently (the shard bus timer, virtual under the
    /// simulator, against `compio::time`).
    pub const fn reached(&self, target: u64) -> Reached<'_> {
        Reached {
            frontier: self,
            target,
            id: None,
        }
    }

    /// Register a wait for `target` under `existing` (its id from an earlier
    /// poll, if any), or report that the frontier already covers it.
    ///
    /// One lock acquisition, released with the return: the re-read under it is
    /// what closes the race with [`Self::advance`], which bumps the op and only
    /// then takes this lock, so an advance landing between a caller's load and
    /// this call is one the wait would otherwise sleep through.
    fn register(&self, existing: Option<u64>, target: u64, waker: &Waker) -> Registered {
        let mut waiters = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
        if self.get() >= target {
            return Registered::Ready;
        }
        // Refresh rather than stack: a re-poll may arrive under a different
        // task (a `select` re-driven elsewhere), and two entries for one wait
        // would leak the first.
        let id = if let Some(waiter) =
            existing.and_then(|id| waiters.entries.iter_mut().find(|waiter| waiter.id == id))
        {
            waiter.waker.clone_from(waker);
            waiter.id
        } else {
            let id = waiters.next_id;
            waiters.next_id += 1;
            waiters.entries.push(Waiter {
                id,
                target,
                waker: waker.clone(),
            });
            id
        };
        drop(waiters);
        Registered::Waiting(id)
    }

    /// Drop the registration `id`, if it is still listed.
    fn deregister(&self, id: u64) {
        let mut waiters = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
        waiters.entries.retain(|waiter| waiter.id != id);
    }

    /// Waits currently parked. For tests: a wait that outlives its future is a
    /// leaked waker.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
            .len()
    }

    /// The point past the epoch of `freshness` at which the credit runs or
    /// ran out, in nanoseconds. `None` while the storage is unverified and no
    /// credit came since.
    fn partition_freshness_ran_out_ns(&self, freshness: &PartitionFreshness) -> Option<u64> {
        if !self.storage_verified() {
            return None;
        }
        let until = freshness.until_ns.load(Ordering::Acquire);
        if until != 0 {
            Some(until)
        } else {
            Some(
                freshness
                    .awaited_since_ns
                    .load(Ordering::Acquire)
                    .saturating_add(duration_ns(freshness.window)),
            )
        }
    }
}

impl PartitionFreshness {
    /// Count the wait for the next credit from `now`. Stored before the
    /// release that publishes the reason, so a reader that sees the reason
    /// also sees when the wait began.
    fn await_credit_from(&self, now: Instant) {
        self.awaited_since_ns.store(
            duration_ns(now.saturating_duration_since(self.epoch)),
            Ordering::Release,
        );
    }
}

fn duration_ns(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Outcome of registering a wait: nothing to wait for, or the id the wait is
/// listed under.
#[derive(Debug, Clone, Copy)]
enum Registered {
    Ready,
    Waiting(u64),
}

/// The wait [`AppliedFrontier::reached`] hands out. Deregisters on drop, so a
/// cancelled read (a dropped axum handler future, a closed socket) leaves no
/// waker behind.
#[derive(Debug)]
pub struct Reached<'a> {
    frontier: &'a AppliedFrontier,
    target: u64,
    id: Option<u64>,
}

impl Future for Reached<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        // Ahead of the registration, so the steady state (a frontier already
        // past the target) costs one load and never touches the lock.
        if this.frontier.get() >= this.target {
            return Poll::Ready(());
        }
        match this
            .frontier
            .register(this.id, this.target, context.waker())
        {
            Registered::Ready => Poll::Ready(()),
            Registered::Waiting(id) => {
                this.id = Some(id);
                Poll::Pending
            }
        }
    }
}

impl Drop for Reached<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.frontier.deregister(id);
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::AppliedFrontier;
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    #[test]
    fn given_a_store_mutation_when_the_node_is_fenced_should_wait_for_it_and_refuse_new_mutations()
    {
        let frontier = AppliedFrontier::default();
        let write = frontier.try_store_mutation().expect("writer active");
        assert!(!frontier.fence_store_mutations(true));
        assert!(frontier.try_store_mutation().is_none());
        drop(write);
        assert!(frontier.fence_store_mutations(true));
        assert!(frontier.try_store_mutation().is_none());
        frontier.fence_store_mutations(false);
        assert!(frontier.try_store_mutation().is_some());
    }

    #[test]
    fn given_each_tiering_flag_when_reading_readiness_should_need_both() {
        let frontier = AppliedFrontier::default();
        for (ready, verified) in [(false, false), (true, false), (false, true), (true, true)] {
            frontier.set_tiered_storage_ready(ready);
            frontier.set_store_identity_verified(verified);

            assert_eq!(
                frontier.tiered_storage_ready(),
                ready && verified,
                "ready {ready}, verified {verified}"
            );
        }
    }

    #[test]
    fn given_quorum_credit_when_the_deadline_arrives_should_expire_without_an_owner_tick() {
        let epoch = Instant::now();
        let heartbeat = Duration::from_secs(5);
        let frontier = AppliedFrontier::default().with_partition_freshness(epoch, heartbeat);
        assert!(!frontier.partition_requests_allowed(epoch));
        frontier.advance(13);
        frontier.credit_partition_freshness(epoch + Duration::from_secs(2), Duration::from_secs(1));
        let deadline = epoch + Duration::from_secs(9);
        assert!(
            frontier
                .partition_requests_allowed(deadline.checked_sub(Duration::from_nanos(1)).unwrap())
        );
        assert!(!frontier.partition_requests_allowed(deadline));
        assert!(!frontier.partition_requests_allowed(deadline + heartbeat));
    }

    #[test]
    fn given_quorum_credit_that_ran_out_when_asked_should_count_from_its_end() {
        let epoch = Instant::now();
        let frontier =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        assert_eq!(frontier.partition_freshness_lapsed_for(epoch), None);

        frontier.credit_partition_freshness(epoch, Duration::ZERO);
        let end = epoch + Duration::from_secs(8);
        assert_eq!(
            frontier
                .partition_freshness_lapsed_for(end.checked_sub(Duration::from_nanos(1)).unwrap()),
            None
        );
        assert_eq!(
            frontier.partition_freshness_lapsed_for(end + Duration::from_secs(2)),
            Some(Duration::from_secs(2))
        );

        assert_eq!(
            AppliedFrontier::default().partition_freshness_lapsed_for(end),
            None
        );
    }

    /// A voter change clears the credit and storage recovery keeps it
    /// closed. Shard 0 can hang before the next credit, so the node counts
    /// the credit as run out one window after either, as after a credit.
    #[test]
    fn given_no_credit_since_a_clear_or_a_verification_when_asked_should_count_one_window_after_it()
    {
        let epoch = Instant::now();
        let window = Duration::from_secs(8);
        let lapse = Duration::from_secs(2);
        let armed =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        assert_eq!(
            armed.partition_freshness_lapsed_for(epoch + window),
            Some(Duration::ZERO)
        );

        let cleared =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        cleared.credit_partition_freshness(epoch, Duration::ZERO);
        let clear = epoch + Duration::from_secs(4);
        cleared.clear_partition_freshness(clear);
        assert_eq!(
            cleared.partition_freshness_lapsed_for(
                (clear + window)
                    .checked_sub(Duration::from_nanos(1))
                    .unwrap()
            ),
            None
        );
        assert_eq!(
            cleared.partition_freshness_lapsed_for(clear + window + lapse),
            Some(lapse)
        );

        let verified =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        verified.begin_storage_verification();
        let verification = epoch + Duration::from_secs(30);
        assert_eq!(verified.partition_freshness_lapsed_for(verification), None);
        verified.finish_storage_verification(verification);
        assert_eq!(verified.partition_freshness_lapsed_for(verification), None);
        assert_eq!(
            verified.partition_freshness_lapsed_for(verification + window + lapse),
            Some(lapse)
        );
    }

    /// The start of a lapse stays put while the lapse lasts, and a credit
    /// that runs out later starts another.
    #[test]
    fn given_a_lapse_when_asked_when_the_credit_ran_out_should_name_it_until_the_next_credit() {
        let epoch = Instant::now();
        let window = Duration::from_secs(8);
        let frontier =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        let credited = epoch + Duration::from_secs(1);
        assert!(frontier.credit_partition_freshness(credited, Duration::ZERO));
        let ran_out = credited + window;
        assert_eq!(
            frontier.partition_freshness_ran_out_at(
                ran_out.checked_sub(Duration::from_nanos(1)).unwrap()
            ),
            None
        );
        assert_eq!(
            frontier.partition_freshness_ran_out_at(ran_out),
            Some(ran_out)
        );
        assert_eq!(
            frontier.partition_freshness_ran_out_at(ran_out + Duration::from_secs(30)),
            Some(ran_out)
        );

        let renewed = ran_out + Duration::from_secs(40);
        assert!(frontier.credit_partition_freshness(renewed, Duration::ZERO));
        assert_eq!(frontier.partition_freshness_ran_out_at(renewed), None);
        assert_eq!(
            frontier.partition_freshness_ran_out_at(renewed + window),
            Some(renewed + window)
        );
        assert_eq!(
            AppliedFrontier::default().partition_freshness_ran_out_at(renewed + window),
            None
        );
    }

    #[test]
    fn given_older_or_expired_evidence_when_credited_should_preserve_the_existing_deadline() {
        let epoch = Instant::now();
        let frontier =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        frontier.credit_partition_freshness(epoch + Duration::from_secs(2), Duration::ZERO);
        frontier.credit_partition_freshness(epoch + Duration::from_secs(3), Duration::from_secs(3));
        frontier.credit_partition_freshness(epoch + Duration::from_secs(4), Duration::from_secs(8));
        frontier.credit_partition_freshness(epoch + Duration::from_secs(5), Duration::from_secs(9));
        assert!(frontier.partition_requests_allowed(epoch + Duration::from_secs(9)));
        assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(10)));
        frontier
            .credit_partition_freshness(epoch + Duration::from_secs(11), Duration::from_secs(1));
        assert!(frontier.partition_requests_allowed(epoch + Duration::from_secs(17)));
        assert!(!frontier.partition_requests_allowed(epoch + Duration::from_secs(18)));
    }

    #[test]
    fn given_closed_admission_when_credited_should_report_only_the_credit_that_opens_it() {
        let epoch = Instant::now();
        let frontier =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        assert!(!frontier.credit_partition_freshness(epoch, Duration::from_secs(8)));
        assert!(
            frontier.credit_partition_freshness(epoch + Duration::from_secs(2), Duration::ZERO)
        );
        assert!(
            !frontier.credit_partition_freshness(epoch + Duration::from_secs(3), Duration::ZERO)
        );
        assert!(
            frontier.credit_partition_freshness(epoch + Duration::from_secs(12), Duration::ZERO)
        );
        assert!(!AppliedFrontier::default().credit_partition_freshness(epoch, Duration::ZERO));
    }

    #[test]
    fn given_unverified_storage_when_credited_should_open_admission_only_after_verification() {
        let epoch = Instant::now();
        let frontier =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        frontier.begin_storage_verification();
        assert!(!frontier.credit_partition_freshness(epoch, Duration::ZERO));
        frontier.finish_storage_verification(epoch);
        assert!(!frontier.partition_requests_allowed(epoch));
        let credited = epoch + Duration::from_secs(1);
        assert!(frontier.credit_partition_freshness(credited, Duration::ZERO));
        assert!(frontier.partition_requests_allowed(credited));
    }

    #[test]
    fn given_recovered_metadata_without_quorum_credit_when_multi_node_should_stay_closed() {
        let epoch = Instant::now();
        let single = AppliedFrontier::default();
        assert!(single.partition_requests_allowed(epoch + Duration::from_secs(60)));
        let restarted =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        restarted.advance(100);
        assert!(!restarted.partition_requests_allowed(epoch));
        assert!(!restarted.partition_requests_allowed(epoch + Duration::from_secs(60)));
    }

    /// A frontier already at or above the target is the steady state, and it
    /// must cost neither a wake nor a registration: a gate that parked here
    /// would put a commit's latency on every metadata read in the cluster.
    #[test]
    fn given_a_frontier_at_the_target_when_waiting_should_be_ready_without_registering() {
        let frontier = AppliedFrontier::default();
        frontier.advance(7);

        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        for target in [0, 7] {
            let mut wait = pin!(frontier.reached(target));
            assert_eq!(wait.as_mut().poll(&mut context), Poll::Ready(()));
        }
        assert_eq!(frontier.waiting(), 0, "a ready wait registers nothing");
    }

    /// The wait is what replaces the poll loop, so the advance has to be what
    /// wakes it: park below the target, advance past it, and the wait must be
    /// woken and complete without any intervening timer.
    #[test]
    fn given_a_parked_wait_when_the_frontier_advances_should_wake_and_complete() {
        let frontier = AppliedFrontier::default();
        let woken = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waker = futures::task::waker(Arc::new(FlagWaker {
            woken: Arc::clone(&woken),
        }));
        let mut context = Context::from_waker(&waker);

        let mut wait = pin!(frontier.reached(9));
        assert_eq!(wait.as_mut().poll(&mut context), Poll::Pending);
        assert_eq!(frontier.waiting(), 1);

        // Below the target: no wake, still parked.
        frontier.advance(8);
        assert!(!woken.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(frontier.waiting(), 1);

        frontier.advance(9);
        assert!(
            woken.load(std::sync::atomic::Ordering::Acquire),
            "the advance past the target must wake the parked read"
        );
        assert_eq!(
            frontier.waiting(),
            0,
            "a woken wait is off the list, so a later advance re-wakes nothing"
        );
        assert_eq!(wait.as_mut().poll(&mut context), Poll::Ready(()));
    }

    /// The commit path must not wake a reader while holding the lock that
    /// reader needs to deregister.
    #[test]
    fn given_an_advance_when_waking_should_not_hold_the_waiter_lock() {
        let frontier = Arc::new(AppliedFrontier::default());
        frontier.advance(4);
        assert_eq!(frontier.waiting(), 0, "an advance with nobody parked");

        // This waker re-enters the frontier's own lock, which is what a woken
        // reader does when it deregisters. Waking under the guard therefore
        // deadlocks this test outright rather than merely contending.
        let waker = futures::task::waker(Arc::new(ReentrantWaker {
            frontier: Arc::clone(&frontier),
        }));
        let mut context = Context::from_waker(&waker);
        let mut wait = pin!(frontier.reached(9));
        assert_eq!(wait.as_mut().poll(&mut context), Poll::Pending);

        frontier.advance(9);
        assert_eq!(frontier.waiting(), 0, "the woken wait is off the list");
        assert_eq!(wait.as_mut().poll(&mut context), Poll::Ready(()));
    }

    /// A re-poll must not stack a second registration, and a dropped wait must
    /// take its waker with it: an HTTP read is cancelled whenever its client
    /// disconnects mid-wait, and a leaked waker would be a leak per disconnect.
    #[test]
    fn given_a_repolled_wait_when_dropped_should_leave_no_registration() {
        let frontier = AppliedFrontier::default();
        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        {
            let mut wait = pin!(frontier.reached(9));
            assert_eq!(wait.as_mut().poll(&mut context), Poll::Pending);
            assert_eq!(wait.as_mut().poll(&mut context), Poll::Pending);
            assert_eq!(frontier.waiting(), 1, "a re-poll refreshes, never stacks");
        }
        assert_eq!(frontier.waiting(), 0, "a dropped wait deregisters");
    }

    /// Each wait is listed under its own id, so cancelling one read must not
    /// take the registration of another read with it.
    #[test]
    fn given_two_parked_waits_when_one_is_dropped_should_still_wake_the_other() {
        let frontier = AppliedFrontier::default();
        let flag_waker = || {
            let woken = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let waker = futures::task::waker(Arc::new(FlagWaker {
                woken: Arc::clone(&woken),
            }));
            (woken, waker)
        };
        let (_, cancelled_waker) = flag_waker();
        let (woken, kept_waker) = flag_waker();
        let mut kept = pin!(frontier.reached(6));
        {
            let mut cancelled = pin!(frontier.reached(5));
            assert_eq!(
                cancelled
                    .as_mut()
                    .poll(&mut Context::from_waker(&cancelled_waker)),
                Poll::Pending
            );
            assert_eq!(
                kept.as_mut().poll(&mut Context::from_waker(&kept_waker)),
                Poll::Pending
            );
            assert_eq!(frontier.waiting(), 2);
        }
        assert_eq!(frontier.waiting(), 1, "only the dropped wait deregisters");

        frontier.advance(6);
        assert!(woken.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(
            kept.as_mut().poll(&mut Context::from_waker(&kept_waker)),
            Poll::Ready(())
        );
    }

    #[test]
    fn given_a_store_claim_when_recorded_should_read_back_the_last_value() {
        let frontier = AppliedFrontier::default();
        assert!(!frontier.store_claimed_by_another());
        frontier.set_store_claimed_by_another(true);
        assert!(frontier.store_claimed_by_another());
        frontier.set_store_claimed_by_another(false);
        assert!(!frontier.store_claimed_by_another());
    }

    #[test]
    fn given_recovered_revisions_when_recorded_should_keep_the_highest() {
        let frontier = AppliedFrontier::default();
        assert_eq!(frontier.recovered_revision(), 0);
        frontier.record_recovery_revision(7);
        assert_eq!(frontier.recovered_revision(), 7);
        frontier.record_recovery_revision(3);
        assert_eq!(frontier.recovered_revision(), 7);
    }

    #[test]
    fn given_quorum_credit_when_cleared_should_close_admission_until_credited_again() {
        let epoch = Instant::now();
        let frontier =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        let now = epoch + Duration::from_secs(2);
        assert!(
            frontier.credit_partition_freshness(epoch + Duration::from_secs(1), Duration::ZERO)
        );
        assert!(frontier.partition_requests_allowed(now));

        frontier.clear_partition_freshness(now);
        assert!(!frontier.partition_requests_allowed(now));
        assert!(
            frontier.credit_partition_freshness(now, Duration::ZERO),
            "the next credit opens the closed admission again"
        );
        assert!(frontier.partition_requests_allowed(now));
    }

    #[test]
    fn given_credited_frontier_when_storage_becomes_unverified_should_report_no_lapse() {
        let epoch = Instant::now();
        let frontier =
            AppliedFrontier::default().with_partition_freshness(epoch, Duration::from_secs(5));
        assert!(frontier.credit_partition_freshness(epoch, Duration::ZERO));
        let past_expiry = epoch + Duration::from_secs(10);
        assert!(
            frontier
                .partition_freshness_lapsed_for(past_expiry)
                .is_some()
        );

        frontier.begin_storage_verification();
        assert_eq!(frontier.partition_freshness_lapsed_for(past_expiry), None);
        assert_eq!(frontier.partition_freshness_ran_out_at(past_expiry), None);
    }

    #[test]
    fn given_new_frontier_when_toggling_applied_settled_primary_hint_should_reflect_latest_value() {
        let frontier = AppliedFrontier::default();
        assert!(!frontier.applied_settled_primary_hint());

        frontier.set_applied_settled_primary_hint(true);
        assert!(frontier.applied_settled_primary_hint());

        frontier.set_applied_settled_primary_hint(false);
        assert!(!frontier.applied_settled_primary_hint());
    }

    /// Stands in for a woken reader: waking takes the frontier's waiter lock,
    /// exactly as the woken task's `deregister` does.
    struct ReentrantWaker {
        frontier: Arc<AppliedFrontier>,
    }

    impl futures::task::ArcWake for ReentrantWaker {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            let _parked = arc_self.frontier.waiting();
        }
    }

    struct FlagWaker {
        woken: Arc<std::sync::atomic::AtomicBool>,
    }

    impl futures::task::ArcWake for FlagWaker {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self
                .woken
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}
