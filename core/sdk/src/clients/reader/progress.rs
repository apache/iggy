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

mod uncertain_stores;

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use dashmap::DashMap;
use dashmap::mapref::one::RefMut;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    AutoCommit, Checkpoint, Client, CommitEvery, CommitPolicy, Consumer, ConsumerKind,
    ConsumerOffsetClient, Identifier, IggyError, PollOptions, PolledMessages, PollingKind,
    PollingStrategy, ReaderStamp, binary_deadline_in_force,
};
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::{Instant, sleep_until, timeout_at};
use tracing::{error, warn};

use uncertain_stores::{PendingUncertainStore, UncertainStores};

use super::ORDERING;
use super::worker::{lasting_refusal, permanent_refusal, transient_refusal};
use crate::client_wrappers::client_wrapper::{ClientWrapper, PollProbe};
use crate::driver::{OperationDriver, STORE_DEADLINE, operation_deadline, with_deadline};

/// Reader ids start at 1, so no reader shares an id within the process.
static NEXT_READER: AtomicU64 = AtomicU64::new(1);

tokio::task_local! {
    /// Set for the writes of a close: the instant at which its budget ends. Then no read for
    /// the owner starts, so each write of the close that did not go yet still goes, under its
    /// own request timeout. Every other write retries its read for the owner until the close
    /// starts, until its caller drops it, or until a deadline in force.
    static CLOSE_BUDGET_END: Instant;
}

/// Runs the writes of a close, so the end of `budget` ends the retries of their reads for the
/// owner.
pub fn in_close<F: Future>(budget: Instant, writes: F) -> impl Future<Output = F::Output> {
    CLOSE_BUDGET_END.scope(budget, writes)
}

#[derive(Clone, Copy)]
enum OffsetMutation {
    Store { partition_id: u32, offset: u64 },
    StorePosition(Checkpoint),
    Delete { partition_id: Option<u32> },
    DeletePosition(Checkpoint),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteKind {
    Commit,
    Reposition,
    Held(u64),
}

/// What a reader delivered, counted and committed, its blocked partitions and the generations
/// of its partitions. The fetch loop, the reader handle and `IggyConsumer` share it.
pub struct Progress {
    client: IggyRwLock<ClientWrapper>,
    consumer: Arc<Consumer>,
    stream: Arc<Identifier>,
    topic: Arc<Identifier>,
    reader: u64,
    /// Set for `CommitPolicy::Auto`.
    auto: Option<AutoCommit>,
    /// The last message that the application took from each partition.
    delivered: DashMap<u32, Checkpoint>,
    /// With `CommitPolicy::Auto`: the latest counted message of each partition.
    counted: DashMap<u32, Counted>,
    /// Counted positions of partitions that a rebalance takes away, stored before the counted
    /// ones of the next flush.
    retiring: Mutex<Vec<Checkpoint>>,
    /// Wakes the store task of the reader when a count makes a store due.
    due: Notify,
    /// The offset that this reader believes the server holds for each partition.
    committed: DashMap<u32, Checkpoint>,
    /// The operation of an unknown outcome that blocks the progress of a partition until the
    /// caller abandons it.
    blocked: DashMap<u32, u64>,
    /// Blocks discovered on offset writes that the fetch loop must surface once as `ReadError`.
    pending_blocks: Mutex<Vec<(u32, u64)>>,
    /// Per-partition lock serializing monotonic `commit` and `flush_counted` checks and stores.
    commit_lanes: DashMap<u32, Arc<tokio::sync::Mutex<()>>>,
    /// With `OnRead`: the first offset of a committed section that did not decode.
    undecoded: DashMap<u32, Checkpoint>,
    /// The owner generations that the reads of each partition named.
    owners: DashMap<u32, Owners>,
    /// One lock, so a seek and its generation appear together.
    generations: Mutex<Generations>,
    /// Bumped under the lock before each change of a generation.
    generation_changes: AtomicU64,
    has_unverified_owners: AtomicBool,
    /// Wakes a seek when the fetch loop answers the hold of its partition, when a hold ends, and
    /// when the fetch loop ends.
    quiet: Notify,
    /// Wakes the fetch loop of the reader.
    pub(super) wake: Arc<Notify>,
    /// Set by a write refused as not owned, so the fetch loop refreshes the assignment at once.
    refresh_requested: AtomicBool,
    /// The pause before a read again after a transient refusal.
    retry_interval: Duration,
    /// True once the reader closes or drops. Then only a write of the close retries its read
    /// for the owner.
    stopping: watch::Sender<bool>,
    pub(super) close_deadline: OnceLock<Instant>,
    pub(super) unresolved_probes: OnceLock<BTreeMap<u32, u64>>,
}

#[derive(Clone, Copy)]
struct Counted {
    checkpoint: Checkpoint,
    /// The messages counted since the last store of the partition.
    since_store: u32,
}

/// The owners that the reads of a partition named. A session change installs the owner again
/// under a higher generation, so the owners up to `stale` belong to earlier sessions.
#[derive(Clone, Copy, Default)]
struct Owners {
    seen: u64,
    stale: u64,
    /// Exact non-stale owner context verified against the server's stored offset for the current
    /// assignment, reused by subsequent stores without another probe or lookup.
    verified: Option<PartitionContext>,
}

/// What this reader has observed, stored, or may have stored on a partition during its current
/// assignment. Used to tell a harmless owner change from another member making progress.
#[derive(Clone, Default)]
struct OwnershipRecord {
    stored: Option<StoredOffset>,
    uncertain_stores: UncertainStores,
    uncertain_read: Option<UncertainRead>,
}

#[derive(Clone)]
struct UncertainRead {
    range: RangeInclusive<u64>,
    operation: u64,
}

#[derive(Clone, Copy)]
enum StoredOffset {
    Exact(u64),
    // A trim can raise a Next read to the first retained offset without moving the stored offset.
    Before(u64),
}

impl OwnershipRecord {
    fn confirmed(stored: Option<u64>) -> Self {
        Self {
            stored: stored.map(StoredOffset::Exact),
            ..Self::default()
        }
    }

    fn allows(&self, server_stored: Option<u64>) -> bool {
        if self.uncertain_stores.contains(server_stored) {
            return true;
        }
        let Some(offset) = server_stored else {
            return !matches!(self.stored, Some(StoredOffset::Exact(_)));
        };
        self.stored.is_some_and(|stored| match stored {
            StoredOffset::Exact(known) => offset == known,
            StoredOffset::Before(first) => offset < first,
        }) || self
            .uncertain_read
            .as_ref()
            .is_some_and(|read| read.range.contains(&offset))
    }

    /// Returns the lost read's operation ID when `stored_offset` lies past the untrimmed
    /// `uncertain_read` estimate, yet a retention trim up to `first_retained` could also have
    /// shifted the lost read so that it committed `stored_offset`.
    fn trimmed_read_matches(&self, stored_offset: u64, first_retained: Option<u64>) -> Option<u64> {
        let uncertain = self.uncertain_read.as_ref()?;
        if stored_offset <= *uncertain.range.end() {
            return None;
        }
        let delta = uncertain
            .range
            .end()
            .saturating_sub(*uncertain.range.start());
        let trim_explains = first_retained.is_none_or(|first| {
            first > *uncertain.range.start() && stored_offset <= first.saturating_add(delta)
        });
        trim_explains.then_some(uncertain.operation)
    }
}

enum OwnerResolution {
    Ready(OffsetMutation, Option<u64>),
    AssignmentEnded,
    Failed(IggyError),
}

/// Outcome of verifying a group partition's stored offset after an ownership change.
pub enum OwnerVerifyResult {
    /// Ownership matched this reader's progress, or verification is no longer pending.
    Verified,
    /// A store or delete ran concurrently with the lookup, so the worker keeps verification
    /// pending and retries on the next turn.
    Retry,
    /// Another member advanced the stored offset; the assignment ended with the returned
    /// generation.
    Ended(u64),
}

/// Restores failed or unprocessed retiring checkpoints if [`Progress::flush_counted`] fails or
/// is cancelled before finishing, so a subsequent final flush retries them.
struct RetiringRestoreGuard<'a> {
    progress: &'a Progress,
    pending: VecDeque<Checkpoint>,
    failed: Vec<Checkpoint>,
}

impl Drop for RetiringRestoreGuard<'_> {
    fn drop(&mut self) {
        if self.pending.is_empty() && self.failed.is_empty() {
            return;
        }
        let mut retiring = self.progress.retiring_guard();
        retiring.extend(self.failed.drain(..));
        retiring.extend(self.pending.drain(..));
    }
}

#[derive(Clone, Copy, Default)]
struct StoreActivity {
    active: usize,
    seq: u64,
}

struct StoreActivityGuard<'a> {
    progress: &'a Progress,
    partition: u32,
}

impl Drop for StoreActivityGuard<'_> {
    fn drop(&mut self) {
        let mut generations = self.progress.generations();
        let entry = generations
            .store_activity
            .entry(self.partition)
            .or_default();
        entry.active = entry.active.saturating_sub(1);
        entry.seq = entry.seq.wrapping_add(1);
        let wake = entry.active == 0 && generations.unverified_owners.contains(&self.partition);
        drop(generations);
        if wake {
            self.progress.wake.notify_one();
        }
    }
}

#[derive(Default)]
struct Generations {
    last: u64,
    /// Rises at each session change.
    session: u64,
    current: BTreeMap<u32, u64>,
    /// The generation that started the current assignment of each partition. A partition that
    /// leaves and comes back starts a new assignment, so a lower generation belongs to an
    /// earlier one.
    joined: BTreeMap<u32, u64>,
    seeks: BTreeMap<u32, PollingStrategy>,
    /// The generation that the last seek of each partition started.
    sought: BTreeMap<u32, u64>,
    /// With `OnRead`: the partitions whose reads a seek holds while it writes their stored
    /// offset.
    held: BTreeMap<u32, Held>,
    /// The close started, so a seek that starts its writes now would write beside its rewind.
    closed: bool,
    /// A fetch loop runs, which answers the holds.
    reading: bool,
    lost_writes: Vec<LostWrite>,
    /// The stored offset from before the first seek write with an unknown outcome of each
    /// partition, `None` inside when the server held none. The close puts it back while no
    /// batch and no delivered message of the partition decide its rewind, and the partition did
    /// not leave the assignment since.
    restores: BTreeMap<u32, Option<u64>>,
    /// The partitions that stopped because the server lost the history of their position. Until
    /// a seek, the last delivered message of such a partition names that history.
    lost_histories: BTreeSet<u32>,
    /// Per-partition ownership progress for the current assignment.
    ownership: BTreeMap<u32, OwnershipRecord>,
    /// Group partitions whose owner became stale and whose stored offset has not yet been
    /// verified against `ownership`.
    unverified_owners: BTreeSet<u32>,
    /// Per-partition store/delete activity sequence used to reject owner-verification lookups
    /// that raced with an offset write.
    store_activity: BTreeMap<u32, StoreActivity>,
}

/// The state of the hold that a seek has on the reads of its partition.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Held {
    /// The fetch loop did not answer the hold yet.
    Taken,
    /// The fetch loop holds the reads, and no read that can commit is in flight.
    Quiet,
    /// As `Quiet`, and the position named no offset when the fetch loop answered.
    QuietUnnamed,
    /// The writes of the seek started, so the close waits for them.
    Writing,
}

/// A seek write with an unknown outcome that the fetch loop did not take yet.
pub struct LostWrite {
    pub(crate) partition: u32,
    /// The generation of the partition at the write.
    pub(crate) generation: u64,
    /// For a seek that looked it up: the stored offset from before the write, `None` inside
    /// when the server held none.
    #[expect(
        clippy::option_option,
        reason = "the outer None means that the seek did not look the offset up, the inner None that the server held none"
    )]
    pub(crate) before: Option<Option<u64>>,
}

impl Progress {
    pub(crate) fn new(
        client: IggyRwLock<ClientWrapper>,
        consumer: Arc<Consumer>,
        stream: Arc<Identifier>,
        topic: Arc<Identifier>,
        commit: CommitPolicy,
        retry_interval: Duration,
    ) -> Self {
        Self {
            client,
            consumer,
            stream,
            topic,
            reader: NEXT_READER.fetch_add(1, Ordering::Relaxed),
            auto: match commit {
                CommitPolicy::Auto(auto) => Some(auto),
                CommitPolicy::Manual | CommitPolicy::OnRead => None,
            },
            delivered: DashMap::new(),
            counted: DashMap::new(),
            retiring: Mutex::new(Vec::new()),
            due: Notify::new(),
            committed: DashMap::new(),
            blocked: DashMap::new(),
            pending_blocks: Mutex::new(Vec::new()),
            commit_lanes: DashMap::new(),
            undecoded: DashMap::new(),
            owners: DashMap::new(),
            generations: Mutex::new(Generations::default()),
            generation_changes: AtomicU64::new(0),
            has_unverified_owners: AtomicBool::new(false),
            quiet: Notify::new(),
            wake: Arc::new(Notify::new()),
            refresh_requested: AtomicBool::new(false),
            retry_interval,
            stopping: watch::Sender::new(false),
            close_deadline: OnceLock::new(),
            unresolved_probes: OnceLock::new(),
        }
    }

    /// The id that the stamps of this reader carry.
    pub(crate) const fn reader(&self) -> u64 {
        self.reader
    }

    pub(crate) const fn stamp(&self, generation: u64) -> ReaderStamp {
        ReaderStamp {
            reader: self.reader,
            generation,
        }
    }

    pub(crate) fn generation(&self, partition: u32) -> Option<u64> {
        self.generations().current.get(&partition).copied()
    }

    /// Whether a read of `generation` still counts. With `OnRead`, the server stored the offset
    /// of a read, so a read of a revoked or reassigned partition still counts. Only a seek drops
    /// what was read before it.
    pub(crate) fn keeps(&self, partition: u32, generation: u64, on_read: bool) -> bool {
        let generations = self.generations();
        if generations.current.get(&partition) == Some(&generation) {
            return true;
        }
        on_read
            && generations
                .sought
                .get(&partition)
                .is_none_or(|sought| generation >= *sought)
    }

    /// Rises before any answer of [`Self::keeps`] changes, so a caller that sees the same count
    /// can keep its earlier answer.
    pub(crate) fn generation_changes(&self) -> u64 {
        self.generation_changes.load(ORDERING)
    }

    /// Starts a new generation for each partition of `assigned` outside `staying`, and forgets
    /// the other partitions with their pending seeks and restore points. Returns the generations
    /// of `assigned`. Both lists are sorted.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the returned generations are read under the lock that changed them"
    )]
    pub(crate) fn assign(&self, assigned: &[u32], staying: &[u32]) -> BTreeMap<u32, u64> {
        let mut guard = self.generations_mut();
        let generations = &mut *guard;
        generations
            .current
            .retain(|partition, _| assigned.binary_search(partition).is_ok());
        generations
            .joined
            .retain(|partition, _| assigned.binary_search(partition).is_ok());
        generations
            .seeks
            .retain(|partition, _| staying.binary_search(partition).is_ok());
        // Another member can have read a partition that left, so its return must not move the
        // offset back over that progress.
        generations
            .restores
            .retain(|partition, _| staying.binary_search(partition).is_ok());
        // The fetch loop drops the stop of a partition outside `staying`.
        generations
            .lost_histories
            .retain(|partition| staying.binary_search(partition).is_ok());
        generations
            .ownership
            .retain(|partition, _| staying.binary_search(partition).is_ok());
        generations
            .unverified_owners
            .retain(|partition| staying.binary_search(partition).is_ok());
        for partition in assigned {
            if staying.binary_search(partition).is_err()
                || !generations.current.contains_key(partition)
            {
                generations.last += 1;
                let _: Option<u64> = generations.current.insert(*partition, generations.last);
                let _: Option<u64> = generations.joined.insert(*partition, generations.last);
                let _: Option<OwnershipRecord> = generations.ownership.remove(partition);
                let _: bool = generations.unverified_owners.remove(partition);
            }
        }
        self.has_unverified_owners
            .store(!generations.unverified_owners.is_empty(), ORDERING);
        generations.current.clone()
    }

    /// Ends the current assignment of `partition` (if it still matches `expected_assignment`)
    /// after observing that another member advanced the stored offset. Starts a fresh generation
    /// and clears stale assignment state so old checkpoints and close rewinds cannot overwrite
    /// the other member's progress.
    fn end_assignment(
        &self,
        partition: u32,
        expected_assignment: Option<u64>,
        stored: Option<u64>,
        resume: Option<PollingStrategy>,
    ) -> Option<u64> {
        self.end_assignment_locked(
            self.generations_mut(),
            partition,
            expected_assignment,
            stored,
            resume,
        )
    }

    fn end_assignment_locked(
        &self,
        mut generations: MutexGuard<'_, Generations>,
        partition: u32,
        expected_assignment: Option<u64>,
        stored: Option<u64>,
        resume: Option<PollingStrategy>,
    ) -> Option<u64> {
        if expected_assignment.is_some()
            && generations.joined.get(&partition).copied() != expected_assignment
        {
            return None;
        }
        generations.last += 1;
        let next = generations.last;
        let _: Option<u64> = generations.current.insert(partition, next);
        let _: Option<u64> = generations.joined.insert(partition, next);
        if let Some(start) = resume {
            let _: Option<PollingStrategy> = generations.seeks.insert(partition, start);
        } else {
            let _: Option<PollingStrategy> = generations.seeks.remove(&partition);
        }
        let _: Option<Option<u64>> = generations.restores.remove(&partition);
        let _: bool = generations.lost_histories.remove(&partition);
        let _: Option<OwnershipRecord> = generations
            .ownership
            .insert(partition, OwnershipRecord::confirmed(stored));
        self.owner_verified(&mut generations, partition);
        drop(generations);
        self.forget_undecoded(partition);
        if let Some(mut owners) = self.owners.get_mut(&partition) {
            owners.verified = None;
        }
        self.request_refresh();
        Some(next)
    }

    pub(crate) fn observe_initial_stored(&self, partition: u32, stored: Option<u64>) {
        self.observe_initial(partition, OwnershipRecord::confirmed(stored));
    }

    pub(crate) fn observe_next_start(&self, partition: u32, first: u64) {
        self.observe_initial(
            partition,
            OwnershipRecord {
                stored: Some(StoredOffset::Before(first)),
                ..OwnershipRecord::default()
            },
        );
    }

    fn observe_initial(&self, partition: u32, record: OwnershipRecord) {
        if self.consumer.kind == ConsumerKind::ConsumerGroup {
            let _: &mut OwnershipRecord = self
                .generations()
                .ownership
                .entry(partition)
                .or_insert(record);
        }
    }

    pub(crate) fn record_uncertain_read(
        &self,
        partition: u32,
        range: RangeInclusive<u64>,
        operation: u64,
    ) {
        if self.consumer.kind == ConsumerKind::ConsumerGroup {
            self.generations()
                .ownership
                .entry(partition)
                .or_default()
                .uncertain_read = Some(UncertainRead { range, operation });
        }
    }

    /// Whether the fetch loop should verify the stored offset of `partition` before continuing
    /// to read from a saved `Offset` position after an ownership change.
    pub(crate) fn needs_owner_verification(&self, partition: u32) -> bool {
        self.has_unverified_owners.load(ORDERING)
            && self.generations().unverified_owners.contains(&partition)
    }

    /// Returns the store sequence token for spawning an owner-verification lookup on `partition`,
    /// or `None` while an offset store or delete is currently in flight for `partition`.
    pub(crate) fn owner_verify_token(&self, partition: u32) -> Option<u64> {
        let generations = self.generations();
        if !generations.unverified_owners.contains(&partition) {
            return None;
        }
        let activity = generations
            .store_activity
            .get(&partition)
            .copied()
            .unwrap_or_default();
        drop(generations);
        (activity.active == 0).then_some(activity.seq)
    }

    fn begin_store_activity(&self, partition: u32) -> Option<StoreActivityGuard<'_>> {
        if self.consumer.kind != ConsumerKind::ConsumerGroup {
            return None;
        }
        let mut generations = self.generations();
        let entry = generations.store_activity.entry(partition).or_default();
        entry.active = entry.active.saturating_add(1);
        entry.seq = entry.seq.wrapping_add(1);
        drop(generations);
        Some(StoreActivityGuard {
            progress: self,
            partition,
        })
    }

    /// Checks a stored offset lookup run by the worker after an ownership change. Drops the
    /// answer and asks the worker to retry if an offset store or delete ran concurrently.
    pub(crate) fn verify_owner_offset(
        &self,
        partition: u32,
        generation: u64,
        expected_seq: u64,
        stored: Option<u64>,
    ) -> OwnerVerifyResult {
        let mut generations = self.generations();
        if generations.current.get(&partition).copied() != Some(generation)
            || !generations.unverified_owners.contains(&partition)
        {
            return OwnerVerifyResult::Verified;
        }
        let activity = generations
            .store_activity
            .get(&partition)
            .copied()
            .unwrap_or_default();
        if activity.active > 0 || activity.seq != expected_seq {
            return OwnerVerifyResult::Retry;
        }
        let matches = generations
            .ownership
            .get(&partition)
            .is_none_or(|record| record.allows(stored));
        if matches {
            self.owner_verified(&mut generations, partition);
            return OwnerVerifyResult::Verified;
        }
        let assignment = generations.joined.get(&partition).copied();
        let _: u64 = self.generation_changes.fetch_add(1, ORDERING);
        self.end_assignment_locked(generations, partition, assignment, stored, None)
            .map_or(OwnerVerifyResult::Verified, OwnerVerifyResult::Ended)
    }

    fn stored_matches_ours(
        &self,
        partition: u32,
        assignment: Option<u64>,
        stored: Option<u64>,
    ) -> bool {
        let generations = self.generations();
        if assignment.is_some() && generations.joined.get(&partition).copied() != assignment {
            return false;
        }
        generations
            .ownership
            .get(&partition)
            .is_none_or(|record| record.allows(stored))
    }

    pub(crate) fn record_committed_read(&self, partition: u32, offset: u64) {
        self.record_stored_value(partition, Some(offset));
    }

    fn record_stored_value(&self, partition: u32, offset: Option<u64>) {
        if self.consumer.kind == ConsumerKind::ConsumerGroup {
            let _: Option<OwnershipRecord> = self
                .generations()
                .ownership
                .insert(partition, OwnershipRecord::confirmed(offset));
        }
    }

    fn record_uncertain_store_value(&self, partition: u32, offset: Option<u64>) {
        if self.consumer.kind == ConsumerKind::ConsumerGroup {
            let _: bool = self
                .generations()
                .ownership
                .entry(partition)
                .or_default()
                .uncertain_stores
                .insert(offset);
        }
    }

    /// The generation that started the current assignment of `partition`, if `stamp` belongs to
    /// that assignment. No stamp counts as one of the current assignment.
    fn assignment(&self, partition: u32, stamp: Option<ReaderStamp>) -> Option<u64> {
        let joined = self.generations().joined.get(&partition).copied()?;
        stamp
            .is_none_or(|stamp| stamp.generation >= joined)
            .then_some(joined)
    }

    /// Asks the fetch loop to refresh the assignment at once.
    fn request_refresh(&self) {
        self.refresh_requested.store(true, ORDERING);
        self.wake.notify_one();
    }

    /// Whether a write asked for a refresh of the assignment since the last call.
    pub(crate) fn take_refresh(&self) -> bool {
        self.refresh_requested.swap(false, ORDERING)
    }

    /// The reader closes or drops, which ends the retries of each write outside the close: a
    /// write of the application, a seek that finishes after its caller dropped it, and an `Auto`
    /// store. So no such write goes again beside the close, and the close does not wait for one
    /// without end. Their refusal stands.
    pub(crate) fn stop_retries(&self) {
        let _: bool = self.stopping.send_replace(true);
    }

    /// Resolves once the retries of the read for the owner of a write end: at the end of the
    /// budget for a write of the close, and once the reader closes or drops for every other
    /// write.
    async fn cancelled(&self) {
        match CLOSE_BUDGET_END.try_get() {
            // A sleep past its deadline can wait for the next turn of the timer, and a read
            // would start before it.
            Ok(budget) if Instant::now() < budget => sleep_until(budget).await,
            Ok(_) => {}
            Err(_) => {
                let mut stopping = self.stopping.subscribe();
                // The sender lives as long as the progress.
                let _: Option<watch::Ref<'_, bool>> =
                    stopping.wait_for(|stopping| *stopping).await.ok();
            }
        }
    }

    /// Records the owner generation that a read of `partition` named.
    pub(crate) fn see_owner(&self, partition: u32, context: PartitionContext) {
        let mut owners = self.owners.entry(partition).or_default();
        owners.seen = owners.seen.max(context.owner_generation);
        if context.owner_generation > owners.stale
            && owners
                .verified
                .is_some_and(|verified| verified.owner_generation < context.owner_generation)
        {
            owners.verified = None;
        }
    }

    fn see_verified_owner(&self, partition: u32, context: PartitionContext) {
        let mut owners = self.owners.entry(partition).or_default();
        owners.seen = owners.seen.max(context.owner_generation);
        if context.owner_generation > 0 {
            owners.stale = owners.stale.min(context.owner_generation - 1);
        }
        owners.verified = Some(context);
        drop(owners);
        self.owner_verified(&mut self.generations(), partition);
    }

    fn owner_verified(&self, generations: &mut Generations, partition: u32) {
        if generations.unverified_owners.remove(&partition)
            && generations.unverified_owners.is_empty()
        {
            self.has_unverified_owners.store(false, ORDERING);
        }
    }

    fn require_verification(&self, generations: &mut Generations, partition: u32) {
        if generations.current.contains_key(&partition)
            && generations.unverified_owners.insert(partition)
        {
            self.has_unverified_owners.store(true, ORDERING);
        }
    }

    /// Last non-zero owner generation seen on `partition`.
    pub(crate) fn last_seen_owner(&self, partition: u32) -> u64 {
        self.owners.get(&partition).map_or(0, |owners| owners.seen)
    }

    /// After a session change, the server installs the owner of each partition again under a
    /// higher generation. The owners that the reads named so far are stale, and a seek write in
    /// flight changes nothing.
    pub(crate) fn lose_owners(&self) {
        let mut to_verify = Vec::new();
        for mut owners in self.owners.iter_mut() {
            owners.stale = owners.seen;
            owners.verified = None;
            if owners.seen > 0 {
                to_verify.push(*owners.key());
            }
        }
        let mut generations = self.generations_mut();
        generations.session += 1;
        if self.consumer.kind == ConsumerKind::ConsumerGroup {
            for partition in to_verify {
                self.require_verification(&mut generations, partition);
            }
        }
        drop(generations);
    }

    /// After a not-owned refusal of a read, the server can have installed the owner of
    /// `partition` again under a higher generation, as after a session change.
    pub(crate) fn lose_owner(&self, partition: u32) {
        let had_owner = if let Some(mut owners) = self.owners.get_mut(&partition) {
            owners.stale = owners.seen;
            owners.verified = None;
            owners.seen > 0
        } else {
            false
        };
        if had_owner && self.consumer.kind == ConsumerKind::ConsumerGroup {
            self.require_verification(&mut self.generations(), partition);
        }
    }

    /// Marks owners up to `rejected_owner` (or up to `seen` when `rejected_owner == 0`) stale
    /// after a not-owned refusal, without clobbering a newer generation already seen by reads.
    fn lose_owner_at(&self, partition: u32, rejected_owner: u64) {
        if rejected_owner == 0 {
            self.lose_owner(partition);
            return;
        }
        let had_owner = if let Some(mut owners) = self.owners.get_mut(&partition) {
            owners.stale = owners.stale.max(rejected_owner);
            if owners
                .verified
                .is_some_and(|verified| verified.owner_generation <= owners.stale)
            {
                owners.verified = None;
            }
            owners.seen > 0
        } else {
            false
        };
        if had_owner && self.consumer.kind == ConsumerKind::ConsumerGroup {
            self.require_verification(&mut self.generations(), partition);
        }
    }

    /// Whether `context` names an owner from before the last session change or not-owned
    /// refusal of `partition`. A request names owner 0 in its place, which the server binds to
    /// the owner that it installed for the member.
    pub(crate) fn is_stale(&self, partition: u32, context: PartitionContext) -> bool {
        self.owners
            .get(&partition)
            .is_some_and(|owners| owners.stale > 0 && context.owner_generation <= owners.stale)
    }

    /// The server lost the history that the position of `partition` names, so the partition
    /// stops until a seek.
    pub(crate) fn lose_history(&self, partition: u32) {
        let _: bool = self.generations().lost_histories.insert(partition);
    }

    /// Whether `partition` stopped for a lost history, and no seek started it again.
    pub(crate) fn lost_history(&self, partition: u32) -> bool {
        self.generations().lost_histories.contains(&partition)
    }

    /// Starts a new generation of `partition` that reads from `start`, and returns it.
    /// For a group reader, skips a partition that is no longer in the current assignment.
    pub(crate) fn seek(&self, partition: u32, start: PollingStrategy) -> Option<u64> {
        self.seek_in(partition, start, self.assignment(partition, None))
    }

    /// [`Self::seek`] guarded by `expected_assignment` for group readers so a seek whose write
    /// finished after a revocation (even if the partition returned later) does not resurrect or
    /// overwrite the assignment.
    pub(crate) fn seek_in(
        &self,
        partition: u32,
        start: PollingStrategy,
        expected_assignment: Option<u64>,
    ) -> Option<u64> {
        let mut generations = self.generations_mut();
        if self.consumer.kind == ConsumerKind::ConsumerGroup
            && (!generations.current.contains_key(&partition)
                || generations.joined.get(&partition).copied() != expected_assignment)
        {
            return None;
        }
        generations.last += 1;
        let generation = generations.last;
        let _: Option<u64> = generations.current.insert(partition, generation);
        let _: Option<PollingStrategy> = generations.seeks.insert(partition, start);
        let _: Option<u64> = generations.sought.insert(partition, generation);
        let _: bool = generations.lost_histories.remove(&partition);
        drop(generations);
        Some(generation)
    }

    /// With `OnRead`: the application stored the offset of `stored`, so the reader reads the
    /// partition on after it in a new generation, and the close keeps that offset as the last
    /// delivered message. A partition that the reader does not read only keeps the store.
    pub(crate) fn read_after(&self, stored: Checkpoint, assignment: Option<u64>) {
        let partition = stored.partition_id();
        let Some(next) = stored.offset().checked_add(1) else {
            return;
        };
        if self.generation(partition).is_none() {
            return;
        }
        let start =
            PollingStrategy::continuation(partition, PollingKind::Offset, next, stored.context());
        self.resume_after_in(stored, start, assignment);
    }

    /// With `OnRead`: the server holds the offset of `stored`, so the reader reads its partition
    /// from `start` in a new generation, and `stored` is the last delivered message of that
    /// generation and its commit record, which the close keeps.
    pub(crate) fn resume_after_in(
        &self,
        stored: Checkpoint,
        start: PollingStrategy,
        expected_assignment: Option<u64>,
    ) {
        let partition = stored.partition_id();
        let Some(generation) = self.seek_in(partition, start, expected_assignment) else {
            return;
        };
        let stored = Checkpoint::stamped(
            partition,
            stored.offset(),
            stored.context(),
            Some(self.stamp(generation)),
        );
        let _: Option<Checkpoint> = self.committed.insert(partition, stored);
        self.deliver(&stored);
    }

    /// The seeks that the fetch loop did not apply yet, each with its generation.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "each seek is taken with the generation of its partition under one lock"
    )]
    pub(crate) fn take_seeks(&self) -> Vec<(u32, PollingStrategy, u64)> {
        let mut guard = self.generations();
        let generations = &mut *guard;
        std::mem::take(&mut generations.seeks)
            .into_iter()
            .filter_map(|(partition, start)| {
                let generation = generations.current.get(&partition).copied()?;
                Some((partition, start, generation))
            })
            .collect()
    }

    /// With `OnRead`: takes the turn of `partition`, and waits until no read of it that can
    /// commit is in flight. A transport lane alone is not enough: HTTP has none, and a read from
    /// the old position that enters a lane after the writes still commits after them.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] once the close started, also while it waits.
    pub(crate) async fn hold(self: &Arc<Self>, partition: u32) -> Result<SeekHold, IggyError> {
        let assignment = self.assignment(partition, None);
        let mut hold = self.take_turn(partition).await?;
        self.wake.notify_one();
        self.quiet(partition).await?;
        (hold.generation, hold.assignment, hold.session) = {
            let generations = self.generations();
            (
                generations.current.get(&partition).copied(),
                generations.joined.get(&partition).copied(),
                generations.session,
            )
        };
        if assignment != hold.assignment && self.consumer.kind == ConsumerKind::ConsumerGroup {
            return Err(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
        }
        Ok(hold)
    }

    /// With `OnRead`: waits for the seek of `partition` in progress, then holds the reads of
    /// `partition` until the hold drops, so the seeks of a partition move in their order.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] once the close started, also while it waits, or
    /// [`IggyError::TransientNotAccepted`] if a caller-imposed binary deadline expires before the
    /// turn is free.
    pub(crate) async fn take_turn(self: &Arc<Self>, partition: u32) -> Result<SeekHold, IggyError> {
        let assignment = self.assignment(partition, None);
        let deadline = binary_deadline_in_force();
        loop {
            let released = self.quiet.notified();
            {
                let mut generations = self.generations();
                generations.admit()?;
                if let Entry::Vacant(free) = generations.held.entry(partition) {
                    let _: &mut Held = free.insert(Held::Taken);
                    break;
                }
            }
            wait_until_deadline(released, deadline).await?;
        }
        Ok(SeekHold {
            progress: Arc::clone(self),
            partition,
            generation: None,
            assignment,
            session: 0,
            before: None,
        })
    }

    /// The writes of the seek that holds `partition` start, so the close waits for them.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] once the close started. The seek then writes
    /// nothing, so no write starts beside the close.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the admit check and the mark of the writes happen under one lock, so the close cannot start in between"
    )]
    fn start_writes(&self, partition: u32) -> Result<(), IggyError> {
        let mut generations = self.generations();
        generations.admit()?;
        let _: Option<Held> = generations.held.insert(partition, Held::Writing);
        Ok(())
    }

    /// A seek that moves publishes its new position first.
    fn release(&self, partition: u32) {
        let _: Option<Held> = self.generations().held.remove(&partition);
        self.quiet.notify_waiters();
        self.wake.notify_one();
    }

    pub(crate) fn held(&self) -> BTreeSet<u32> {
        self.generations().held.keys().copied().collect()
    }

    /// The close starts. A seek that did not start its writes fails from now on, also one that
    /// waits for its turn or for the fetch loop, so none writes beside the close. Then waits for
    /// each seek that writes, also one that finishes after its caller dropped it, so the rewind
    /// of the close goes after its writes. Those end within their request timeouts.
    pub(crate) async fn close_seeks(&self) {
        self.generations().closed = true;
        self.quiet.notify_waiters();
        loop {
            let released = self.quiet.notified();
            let writing = self
                .generations()
                .held
                .values()
                .any(|held| *held == Held::Writing);
            if !writing {
                return;
            }
            released.await;
        }
    }

    /// A fetch loop starts, which answers each hold.
    pub(crate) fn attach(&self) {
        self.generations().reading = true;
    }

    /// The fetch loop ended, so no read of it is in flight, and each hold is answered.
    pub(crate) fn detach(&self) {
        self.generations().reading = false;
        self.quiet.notify_waiters();
    }

    /// A seek write with an unknown outcome can have moved the stored offset. The reader
    /// abandons its operation on a client that retains one, so the next write of the partition
    /// gets through. A write that a new generation outlived changes nothing else, because that
    /// generation starts from the progress of the server. Otherwise the reader forgets that the
    /// delivered message is committed, so the close stores it again. Without a delivered
    /// message, the close puts `before` back, because a write can move the offset back or
    /// delete it. And the fetch loop takes the write as a lost read from the position, or from
    /// `before` for a position that named no offset, so its next read does not skip a message.
    #[expect(
        clippy::option_option,
        reason = "the outer None means that the seek did not look the offset up, the inner None that the server held none"
    )]
    async fn lose_write(
        self: &Arc<Self>,
        partition: u32,
        generation: Option<u64>,
        session: u64,
        operation: Option<u64>,
        before: Option<Option<u64>>,
    ) {
        if let Some(operation) = operation {
            // An operation that the client no longer retains is already free.
            let _: Option<()> = self
                .client
                .read()
                .await
                .abandon_operation(operation)
                .await
                .ok();
        }
        {
            let mut generations = self.generations();
            let Some(generation) = generation.filter(|generation| {
                generations.session == session
                    && generations.current.get(&partition) == Some(generation)
            }) else {
                return;
            };
            // An earlier lost write can have moved the offset that a later one looked up.
            if let Some(before) = before {
                let _: &mut Option<u64> = generations.restores.entry(partition).or_insert(before);
            }
            generations.lost_writes.push(LostWrite {
                partition,
                generation,
                before,
            });
        }
        drop(PendingCommit::new(Arc::clone(self), vec![partition]));
    }

    pub(crate) fn take_lost_writes(&self) -> Vec<LostWrite> {
        std::mem::take(&mut self.generations().lost_writes)
    }

    /// The fetch loop holds the reads of `partition`, and no read of it that can commit is in
    /// flight, so its seek can write. `unnamed` tells that the position names no offset.
    pub(crate) fn set_quiet(&self, partition: u32, unnamed: bool) {
        let mut generations = self.generations();
        if let Some(held) = generations.held.get_mut(&partition)
            && *held == Held::Taken
        {
            *held = if unnamed {
                Held::QuietUnnamed
            } else {
                Held::Quiet
            };
            self.quiet.notify_waiters();
        }
    }

    /// Waits until the fetch loop answers the hold of `partition`. Without a fetch loop, no read
    /// is in flight.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] once the close started, or
    /// [`IggyError::TransientNotAccepted`] if a caller-imposed binary deadline expires before the
    /// fetch loop answers.
    async fn quiet(&self, partition: u32) -> Result<(), IggyError> {
        let deadline = binary_deadline_in_force();
        loop {
            let answered = self.quiet.notified();
            {
                let generations = self.generations();
                generations.admit()?;
                if !generations.reading || generations.held.get(&partition) != Some(&Held::Taken) {
                    return Ok(());
                }
            }
            wait_until_deadline(answered, deadline).await?;
        }
    }

    pub(crate) fn deliver(&self, checkpoint: &Checkpoint) {
        let _: Option<Checkpoint> = self
            .delivered
            .insert(checkpoint.partition_id(), *checkpoint);
    }

    pub(crate) fn last_delivered(&self, partition: u32) -> Option<Checkpoint> {
        self.delivered.get(&partition).map(|entry| *entry.value())
    }

    /// The last delivered message of `partition` in its current assignment. Another member can
    /// have read the partition while it was away, so a message of an earlier assignment decides
    /// nothing at the close.
    fn delivered_here(&self, partition: u32) -> Option<Checkpoint> {
        self.last_delivered(partition)
            .filter(|delivered| self.assignment(partition, delivered.stamp()).is_some())
    }

    /// Counts `messages` up to `checkpoint` under `CommitPolicy::Auto`, and wakes the store task
    /// when its event makes a store due. A count only moves forward within a generation, and a
    /// newer generation replaces it. `ends_batch` marks the last message of a batch.
    pub(crate) fn count(&self, checkpoint: Checkpoint, messages: u32, ends_batch: bool) {
        let Some(auto) = self.auto else {
            return;
        };
        let generation = |stamped: &Checkpoint| stamped.stamp().map(|stamp| stamp.generation);
        let since_store = {
            let mut counted = self
                .counted
                .entry(checkpoint.partition_id())
                .or_insert(Counted {
                    checkpoint,
                    since_store: 0,
                });
            let previous = counted.checkpoint;
            if generation(&checkpoint) > generation(&previous) {
                counted.checkpoint = checkpoint;
                counted.since_store = 0;
            } else if generation(&checkpoint) == generation(&previous)
                && (previous.context().incarnation != checkpoint.context().incarnation
                    || checkpoint.offset() > previous.offset())
            {
                counted.checkpoint = checkpoint;
            } else if generation(&checkpoint) < generation(&previous) {
                return;
            }
            counted.since_store = counted.since_store.saturating_add(messages);
            counted.since_store
        };
        let due = match auto.every {
            None => false,
            Some(CommitEvery::Message) => true,
            Some(CommitEvery::Messages(every)) => since_store >= every.get(),
            Some(CommitEvery::Batch) => ends_batch,
        };
        if due {
            self.due.notify_one();
        }
    }

    /// Counts a checkpoint that the application processed, under `CommitPolicy::Auto`.
    pub(crate) fn mark(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        if self.auto.is_none()
            || checkpoint
                .stamp()
                .is_none_or(|stamp| stamp.reader != self.reader)
        {
            return Err(IggyError::InvalidCommand);
        }
        self.count(checkpoint, 1, false);
        Ok(())
    }

    /// The latest counted message of `partition`.
    #[cfg(test)]
    pub(crate) fn last_counted(&self, partition: u32) -> Option<Checkpoint> {
        self.counted
            .get(&partition)
            .map(|counted| counted.checkpoint)
    }

    /// Resolves once a count made a store due since the last call.
    pub(crate) async fn store_due(&self) {
        self.due.notified().await;
    }

    /// Takes the counted positions of `partitions` out of the record, so the next flush stores
    /// them before a rebalance starts their new generations.
    pub(crate) fn retire_counted(&self, partitions: &[u32]) {
        let retired: Vec<Checkpoint> = partitions
            .iter()
            .filter_map(|partition| self.counted.remove(partition))
            .map(|(_, counted)| counted.checkpoint)
            .filter(|checkpoint| self.is_current(checkpoint))
            .collect();
        if retired.is_empty() {
            return;
        }
        self.retiring_guard().extend(retired);
        self.due.notify_one();
    }

    /// Stores each counted position that is ahead of the last store of its generation, the
    /// retired ones first. A position of an older generation is dropped. Every partition is
    /// tried, and the first failure is the error.
    pub(crate) async fn flush_counted(&self) -> Result<(), IggyError> {
        let mut failure = None;
        let retiring = std::mem::take(&mut *self.retiring_guard());
        let mut guard = RetiringRestoreGuard {
            progress: self,
            pending: retiring.into(),
            failed: Vec::new(),
        };
        while let Some(&checkpoint) = guard.pending.front() {
            if let Err(error) = self.commit_checkpoint(checkpoint, false).await {
                error!(
                    "Failed to store the counted offset of a partition that a rebalance took away: {checkpoint:?}. {error}"
                );
                let permanent = matches!(
                    error,
                    IggyError::ConsumerGroupPartitionNotOwned(..)
                        | IggyError::HistoryUnavailable
                        | IggyError::ConsumerGroupIdNotFound(..)
                        | IggyError::ConsumerGroupNameNotFound(..)
                ) || lasting_refusal(&error)
                    || permanent_refusal(&error);
                if !permanent {
                    guard.failed.push(checkpoint);
                }
                let _: &mut IggyError = failure.get_or_insert(error);
            }
            let _finished = guard.pending.pop_front();
        }
        drop(guard);
        self.counted
            .retain(|_, counted| self.is_current(&counted.checkpoint));
        let counted: Vec<Counted> = self.counted.iter().map(|entry| *entry.value()).collect();
        for Counted {
            checkpoint,
            since_store,
        } in counted
        {
            match self.commit_checkpoint(checkpoint, true).await {
                Ok(true) => {
                    if let Some(mut entry) = self.counted.get_mut(&checkpoint.partition_id()) {
                        entry.since_store = entry.since_store.saturating_sub(since_store);
                    }
                }
                Ok(false) => {}
                Err(error) => {
                    error!("Failed to store the counted offset: {checkpoint:?}. {error}");
                    let _: &mut IggyError = failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// The last delivered message of `partition` that a replay filter skips up to. A seek reads
    /// again on purpose, so a message delivered before the last seek of its partition is none.
    pub(crate) fn replay_floor(&self, partition: u32) -> Option<Checkpoint> {
        let delivered = self.last_delivered(partition)?;
        let sought = self.generations().sought.get(&partition).copied();
        sought
            .is_none_or(|sought| {
                delivered
                    .stamp()
                    .is_some_and(|stamp| stamp.generation >= sought)
            })
            .then_some(delivered)
    }

    pub(crate) fn last_committed(&self, partition: u32) -> Option<Checkpoint> {
        self.committed.get(&partition).map(|entry| *entry.value())
    }

    /// With `OnRead`, the server stored the offset of a batch that the reader hands over.
    pub(crate) fn record_commit(&self, checkpoint: Checkpoint) {
        let _: Option<Checkpoint> = self.committed.insert(checkpoint.partition_id(), checkpoint);
    }

    /// Stores the offset of a checkpoint that this reader delivered. A checkpoint of an older
    /// generation, or at or below the last commit of its generation, stores nothing.
    pub(crate) async fn commit(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        if checkpoint
            .stamp()
            .is_none_or(|stamp| stamp.reader != self.reader)
        {
            return Err(IggyError::InvalidCommand);
        }
        let _: bool = self.commit_checkpoint(checkpoint, true).await?;
        Ok(())
    }

    /// Serializes monotonic commit checks, stores, and commit recording per partition so an
    /// overlapping lower commit never overwrites a higher one.
    async fn commit_checkpoint(
        &self,
        checkpoint: Checkpoint,
        check_generation: bool,
    ) -> Result<bool, IggyError> {
        if (check_generation && !self.is_current(&checkpoint)) || self.commit_covers(&checkpoint) {
            return Ok(false);
        }
        let lane = Arc::clone(
            &self
                .commit_lanes
                .entry(checkpoint.partition_id())
                .or_default(),
        );
        let _guard = tokio::select! {
            biased;
            () = OperationDriver::store_deadline_reached() => return Err(IggyError::TransientNotAccepted),
            () = caller_deadline_reached() => return Err(IggyError::TransientNotAccepted),
            guard = lane.lock() => guard,
        };
        if (check_generation && !self.is_current(&checkpoint)) || self.commit_covers(&checkpoint) {
            return Ok(false);
        }
        self.abandon_unknown(self.store_position(checkpoint, WriteKind::Commit).await)
            .await?;
        Ok(true)
    }

    /// A write of the reader with an unknown outcome stays open on the client, which keeps every
    /// later write of its partition out. The reader or the application writes the partition
    /// again, so the reader abandons it, as the fetch loop does for a lost read, and reports
    /// [`IggyError::TransientNotCommitted`] rather than a dead operation id.
    async fn abandon_unknown(&self, result: Result<(), IggyError>) -> Result<(), IggyError> {
        if let Err(IggyError::OperationUncertain(operation)) = result {
            // An operation that the client no longer retains is already free.
            let _: Option<()> = self
                .client
                .read()
                .await
                .abandon_operation(operation)
                .await
                .ok();
            return Err(IggyError::TransientNotCommitted);
        }
        result
    }

    pub(crate) fn block(&self, partition: u32, operation: u64) {
        let _: Option<u64> = self.blocked.insert(partition, operation);
    }

    fn block_from_write(&self, partition: u32, operation: u64) {
        if self.blocked.insert(partition, operation) != Some(operation) {
            self.pending_blocks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((partition, operation));
            self.wake.notify_one();
        }
    }

    pub(crate) fn take_pending_blocks(&self) -> Vec<(u32, u64)> {
        std::mem::take(
            &mut *self
                .pending_blocks
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    pub(crate) fn blocked(&self, partition: u32) -> Option<u64> {
        self.blocked.get(&partition).map(|entry| *entry.value())
    }

    pub(crate) fn blocks(&self) -> Vec<(u32, u64)> {
        // The fetch loop asks on every turn, and `DashMap::iter` allocates for each shard, also
        // for an empty map.
        if self.blocked.is_empty() {
            return Vec::new();
        }
        self.blocked
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect()
    }

    /// Lifts the block of `partition` only while `operation` still holds it.
    pub(crate) fn unblock(&self, partition: u32, operation: u64) {
        let _: Option<(u32, u64)> = self
            .blocked
            .remove_if(&partition, |_, blocking| *blocking == operation);
    }

    /// Lifts each block whose operation the client no longer retains, as after
    /// `abandon_operation`, which wakes no reader.
    pub(crate) async fn unblock_abandoned(&self) {
        let blocks = self.blocks();
        if blocks.is_empty() {
            return;
        }
        let client = self.client.read().await;
        for (partition, operation) in blocks {
            if !client.retains_operation(operation).await {
                self.unblock(partition, operation);
            }
        }
    }

    /// Keeps the lowest first offset of the undecoded sections of one history.
    pub(crate) fn remember_undecoded(&self, start: Checkpoint) {
        self.adopt_undecoded(start.partition_id(), start.context());
        let _: RefMut<'_, u32, Checkpoint> = self
            .undecoded
            .entry(start.partition_id())
            .and_modify(|previous| {
                if !same_incarnation_and_owner(previous.context(), start.context())
                    || start.offset() < previous.offset()
                {
                    *previous = start;
                }
            })
            .or_insert(start);
    }

    #[cfg(test)]
    pub(crate) fn undecoded(&self, partition: u32) -> Option<Checkpoint> {
        self.undecoded.get(&partition).map(|start| *start)
    }

    pub(crate) fn forget_undecoded(&self, partition: u32) {
        let _: Option<(u32, Checkpoint)> = self.undecoded.remove(&partition);
    }

    /// Forgets an undecoded start of `partition` in another history than `context`.
    pub(crate) fn forget_undecoded_history(&self, partition: u32, context: PartitionContext) {
        self.adopt_undecoded(partition, context);
        let _: Option<(u32, Checkpoint)> = self.undecoded.remove_if(&partition, |_, start| {
            !same_incarnation_and_owner(start.context(), context)
        });
    }

    /// A delivered batch covers the undecoded start of its partition, or replaces its history.
    pub(crate) fn forget_undecoded_covered(&self, batch: &PolledMessages) {
        self.adopt_undecoded(batch.partition_id, batch.context());
        let _: Option<(u32, Checkpoint)> =
            self.undecoded.remove_if(&batch.partition_id, |_, start| {
                !same_incarnation_and_owner(start.context(), batch.context())
                    || batch
                        .messages
                        .first()
                        .zip(batch.messages.last())
                        .is_some_and(|(first, last)| {
                            first.header.offset <= start.offset()
                                && last.header.offset >= start.offset()
                        })
            });
    }

    /// The first read of the current owner takes over the undecoded start of a stale owner in
    /// the same history, so the start keeps deciding the close.
    fn adopt_undecoded(&self, partition: u32, context: PartitionContext) {
        if self.is_stale(partition, context) {
            return;
        }
        if let Some(mut start) = self.undecoded.get_mut(&partition)
            && start.context().incarnation == context.incarnation
            && self.is_stale(partition, start.context())
        {
            *start = Checkpoint::new(partition, start.offset(), context);
        }
    }

    pub(crate) fn retain_undecoded(&self, partitions: &[u32]) {
        self.undecoded
            .retain(|partition, _| partitions.binary_search(partition).is_ok());
    }

    /// The `OnRead` close: the server stored the offsets of `undelivered`, so the offset of
    /// each partition moves back to its last delivered message. A partition that delivered
    /// nothing in the history of a batch moves before that batch, whatever the start of the
    /// reader, because the next reader resumes after the stored offset. `owned` limits a group
    /// member to the partitions that it still owns. Every partition is tried, and the first
    /// failure is the error.
    pub(crate) async fn rewind(
        &self,
        undelivered: Vec<PolledMessages>,
        owned: Option<&[u32]>,
    ) -> Result<(), IggyError> {
        let unresolved = self.unresolved_probes.get();
        let mut failure = unresolved
            .and_then(|probes| probes.values().next().copied())
            .map(IggyError::FetchProgressUncertain);
        let verified = unresolved.map(|probes| {
            self.generations()
                .current
                .keys()
                .copied()
                .filter(|partition| {
                    !probes.contains_key(partition)
                        && owned.is_none_or(|owned| owned.contains(partition))
                })
                .collect::<Vec<_>>()
        });
        let owned = verified.as_deref().or(owned);
        let mut rewound = BTreeSet::new();
        let mut rewound_partitions = BTreeSet::new();
        for polled in undelivered {
            let partition_id = polled.partition_id;
            // A batch of an earlier assignment decides nothing: another member can have read the
            // partition since, and the server refuses a store under the old owner.
            if self.blocked.contains_key(&partition_id)
                || owned.is_some_and(|owned| !owned.contains(&partition_id))
                || polled.stamp().map(|stamp| stamp.generation) != self.generation(partition_id)
            {
                continue;
            }
            let (Some(first), Some(last)) = (polled.checkpoint_at(0), polled.checkpoint()) else {
                continue;
            };
            // The server refuses the final store of a message delivered in
            // another history, so that store cannot rewind this batch.
            if self.delivered_here(partition_id).is_some_and(|delivered| {
                same_incarnation_and_owner(delivered.context(), polled.context())
            }) {
                let _: Option<Checkpoint> = self.committed.insert(partition_id, last);
                continue;
            }
            // The batches of one history arrive in offset order, so the first
            // one holds the oldest undelivered message of that history.
            let history = (
                partition_id,
                polled.context().incarnation,
                polled.context().owner_generation,
            );
            if !rewound.insert(history) {
                continue;
            }
            let assignment = self.assignment(partition_id, first.stamp());
            let _: bool = rewound_partitions.insert(partition_id);
            if let Err(error) = self.abandon_unknown(self.rewind_before(first).await).await
                && !self.ended_by_other_member(partition_id, assignment, &error)
            {
                error!(
                    "Failed to rewind the offset before undelivered messages in partition: {partition_id}. {error}"
                );
                let _: &mut IggyError = failure.get_or_insert(error);
            }
        }
        let (restored, restore_failure) = self.rewind_restores(owned, &rewound_partitions).await;
        failure = failure.or(restore_failure);
        let undecoded: Vec<_> = self.undecoded.iter().map(|entry| *entry.value()).collect();
        for start in undecoded {
            let partition_id = start.partition_id();
            let without_history = start.context() == PartitionContext::default();
            // A known batch or a delivered message names the rewind of a start without a history.
            if self.blocked.contains_key(&partition_id)
                || owned.is_some_and(|owned| !owned.contains(&partition_id))
                || restored.contains_key(&partition_id)
                || (without_history && rewound_partitions.contains(&partition_id))
                || self.delivered_here(partition_id).is_some_and(|delivered| {
                    without_history
                        || same_incarnation_and_owner(delivered.context(), start.context())
                })
                || self.last_committed(partition_id).is_some_and(|committed| {
                    same_incarnation_and_owner(committed.context(), start.context())
                        && committed.offset() >= start.offset()
                })
            {
                continue;
            }
            let assignment = self.assignment(partition_id, start.stamp());
            match self
                .abandon_unknown(self.rewind_undecoded(start).await)
                .await
            {
                Ok(()) => self.forget_undecoded(partition_id),
                Err(error) if self.ended_by_other_member(partition_id, assignment, &error) => {
                    self.forget_undecoded(partition_id);
                }
                Err(error) => {
                    error!(?start, %error, "Failed to rewind an undecoded committed fetch section");
                    let _: &mut IggyError = failure.get_or_insert(error);
                }
            }
        }
        let store_failure = self
            .store_unstored_delivered(owned, &rewound_partitions)
            .await;
        failure.or(store_failure).map_or(Ok(()), Err)
    }

    async fn rewind_restores(
        &self,
        owned: Option<&[u32]>,
        rewound_partitions: &BTreeSet<u32>,
    ) -> (BTreeMap<u32, Option<u64>>, Option<IggyError>) {
        let mut failure = None;
        let restores = std::mem::take(&mut self.generations().restores);
        for (&partition_id, &before) in &restores {
            // A known batch or a delivered message names the rewind.
            if self.blocked.contains_key(&partition_id)
                || owned.is_some_and(|owned| !owned.contains(&partition_id))
                || rewound_partitions.contains(&partition_id)
                || self.delivered_here(partition_id).is_some()
            {
                continue;
            }
            // An offset at or past the start of a lost read shows that the read stored, so the
            // offset moves before that start.
            let start = self
                .undecoded
                .get(&partition_id)
                .map(|start| *start)
                .filter(|start| before.is_some_and(|before| before >= start.offset()))
                .unwrap_or_else(|| {
                    let resume = before.map_or(0, |before| before.saturating_add(1));
                    Checkpoint::new(partition_id, resume, PartitionContext::default())
                });
            let assignment = self.assignment(partition_id, start.stamp());
            let result = if self.consumer.kind == ConsumerKind::ConsumerGroup
                && start.context() == PartitionContext::default()
            {
                self.rewind_group_restore(start).await
            } else {
                self.rewind_before(start).await
            };
            if let Err(error) = self.abandon_unknown(result).await
                && !self.ended_by_other_member(partition_id, assignment, &error)
            {
                error!(partition_id, ?before, %error, "Failed to restore the offset from before a seek write");
                let _: &mut IggyError = failure.get_or_insert(error);
            }
        }
        (restores, failure)
    }

    /// The last step of [`Self::rewind`]: stores each delivered position that no commit covers.
    /// Every partition is tried, and the first failure is returned.
    async fn store_unstored_delivered(
        &self,
        owned: Option<&[u32]>,
        rewound: &BTreeSet<u32>,
    ) -> Option<IggyError> {
        let mut failure = None;
        for checkpoint in self.unstored_delivered(owned) {
            let partition_id = checkpoint.partition_id();
            // A message of an earlier assignment decides nothing. A rewind under a newer history
            // replaced the commit record. The server refuses a position of the older history,
            // which means nothing in the newer one.
            if rewound.contains(&partition_id)
                || self.blocked.contains_key(&partition_id)
                || self.delivered_here(partition_id).is_none()
                || self.last_committed(partition_id).is_some_and(|committed| {
                    !same_incarnation_and_owner(committed.context(), checkpoint.context())
                })
            {
                continue;
            }
            let assignment = self.assignment(partition_id, checkpoint.stamp());
            if let Err(error) = self.abandon_unknown(self.store(checkpoint).await).await
                && !self.ended_by_other_member(partition_id, assignment, &error)
            {
                error!("Failed to store delivered position: {checkpoint:?}. {error}");
                let _: &mut IggyError = failure.get_or_insert(error);
            }
        }
        failure
    }

    fn ended_by_other_member(
        &self,
        partition_id: u32,
        assignment: Option<u64>,
        error: &IggyError,
    ) -> bool {
        assignment.is_some()
            && matches!(error, IggyError::ConsumerGroupPartitionNotOwned(..))
            && self.assignment(partition_id, None) != assignment
    }

    /// Stores the offset of `checkpoint` without the generation rule, so it can move the
    /// server offset back.
    pub(crate) async fn store(&self, checkpoint: Checkpoint) -> Result<(), IggyError> {
        self.store_position(checkpoint, WriteKind::Reposition).await
    }

    fn hold_ended(&self, partition: u32, kind: WriteKind) -> bool {
        matches!(kind, WriteKind::Held(assignment) if self.assignment(partition, None) != Some(assignment))
    }

    async fn store_position(
        &self,
        checkpoint: Checkpoint,
        kind: WriteKind,
    ) -> Result<(), IggyError> {
        let _activity = self.begin_store_activity(checkpoint.partition_id());
        let result = self
            .mutate_offset(OffsetMutation::StorePosition(checkpoint), kind)
            .await;
        if self.hold_ended(checkpoint.partition_id(), kind) {
            return result.map(drop);
        }
        let checkpoint = match result {
            Ok(Some(stored)) => stored,
            Ok(None) => return Ok(()),
            Err(error) => {
                if unknown_outcome(&error).is_some() {
                    self.record_uncertain_store_value(
                        checkpoint.partition_id(),
                        Some(checkpoint.offset()),
                    );
                }
                return Err(error);
            }
        };
        self.record_stored_value(checkpoint.partition_id(), Some(checkpoint.offset()));
        let _: Option<Checkpoint> = self.committed.insert(checkpoint.partition_id(), checkpoint);
        let _: Option<(u32, Checkpoint)> =
            self.undecoded
                .remove_if(&checkpoint.partition_id(), |_, start| {
                    same_incarnation_and_owner(start.context(), checkpoint.context())
                        && checkpoint.offset() >= start.offset()
                });
        Ok(())
    }

    /// Stores `offset` without a context. The record proves no coverage in any history, so a
    /// later commit of the same position still goes out.
    pub(crate) async fn store_offset(
        &self,
        partition_id: u32,
        offset: u64,
    ) -> Result<(), IggyError> {
        let _activity = self.begin_store_activity(partition_id);
        match self
            .mutate_offset(
                OffsetMutation::Store {
                    partition_id,
                    offset,
                },
                WriteKind::Reposition,
            )
            .await
        {
            Ok(_) => self.record_stored_value(partition_id, Some(offset)),
            Err(error) => {
                if unknown_outcome(&error).is_some() {
                    self.record_uncertain_store_value(partition_id, Some(offset));
                }
                return Err(error);
            }
        }
        let _: Option<Checkpoint> = self.committed.insert(
            partition_id,
            Checkpoint::new(partition_id, offset, PartitionContext::default()),
        );
        Ok(())
    }

    /// Deletes the stored offset of `partition_id`. For `None` the server resolves the
    /// partition, so every commit record goes.
    pub(crate) async fn delete_offset(&self, partition_id: Option<u32>) -> Result<(), IggyError> {
        let _activity = partition_id.and_then(|partition| self.begin_store_activity(partition));
        // Cancellation can hide a committed delete, so a later store must reach the server.
        match partition_id {
            Some(partition_id) => {
                let _: Option<(u32, Checkpoint)> = self.committed.remove(&partition_id);
            }
            None => self.committed.clear(),
        }
        let result = self
            .mutate_offset(
                OffsetMutation::Delete { partition_id },
                WriteKind::Reposition,
            )
            .await
            .map(drop);
        if let Some(partition_id) = partition_id {
            match &result {
                Ok(()) => self.record_stored_value(partition_id, None),
                Err(error) if unknown_outcome(error).is_some() => {
                    self.record_uncertain_store_value(partition_id, None);
                }
                Err(_) => {}
            }
        }
        result
    }

    /// With `OnRead`: deletes the stored offset of `partition_id` under `context` when the
    /// lookup found one in `stored`, so that the next read from offset 0 commits again. The
    /// commit of a read never moves the offset back. It forgets the last delivered message and
    /// the offset from before a lost write, so a close before the next delivery cannot store an
    /// old position again.
    async fn delete_stored(
        &self,
        partition_id: u32,
        stored: Option<u64>,
        context: Option<PartitionContext>,
        kind: WriteKind,
    ) -> Result<(), IggyError> {
        self.delete_if_stored(partition_id, stored, context, kind)
            .await?;
        if self.hold_ended(partition_id, kind) {
            return Ok(());
        }
        let _: Option<(u32, Checkpoint)> = self.delivered.remove(&partition_id);
        let _: Option<Option<u64>> = self.generations().restores.remove(&partition_id);
        Ok(())
    }

    /// The server refuses a delete of a missing offset, so the caller looks it up first.
    async fn delete_if_stored(
        &self,
        partition_id: u32,
        stored: Option<u64>,
        context: Option<PartitionContext>,
        kind: WriteKind,
    ) -> Result<(), IggyError> {
        if self.hold_ended(partition_id, kind) {
            return Err(IggyError::ConsumerGroupPartitionNotOwned(0, partition_id));
        }
        let _activity = self.begin_store_activity(partition_id);
        // Cancellation can hide a committed delete, so a later store must reach the server.
        let removed = self.committed.remove(&partition_id);
        if stored.is_none() {
            return Ok(());
        }
        let mutation = context.map_or(
            OffsetMutation::Delete {
                partition_id: Some(partition_id),
            },
            |context| OffsetMutation::DeletePosition(Checkpoint::new(partition_id, 0, context)),
        );
        let result = self.mutate_offset(mutation, kind).await.map(drop);
        if self.hold_ended(partition_id, kind) {
            return result;
        }
        match &result {
            Ok(()) => self.record_stored_value(partition_id, None),
            Err(error) if unknown_outcome(error).is_some() => {
                self.record_uncertain_store_value(partition_id, None);
            }
            Err(_) => {}
        }
        // A refused delete leaves the offset on the server, so its record comes back, unless a
        // newer commit wrote one.
        if let (Err(error), Some((_, record))) = (&result, removed)
            && unknown_outcome(error).is_none()
        {
            let _: RefMut<'_, u32, Checkpoint> =
                self.committed.entry(partition_id).or_insert(record);
        }
        result
    }

    pub(crate) fn is_current(&self, checkpoint: &Checkpoint) -> bool {
        checkpoint.stamp().is_some_and(|stamp| {
            self.generation(checkpoint.partition_id()) == Some(stamp.generation)
        })
    }

    fn retiring_guard(&self) -> MutexGuard<'_, Vec<Checkpoint>> {
        self.retiring.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn generations(&self) -> MutexGuard<'_, Generations> {
        self.generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// A caller that sees the new count then waits for this lock, so it never keeps an answer
    /// that the change made stale.
    fn generations_mut(&self) -> MutexGuard<'_, Generations> {
        let generations = self.generations();
        let _: u64 = self.generation_changes.fetch_add(1, ORDERING);
        generations
    }

    fn commit_covers(&self, checkpoint: &Checkpoint) -> bool {
        let partition = checkpoint.partition_id();
        self.last_committed(partition).is_some_and(|committed| {
            committed.stamp().is_some()
                && committed.stamp() == checkpoint.stamp()
                && committed.context().incarnation == checkpoint.context().incarnation
                && checkpoint.offset() <= committed.offset()
                && (committed.context().owner_generation == checkpoint.context().owner_generation
                    || (committed.context().owner_generation > 0
                        && checkpoint.context().owner_generation > 0
                        && !self.is_stale(partition, checkpoint.context())
                        && !self.needs_owner_verification(partition)))
        })
    }

    /// A start without a history names no known message: a read from past the end of the
    /// partition stores nothing, and the server refuses a store past its last message. So the
    /// offset moves back only when the stored offset shows that the read stored.
    async fn rewind_undecoded(&self, start: Checkpoint) -> Result<(), IggyError> {
        let partition_id = start.partition_id();
        if start.context() == PartitionContext::default() {
            if self.consumer.kind == ConsumerKind::ConsumerGroup {
                return self.rewind_group_undecoded(start).await;
            }
            if start.offset() > 0 {
                let stored = self.stored_offset(partition_id).await?;
                if stored.is_none_or(|stored| stored < start.offset()) {
                    return Ok(());
                }
            }
        }
        self.rewind_before(start).await
    }

    /// Verifies the current group owner before rewinding a lost explicit-offset `OnRead` read
    /// that has no captured history, requiring the server's stored offset to fall within that
    /// lost read's range so another member's progress is never overwritten. Returns an error
    /// instead of silently skipping the batch when both a retention trim and another member's
    /// progress can explain the stored offset.
    async fn rewind_group_undecoded(&self, start: Checkpoint) -> Result<(), IggyError> {
        let partition = start.partition_id();
        let assignment = self.assignment(partition, start.stamp());
        let (probe, stored) = self
            .verify_group_rewind(partition, assignment, start.offset())
            .await?;
        let Some(stored_offset) = stored.filter(|offset| *offset >= start.offset()) else {
            return Ok(());
        };
        let (in_lost_range, trimmed_ambiguous) = {
            let generations = self.generations();
            if generations.joined.get(&partition).copied() != assignment {
                return Err(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
            }
            let record = generations.ownership.get(&partition);
            let in_range = record
                .and_then(|record| record.uncertain_read.as_ref())
                .is_some_and(|read| read.range.contains(&stored_offset));
            let trimmed = record
                .and_then(|record| record.trimmed_read_matches(stored_offset, probe.first_offset));
            drop(generations);
            (in_range, trimmed)
        };
        if !in_lost_range {
            if let Some(operation) = trimmed_ambiguous {
                return Err(IggyError::FetchProgressUncertain(operation));
            }
            let _: Option<u64> = self.end_assignment(
                partition,
                assignment,
                Some(stored_offset),
                Some(PollingStrategy::next()),
            );
            return Err(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
        }
        self.apply_verified_rewind(
            partition,
            start.offset(),
            probe.context,
            Some(stored_offset),
        )
        .await
    }

    /// Verifies the current group owner before restoring the pre-seek offset after a lost seek
    /// write, requiring the server's stored offset to match a possible outcome of this assignment
    /// so another member's progress is never overwritten.
    async fn rewind_group_restore(&self, start: Checkpoint) -> Result<(), IggyError> {
        let partition = start.partition_id();
        let assignment = self.assignment(partition, start.stamp());
        let probe_offset = start.offset().saturating_sub(1);
        let (probe, stored) = self
            .verify_group_rewind(partition, assignment, probe_offset)
            .await?;
        let matches = {
            let generations = self.generations();
            if generations.joined.get(&partition).copied() != assignment {
                return Err(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
            }
            let record = generations.ownership.get(&partition);
            let matches = record.is_some_and(|record| record.allows(stored));
            if !matches
                && let (Some(record), Some(offset)) = (record, stored)
                && let Some(operation) = record.trimmed_read_matches(offset, probe.first_offset)
            {
                return Err(IggyError::FetchProgressUncertain(operation));
            }
            drop(generations);
            matches
        };
        if !matches {
            let _: Option<u64> =
                self.end_assignment(partition, assignment, stored, Some(PollingStrategy::next()));
            return Err(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
        }
        self.apply_verified_rewind(partition, start.offset(), probe.context, stored)
            .await
    }

    async fn verify_group_rewind(
        &self,
        partition: u32,
        assignment: Option<u64>,
        probe_offset: u64,
    ) -> Result<(PollProbe, Option<u64>), IggyError> {
        let lost = IggyError::ConsumerGroupPartitionNotOwned(0, partition);
        if assignment.is_none() || self.assignment(partition, None) != assignment {
            return Err(lost);
        }
        self.request_refresh();
        let strategy = PollingStrategy::offset(probe_offset);
        let probe = tokio::select! {
            biased;
            () = self.cancelled() => Err(IggyError::TransientNotAccepted),
            probe = self.installed_context(partition, &strategy) => probe,
        }?;
        if self.assignment(partition, None) != assignment {
            return Err(lost);
        }
        let stored = tokio::select! {
            biased;
            () = self.cancelled() => Err(IggyError::TransientNotAccepted),
            stored = self.stored_offset(partition) => stored,
        }?;
        if self.assignment(partition, None) != assignment {
            return Err(lost);
        }
        Ok((probe, stored))
    }

    async fn apply_verified_rewind(
        &self,
        partition: u32,
        start_offset: u64,
        installed: PartitionContext,
        stored: Option<u64>,
    ) -> Result<(), IggyError> {
        self.see_verified_owner(partition, installed);
        if let Some(before) = start_offset.checked_sub(1) {
            self.store(Checkpoint::new(partition, before, installed))
                .await
        } else {
            self.delete_if_stored(partition, stored, Some(installed), WriteKind::Reposition)
                .await
        }
    }

    async fn rewind_before(&self, start: Checkpoint) -> Result<(), IggyError> {
        let partition_id = start.partition_id();
        if let Some(offset) = start.offset().checked_sub(1) {
            self.store(Checkpoint::new(partition_id, offset, start.context()))
                .await
        } else {
            let stored = self.stored_offset(partition_id).await?;
            self.delete_if_stored(
                partition_id,
                stored,
                Some(start.context()),
                WriteKind::Reposition,
            )
            .await
        }
    }

    /// The lookup waits for the committing read in flight of the partition, as a store does.
    pub(crate) async fn stored_offset(&self, partition_id: u32) -> Result<Option<u64>, IggyError> {
        let stored = crate::clients::with_client!(self, client => {
            client
                .get_consumer_offset(&self.consumer, &self.stream, &self.topic, Some(partition_id))
                .await
        })?;
        Ok(stored.map(|stored| stored.stored_offset))
    }

    /// The last delivered message of each partition where it differs from the commit record.
    /// `owned` limits a group member to the partitions that it owns.
    pub(crate) fn unstored_delivered(&self, owned: Option<&[u32]>) -> Vec<Checkpoint> {
        self.delivered
            .iter()
            .map(|entry| *entry.value())
            .filter(|delivered| {
                owned.is_none_or(|owned| owned.contains(&delivered.partition_id()))
                    && self
                        .last_committed(delivered.partition_id())
                        .is_none_or(|committed| committed != *delivered)
            })
            .collect()
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the watermark that renews the write and the send of that write use one client guard"
    )]
    async fn mutate_offset(
        &self,
        mutation: OffsetMutation,
        kind: WriteKind,
    ) -> Result<Option<Checkpoint>, IggyError> {
        if let WriteKind::Held(_) = kind {
            return crate::clients::with_client!(self, client => {
                self.send_in_lane(&client, mutation, kind).await
            });
        }
        let assignment = self.assignment_of(mutation);
        if self.needs_owner_probe(mutation) {
            return match self.for_installed_owner(mutation, assignment, true).await {
                OwnerResolution::Ready(installed, _) => {
                    crate::clients::with_client!(self, client => {
                        self.send_in_lane(&client, installed, kind).await
                    })
                }
                OwnerResolution::AssignmentEnded => Err(IggyError::ConsumerGroupPartitionNotOwned(
                    0,
                    partition_of(mutation).unwrap_or_default(),
                )),
                OwnerResolution::Failed(error) => Err(error),
            };
        }
        let (mutation, result) = crate::clients::with_client!(self, client => {
            let mutation = self.renew(mutation, client.metadata_watermark().await);
            Ok::<_, IggyError>((mutation, self.send_in_lane(&client, mutation, kind).await))
        })?;
        if !matches!(result, Err(IggyError::ConsumerGroupPartitionNotOwned(..))) {
            return result;
        }
        // Each request after the refusal has a deadline of its own, as the retries of the read
        // for the installed owner can outlast one.
        match self.for_installed_owner(mutation, assignment, false).await {
            OwnerResolution::Ready(installed, _) => crate::clients::with_client!(self, client => {
                self.send_in_lane(&client, installed, kind).await
            }),
            OwnerResolution::Failed(error @ IggyError::FetchProgressUncertain(_)) => Err(error),
            OwnerResolution::AssignmentEnded | OwnerResolution::Failed(_) => result,
        }
    }

    fn needs_owner_probe(&self, mutation: OffsetMutation) -> bool {
        if self.consumer.kind != ConsumerKind::ConsumerGroup {
            return false;
        }
        let (OffsetMutation::StorePosition(checkpoint)
        | OffsetMutation::DeletePosition(checkpoint)) = mutation
        else {
            return false;
        };
        let context = checkpoint.context();
        if context == PartitionContext::default()
            || !self.is_stale(checkpoint.partition_id(), context)
        {
            return false;
        }
        !self
            .owners
            .get(&checkpoint.partition_id())
            .and_then(|owners| owners.verified)
            .is_some_and(|verified| {
                verified.incarnation == context.incarnation
                    && verified.owner_generation > 0
                    && !self.is_stale(checkpoint.partition_id(), verified)
            })
    }

    /// The generation that started the assignment of the partition of `mutation`, while the
    /// mutation belongs to it.
    fn assignment_of(&self, mutation: OffsetMutation) -> Option<u64> {
        let (partition, stamp) = match mutation {
            OffsetMutation::Store { partition_id, .. } => (partition_id, None),
            OffsetMutation::Delete { partition_id } => (partition_id?, None),
            OffsetMutation::StorePosition(checkpoint)
            | OffsetMutation::DeletePosition(checkpoint) => {
                (checkpoint.partition_id(), checkpoint.stamp())
            }
        };
        self.assignment(partition, stamp)
    }

    /// Sends `mutation`, and once more after the operation that blocked its lane resolves.
    async fn send_in_lane(
        &self,
        client: &ClientWrapper,
        mutation: OffsetMutation,
        kind: WriteKind,
    ) -> Result<Option<Checkpoint>, IggyError> {
        let stored = match mutation {
            OffsetMutation::StorePosition(checkpoint) => {
                if kind == WriteKind::Commit && self.commit_covers(&checkpoint) {
                    return Ok(None);
                }
                Some(checkpoint)
            }
            OffsetMutation::Store { .. }
            | OffsetMutation::Delete { .. }
            | OffsetMutation::DeletePosition(_) => None,
        };
        let deadline = operation_deadline();
        match self.send_offset_mutation(client, mutation, kind).await {
            Err(IggyError::PartitionLaneBlocked(partition, operation)) => {
                self.block_from_write(partition, operation);
                Err(IggyError::PartitionLaneBlocked(partition, operation))
            }
            Err(IggyError::LaneBlocked(op)) => {
                let resolved = tokio::select! {
                    biased;
                    () = OperationDriver::store_deadline_reached() => {
                        return Err(IggyError::TransientNotAccepted);
                    }
                    result = client.resolve_operation(op, deadline.into_std()) => result,
                };
                if matches!(resolved, Err(IggyError::OperationUncertain(_))) {
                    return Err(IggyError::LaneBlocked(op));
                }
                // The blocker has its own outcome. Re-entering the lane either
                // admits this new mutation or reports that it remains blocked.
                self.send_offset_mutation(client, mutation, kind).await
            }
            result => result,
        }?;
        Ok(stored)
    }

    /// A write refused as not owned can name an owner that the server installed again, or owner
    /// 0 under a metadata op from before the installation: a rebalance by another member
    /// installs at the op of that member, which the session watermark does not reach. While the
    /// partition stays in `assignment`, the assignment of the write, its owner counts as lost,
    /// the fetch loop refreshes the assignment, and a read without a commit under owner 0 shows
    /// the installed owner. The write goes once more under the owner that it shows, in its own
    /// history only. Another member can own a partition that left, or can have read it while it
    /// was away, so a write of an assignment that ended keeps its refusal, also when the
    /// assignment ended during that read. So does a write whose read ends its retries: at the
    /// end of the close budget for a write of the close, and at the close start for every other
    /// write.
    async fn for_installed_owner(
        &self,
        mutation: OffsetMutation,
        assignment: Option<u64>,
        from_probe: bool,
    ) -> OwnerResolution {
        let Some((partition, offset, history, mutation_owner)) = mutation_target(mutation) else {
            return OwnerResolution::Failed(IggyError::InvalidCommand);
        };
        if assignment.is_none() || self.assignment(partition, None) != assignment {
            return OwnerResolution::AssignmentEnded;
        }
        if !from_probe {
            self.lose_owner_at(partition, mutation_owner);
        }
        self.request_refresh();
        let uncertain_start = self
            .generations()
            .ownership
            .get(&partition)
            .and_then(|record| record.uncertain_read.as_ref())
            .map(|read| *read.range.start());
        let probe_offset = uncertain_start.unwrap_or(offset);
        let strategy = owner_probe_strategy(partition, probe_offset, history);
        // A read answered as its retries end leads to no write either.
        let probe = match tokio::select! {
            biased;
            () = self.cancelled() => Err(IggyError::TransientNotAccepted),
            probe = self.installed_context(partition, &strategy) => probe,
        } {
            Ok(probe) => probe,
            Err(error) => return OwnerResolution::Failed(error),
        };
        let installed = probe.context;
        // A partition that left during the read and came back started a new assignment.
        if self.assignment(partition, None) != assignment {
            return OwnerResolution::AssignmentEnded;
        }
        if history.is_some_and(|context| context.incarnation != installed.incarnation) {
            return OwnerResolution::Failed(IggyError::HistoryUnavailable);
        }
        // Verify that the server's stored offset still matches this reader's own progress in
        // this assignment; otherwise another member made progress while the partition was away.
        let stored = match tokio::select! {
            biased;
            () = self.cancelled() => Err(IggyError::TransientNotAccepted),
            stored = self.stored_offset(partition) => stored,
        } {
            Ok(stored) => stored,
            Err(error) => return OwnerResolution::Failed(error),
        };
        if self.assignment(partition, None) != assignment {
            return OwnerResolution::AssignmentEnded;
        }
        if !self.stored_matches_ours(partition, assignment, stored) {
            if let Some(resolution) = self
                .check_trimmed_uncertain_read(
                    partition,
                    assignment,
                    history,
                    probe_offset,
                    probe.first_offset,
                    stored,
                )
                .await
            {
                return resolution;
            }
            let _: Option<u64> =
                self.end_assignment(partition, assignment, stored, Some(PollingStrategy::next()));
            return OwnerResolution::AssignmentEnded;
        }
        self.see_verified_owner(partition, installed);
        OwnerResolution::Ready(
            mutation_for_owner(mutation, partition, offset, installed),
            stored,
        )
    }

    async fn check_trimmed_uncertain_read(
        &self,
        partition: u32,
        assignment: Option<u64>,
        history: Option<PartitionContext>,
        probe_offset: u64,
        probed_first: Option<u64>,
        stored: Option<u64>,
    ) -> Option<OwnerResolution> {
        let stored_offset = stored?;
        let current_uncertain_start = self
            .generations()
            .ownership
            .get(&partition)
            .and_then(|record| record.uncertain_read.as_ref())
            .filter(|read| stored_offset > *read.range.end())
            .map(|read| *read.range.start());
        let first_retained = if let Some(start) = current_uncertain_start
            && probe_offset > start
        {
            let start_strategy = owner_probe_strategy(partition, start, history);
            match tokio::select! {
                biased;
                () = self.cancelled() => Err(IggyError::TransientNotAccepted),
                start_probe = self.installed_context(partition, &start_strategy) => start_probe,
            } {
                Ok(start_probe) => start_probe.first_offset,
                Err(error) => return Some(OwnerResolution::Failed(error)),
            }
        } else {
            probed_first
        };
        if self.assignment(partition, None) != assignment {
            return Some(OwnerResolution::AssignmentEnded);
        }
        let operation = self
            .generations()
            .ownership
            .get(&partition)
            .and_then(|record| record.trimmed_read_matches(stored_offset, first_retained));
        operation.map(|op| OwnerResolution::Failed(IggyError::FetchProgressUncertain(op)))
    }

    /// The context of a read of `partition` from `strategy` without a commit, which the server
    /// serves for the owner that it installed. A transient refusal of the read or of its request
    /// reads again after the retry interval, until the deadline of the caller, or without one,
    /// until the caller ends the retries.
    async fn installed_context(
        &self,
        partition: u32,
        strategy: &PollingStrategy,
    ) -> Result<PollProbe, IggyError> {
        /// The smallest read: only the context of the reply counts.
        const PROBE_COUNT: u32 = 1;
        let probe = PollOptions {
            count: PROBE_COUNT,
            ..PollOptions::default()
        };
        loop {
            let installed = crate::clients::with_client!(self, client => {
                client
                    .poll_context(
                        &self.stream,
                        &self.topic,
                        partition,
                        &self.consumer,
                        strategy,
                        probe,
                    )
                    .await
            });
            match installed {
                Ok(installed) => return Ok(installed),
                Err(error)
                    if transient_refusal(&error) && Instant::now() < operation_deadline() =>
                {
                    sleep_until((Instant::now() + self.retry_interval).min(operation_deadline()))
                        .await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Upgrades a stale owner to a previously verified exact installed owner of the same history.
    /// Never rewrites a group member's stale owner to owner 0, so a subsequent unseen move is
    /// refused by the server.
    fn renew(&self, mutation: OffsetMutation, watermark: u64) -> OffsetMutation {
        let (OffsetMutation::StorePosition(checkpoint)
        | OffsetMutation::DeletePosition(checkpoint)) = mutation
        else {
            return mutation;
        };
        let context = checkpoint.context();
        // A fully zero context names no history, so it takes the context of the route, as no
        // context does.
        if context == PartitionContext::default()
            || !self.is_stale(checkpoint.partition_id(), context)
        {
            return mutation;
        }
        let target_context = if self.consumer.kind == ConsumerKind::ConsumerGroup {
            let Some(verified) = self
                .owners
                .get(&checkpoint.partition_id())
                .and_then(|owners| owners.verified)
                .filter(|verified| verified.incarnation == context.incarnation)
            else {
                return mutation;
            };
            PartitionContext {
                metadata_op: verified.metadata_op.max(watermark),
                ..verified
            }
        } else {
            PartitionContext {
                owner_generation: 0,
                metadata_op: context.metadata_op.max(watermark),
                ..context
            }
        };
        let renewed = Checkpoint::stamped(
            checkpoint.partition_id(),
            checkpoint.offset(),
            target_context,
            checkpoint.stamp(),
        );
        match mutation {
            OffsetMutation::StorePosition(_) => OffsetMutation::StorePosition(renewed),
            OffsetMutation::Store { .. }
            | OffsetMutation::Delete { .. }
            | OffsetMutation::DeletePosition(_) => OffsetMutation::DeletePosition(renewed),
        }
    }

    async fn send_offset_mutation(
        &self,
        client: &ClientWrapper,
        mutation: OffsetMutation,
        kind: WriteKind,
    ) -> Result<(), IggyError> {
        if let Some(partition) = partition_of(mutation)
            && self.hold_ended(partition, kind)
        {
            return Err(IggyError::ConsumerGroupPartitionNotOwned(0, partition));
        }
        let pending_uncertain = match mutation {
            OffsetMutation::Store {
                partition_id,
                offset,
            } => Some(PendingUncertainStore::begin(
                self,
                partition_id,
                Some(offset),
            )),
            OffsetMutation::StorePosition(checkpoint) => Some(PendingUncertainStore::begin(
                self,
                checkpoint.partition_id(),
                Some(checkpoint.offset()),
            )),
            OffsetMutation::Delete {
                partition_id: Some(partition_id),
            } => Some(PendingUncertainStore::begin(self, partition_id, None)),
            OffsetMutation::DeletePosition(checkpoint) => Some(PendingUncertainStore::begin(
                self,
                checkpoint.partition_id(),
                None,
            )),
            OffsetMutation::Delete { partition_id: None } => None,
        };
        let bound_http = STORE_DEADLINE.try_with(|_| ()).is_ok() && client.is_http().await;
        let run = |op| bound_http_store(bound_http, op);
        let result = match mutation {
            OffsetMutation::Store {
                partition_id,
                offset,
            } => {
                run(client.store_consumer_offset(
                    &self.consumer,
                    &self.stream,
                    &self.topic,
                    Some(partition_id),
                    offset,
                ))
                .await
            }
            OffsetMutation::Delete { partition_id } => {
                run(client.delete_consumer_offset(
                    &self.consumer,
                    &self.stream,
                    &self.topic,
                    partition_id,
                ))
                .await
            }
            OffsetMutation::StorePosition(checkpoint) => {
                run(client.store_consumer_position(
                    &self.consumer,
                    &self.stream,
                    &self.topic,
                    &checkpoint,
                ))
                .await
            }
            OffsetMutation::DeletePosition(checkpoint) => {
                run(client.delete_consumer_position(
                    &self.consumer,
                    &self.stream,
                    &self.topic,
                    &checkpoint,
                ))
                .await
            }
        };
        if let Err(error) = &result
            && unknown_outcome(error).is_none()
            && let Some(pending) = pending_uncertain
        {
            pending.clear_if_definitive();
        }
        result
    }
}

impl Generations {
    /// Lets a seek go on only while the close did not start.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] once the close started.
    const fn admit(&self) -> Result<(), IggyError> {
        if self.closed {
            return Err(IggyError::InvalidConfiguration);
        }
        Ok(())
    }
}

/// Holds the reads of a partition while its seek writes the stored offset. Dropping it lets them
/// start again.
pub struct SeekHold {
    progress: Arc<Progress>,
    partition: u32,
    /// The generation of the partition when the fetch loop answered the hold, so at the write.
    generation: Option<u64>,
    /// The assignment of the partition when the hold was acquired.
    assignment: Option<u64>,
    /// The session at the write. In a new session another member can have stored progress.
    session: u64,
    /// See [`LostWrite::before`].
    #[expect(
        clippy::option_option,
        reason = "the outer None means that the seek did not look the offset up, the inner None that the server held none"
    )]
    before: Option<Option<u64>>,
}

impl SeekHold {
    pub(crate) const fn assignment(&self) -> Option<u64> {
        self.assignment
    }

    async fn target(
        &mut self,
        context: Option<PartitionContext>,
        offset: u64,
    ) -> Result<(Option<PartitionContext>, WriteKind), IggyError> {
        if self.progress.consumer.kind != ConsumerKind::ConsumerGroup {
            return Ok((context, WriteKind::Reposition));
        }
        let partition = self.partition;
        let lost = IggyError::ConsumerGroupPartitionNotOwned(0, partition);
        let Some(assignment) = self.assignment else {
            return Err(lost);
        };
        if self.progress.assignment(partition, None) != Some(assignment) {
            return Err(lost);
        }
        if let Some(owner) = context
            && owner.owner_generation != 0
            && !self.progress.is_stale(partition, owner)
            && !self.progress.needs_owner_verification(partition)
            && (self.progress.last_seen_owner(partition) == owner.owner_generation
                || self
                    .progress
                    .delivered_here(partition)
                    .is_some_and(|last| same_incarnation_and_owner(last.context(), owner))
                || !self
                    .progress
                    .generations()
                    .ownership
                    .contains_key(&partition))
        {
            return Ok((Some(owner), WriteKind::Held(assignment)));
        }
        let checkpoint = Checkpoint::new(partition, offset, context.unwrap_or_default());
        let installed = self
            .progress
            .for_installed_owner(
                OffsetMutation::StorePosition(checkpoint),
                self.assignment,
                true,
            )
            .await;
        match installed {
            OwnerResolution::Ready(OffsetMutation::StorePosition(target), stored)
                if target.context().owner_generation != 0 =>
            {
                self.progress.observe_initial_stored(partition, stored);
                self.before = Some(stored);
                Ok((Some(target.context()), WriteKind::Held(assignment)))
            }
            OwnerResolution::Failed(error) => Err(error),
            OwnerResolution::Ready(..) | OwnerResolution::AssignmentEnded => Err(lost),
        }
    }

    pub(crate) async fn store(
        mut self,
        offset: u64,
        context: Option<PartitionContext>,
        start: Option<PollingStrategy>,
    ) -> Result<(), IggyError> {
        let partition = self.partition;
        let assignment = self.assignment;
        let (context, kind) = self.target(context, offset).await?;
        self.look_up_before().await?;
        let progress = Arc::clone(&self.progress);
        self.finish(async move {
            let stored = Checkpoint::new(partition, offset, context.unwrap_or_default());
            if context.is_some() {
                progress.store_position(stored, kind).await?;
            } else {
                progress.store_offset(partition, offset).await?;
            }
            if let Some(start) = start {
                progress.resume_after_in(stored, start, assignment);
            } else {
                progress.read_after(stored, assignment);
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn delete(
        mut self,
        context: Option<PartitionContext>,
        start: PollingStrategy,
    ) -> Result<(), IggyError> {
        let partition = self.partition;
        let assignment = self.assignment;
        let (context, kind) = self.target(context, 0).await?;
        let progress = Arc::clone(&self.progress);
        let stored = if let Some(stored) = self.before {
            stored
        } else {
            let stored = progress.stored_offset(partition).await?;
            progress.observe_initial_stored(partition, stored);
            stored
        };
        self.keep_before(stored);
        self.finish(async move {
            progress
                .delete_stored(partition, stored, context, kind)
                .await?;
            let _: Option<u64> = progress.seek_in(partition, start, assignment);
            Ok(())
        })
        .await
    }

    /// For a position that names no offset, or a partition without a delivered message, looks
    /// up the stored offset before the writes. After a write with an unknown outcome, a position
    /// that names no offset moves to it, so the next read skips no message, and the close puts
    /// it back while nothing was delivered.
    pub(crate) async fn look_up_before(&mut self) -> Result<(), IggyError> {
        if self.before.is_none() && self.needs_before() {
            let stored = self.progress.stored_offset(self.partition).await?;
            self.progress.observe_initial_stored(self.partition, stored);
            self.before = Some(stored);
        }
        Ok(())
    }

    /// [`Self::look_up_before`] for a seek that looked up `stored` itself.
    pub(crate) fn keep_before(&mut self, stored: Option<u64>) {
        if self.needs_before() {
            self.before = Some(stored);
        }
    }

    /// Without a delivered message of the current assignment, the close can restore no other
    /// offset.
    fn needs_before(&self) -> bool {
        let held = self
            .progress
            .generations()
            .held
            .get(&self.partition)
            .copied();
        held == Some(Held::QuietUnnamed) || self.progress.delivered_here(self.partition).is_none()
    }

    /// Runs the writes of a seek and its move in a task of its own, which keeps the hold until
    /// they end. So a caller that drops the seek once the writes started still lets them finish,
    /// and the move follow on success. A later seek and the close wait for that task, and the
    /// close ends its retries, as does a deadline of the caller. The task logs a failure that no
    /// caller takes.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] once the close started: the seek then writes nothing.
    /// Otherwise the error of `write`.
    pub(crate) async fn finish(
        self,
        write: impl Future<Output = Result<(), IggyError>> + Send + 'static,
    ) -> Result<(), IggyError> {
        self.progress.start_writes(self.partition)?;
        // The task runs outside the deadline scope of the caller.
        let deadline = binary_deadline_in_force();
        let (sender, receiver) = oneshot::channel();
        drop(tokio::spawn(async move {
            let partition = self.partition;
            let mut result = match deadline {
                Some(deadline) => with_deadline(deadline, write).await,
                None => write.await,
            };
            if let Err(error) = &result
                && let Some(operation) = unknown_outcome(error)
            {
                self.progress
                    .lose_write(
                        partition,
                        self.generation,
                        self.session,
                        operation,
                        self.before,
                    )
                    .await;
                if matches!(result, Err(IggyError::OperationUncertain(_))) {
                    result = Err(IggyError::TransientNotCommitted);
                }
            }
            drop(self);
            if let Err(Err(error)) = sender.send(result) {
                warn!(partition, %error, "A seek that its caller dropped failed to write");
            }
        }));
        receiver.await.unwrap_or(Err(IggyError::ClientShutdown))
    }
}

impl Drop for SeekHold {
    fn drop(&mut self) {
        self.progress.release(self.partition);
    }
}

async fn wait_until_deadline(
    notified: tokio::sync::futures::Notified<'_>,
    deadline: Option<Instant>,
) -> Result<(), IggyError> {
    if let Some(deadline) = deadline {
        timeout_at(deadline, notified)
            .await
            .map_err(|_| IggyError::TransientNotAccepted)
    } else {
        notified.await;
        Ok(())
    }
}

/// The server can store the offsets of a committing read whose reply never reaches the
/// application. Dropping this forgets the commit record of each partition that it holds, where
/// the record equals the delivered message, so the `OnRead` close stores that message again,
/// which moves the server offset back to it.
pub struct PendingCommit {
    partitions: Vec<u32>,
    progress: Arc<Progress>,
}

impl PendingCommit {
    pub(crate) const fn new(progress: Arc<Progress>, partitions: Vec<u32>) -> Self {
        Self {
            partitions,
            progress,
        }
    }

    /// Every committed batch reaches the application, except the ones of `lost`.
    pub(crate) fn settle(mut self, lost: Vec<u32>) {
        self.partitions = lost;
    }
}

impl Drop for PendingCommit {
    fn drop(&mut self) {
        for partition in &self.partitions {
            let delivered = self.progress.last_delivered(*partition);
            let _: Option<(u32, Checkpoint)> = self
                .progress
                .committed
                .remove_if(partition, |_, committed| delivered == Some(*committed));
        }
    }
}

/// Whether a write that failed with `error` may have landed, with the operation that the client
/// retains for it. HTTP retains none and reports such a write as
/// [`IggyError::TransientNotCommitted`].
#[expect(
    clippy::option_option,
    reason = "the outer None means that the write did not land, the inner None that no operation is retained for it"
)]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "IggyError has hundreds of variants, and each one not named here means that the write did not land"
)]
const fn unknown_outcome(error: &IggyError) -> Option<Option<u64>> {
    match error {
        IggyError::OperationUncertain(operation) => Some(Some(*operation)),
        IggyError::TransientNotCommitted => Some(None),
        _ => None,
    }
}

/// Resolves when the caller's deadline in force expires, or stays pending when none is set.
async fn caller_deadline_reached() {
    match binary_deadline_in_force() {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn bound_http_store(
    bound_http: bool,
    op: impl Future<Output = Result<(), IggyError>>,
) -> Result<(), IggyError> {
    if bound_http {
        tokio::select! {
            biased;
            () = OperationDriver::store_deadline_reached() => Err(IggyError::TransientNotCommitted),
            result = op => result,
        }
    } else {
        op.await
    }
}

const fn partition_of(mutation: OffsetMutation) -> Option<u32> {
    match mutation {
        OffsetMutation::Store { partition_id, .. } => Some(partition_id),
        OffsetMutation::Delete { partition_id } => partition_id,
        OffsetMutation::StorePosition(checkpoint) | OffsetMutation::DeletePosition(checkpoint) => {
            Some(checkpoint.partition_id())
        }
    }
}

fn mutation_target(mutation: OffsetMutation) -> Option<(u32, u64, Option<PartitionContext>, u64)> {
    match mutation {
        OffsetMutation::Store {
            partition_id,
            offset,
        } => Some((partition_id, offset, None, 0)),
        OffsetMutation::Delete { partition_id } => partition_id.map(|id| (id, 0, None, 0)),
        // A context without an incarnation names the history of the route, as none does.
        OffsetMutation::StorePosition(checkpoint) | OffsetMutation::DeletePosition(checkpoint) => {
            Some((
                checkpoint.partition_id(),
                checkpoint.offset(),
                Some(checkpoint.context()).filter(|context| context.incarnation != 0),
                checkpoint.context().owner_generation,
            ))
        }
    }
}

fn owner_probe_strategy(
    partition: u32,
    offset: u64,
    history: Option<PartitionContext>,
) -> PollingStrategy {
    history.map_or_else(
        || PollingStrategy::offset(offset),
        |context| {
            PollingStrategy::continuation(
                partition,
                PollingKind::Offset,
                offset,
                PartitionContext {
                    owner_generation: 0,
                    ..context
                },
            )
        },
    )
}

const fn mutation_for_owner(
    mutation: OffsetMutation,
    partition: u32,
    offset: u64,
    installed: PartitionContext,
) -> OffsetMutation {
    let stamp = match mutation {
        OffsetMutation::StorePosition(checkpoint) | OffsetMutation::DeletePosition(checkpoint) => {
            checkpoint.stamp()
        }
        OffsetMutation::Store { .. } | OffsetMutation::Delete { .. } => None,
    };
    let checkpoint = Checkpoint::stamped(partition, offset, installed, stamp);
    match mutation {
        OffsetMutation::Store { .. } | OffsetMutation::StorePosition(_) => {
            OffsetMutation::StorePosition(checkpoint)
        }
        OffsetMutation::Delete { .. } | OffsetMutation::DeletePosition(_) => {
            OffsetMutation::DeletePosition(checkpoint)
        }
    }
}

/// Offsets are comparable only within one partition incarnation and owner. The metadata frontier
/// is left out: another group's ownership change can advance it between two polls of the same
/// partition.
pub const fn same_incarnation_and_owner(left: PartitionContext, right: PartitionContext) -> bool {
    left.incarnation == right.incarnation && left.owner_generation == right.owner_generation
}
