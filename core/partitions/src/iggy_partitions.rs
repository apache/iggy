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

use crate::free_space::{DonorTurn, TransferLease, TransferSlots};
use crate::iggy_partition::ReliefFlush;
use crate::poll_plan::{PollPlan, PollReadResult};
use crate::primary_flow::PrimaryFlows;
use crate::repair_memory::{Relief, RepairRingShed, RingCharge, RingTicket};
use crate::state_transfer::TransferSlot;
use crate::stream_keyring::{StreamKeyIdentity, StreamKeyring};
use crate::types::PartitionsConfig;
use crate::{IggyPartition, Partition, PollingArgs, PollingConsumer};
use crate::{LinkedAppendError, LinkedGap};
use crate::{PollCompletion, PollReplication};
use ahash::AHashMap;
use consensus::{
    Consensus, Plane, PlaneIdentity, TickClock, VsrConsensus, build_deny_reply_from_request_header,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, Operation, PrepareHeader, PrepareOkHeader, ReplyHeader,
    RoutedRequestHeader,
};
use iggy_common::{EncryptorKind, IggyError, ServerKeyContext, StreamEncryption};
use iggy_object_store::{PartitionManifest, PositionHolder};
use journal::superblock::{PingPongSuperblock, SuperblockStore};
use message_bus::MessageBus;
use server_common::Message;
use server_common::diagnostics::PARTITION_REFUSED_MARKER;
use server_common::disk_io::DiskIo;
use server_common::send_messages::{ChecksumMode, convert_request_message, encrypt_batch_request};
use server_common::sharding::{IggyNamespace, LocalIdx, ShardId};
use std::cell::Cell;
use std::cell::{RefCell, UnsafeCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU64;
use std::ops::RangeInclusive;
use std::rc::{Rc, Weak};
use std::sync::Arc;

use std::sync::atomic::Ordering;
use std::task::Waker;
use tracing::{error, info, warn};

#[derive(Clone, Copy)]
struct PartitionFence {
    revision: u64,
    recovery_view: Option<u32>,
}

/// RAII counter for live [`IggyPartitions::with_partition`] borrows. The
/// decrement runs on `Drop`, so a panic inside the closure still restores the
/// count instead of poisoning the `remove` tripwire for the rest of the
/// process.
#[cfg(debug_assertions)]
struct BorrowGuard<'a>(&'a Cell<u32>);

#[cfg(debug_assertions)]
impl<'a> BorrowGuard<'a> {
    fn new(cell: &'a Cell<u32>) -> Self {
        cell.set(cell.get() + 1);
        Self(cell)
    }
}

#[cfg(debug_assertions)]
impl Drop for BorrowGuard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

/// Per-shard collection of all partitions.
///
/// This struct manages ALL partitions assigned to a single shard, regardless
/// of which stream/topic they belong to.
///
/// The partitions live in a slab. A partition keeps its slot, its
/// [`LocalIdx`], from insert to removal, and a removal frees the slot for a
/// later insert. The slot is NOT the `partition_id` within `IggyNamespace`:
/// shard 0 might hold `partition_ids` [0, 2, 4] in slots [0, 1, 2].
pub struct IggyPartitions<B, SB = PingPongSuperblock>
where
    B: MessageBus,
{
    shard_id: ShardId,
    config: PartitionsConfig,
    /// The slab, indexed by `LocalIdx`. A removed partition leaves `None`.
    ///
    /// # Safety invariant
    ///
    /// Only [`Self::try_insert`] and [`Self::remove`] borrow the array exclusively.
    /// No slot reference or iterator can span a mutation. Boot fills the array
    /// before the pump starts. The server then routes changes through the pump
    /// via `ReconcileOp`. The simulator also reconciles between pump turns.
    /// Its slot walks finish before suspension, and the executor polls no task
    /// while the driver publishes or removes a partition.
    slots: UnsafeCell<Vec<Option<Slot<B, SB>>>>,
    /// Vacant slots, reused last freed first.
    free_slots: RefCell<Vec<LocalIdx>>,
    /// The deadlines at which the shard tick next visits each
    /// slot, by `LocalIdx`: [`WAKE_NOW`] for a slot that the next tick
    /// visits, [`WAKE_NEVER`] for a vacant one. Dense and apart from the
    /// slots, because every tick scans it whole.
    ///
    /// A slot sleeps only after [`Self::settle`], which the shard calls with
    /// a tick for a partition with nothing to do before it. Every accessor
    /// that hands out a partition wakes its slot, so no path that reaches a
    /// partition through this table can leave it asleep with new work.
    wake_at: RefCell<Vec<Cell<WakeAt>>>,
    /// Sum of the [`GaugeShare`] of every slot.
    gauge_sums: Cell<GaugeShare>,
    /// Slot of each namespace. Never iterated, so its per-process hash order
    /// cannot reach the simulator schedule: every walk follows the slots.
    namespace_to_local: RefCell<AHashMap<IggyNamespace, LocalIdx>>,
    /// Tombstone gate: reconciler sets it synchronously before awaiting
    /// disk delete; pump clears on `ConfirmRemove`. Pump's `Plane::on_*`
    /// short-circuits frames hitting a tombstoned namespace.
    ///
    /// `RefCell` (not `UnsafeCell`) because both the reconciler task and
    /// the pump task mutate it, so the single-pump invariant protecting
    /// `slots` does NOT hold here. Compio's per-shard runtime is
    /// single-threaded, so runtime borrow checks suffice; callers must not
    /// hold a borrow across `.await`.
    tombstoned: RefCell<AHashMap<IggyNamespace, Option<PartitionFence>>>,
    /// Stream encryptors by stream incarnation, opened with this node's keys.
    /// Same single-threaded borrow rules as `tombstoned`.
    keyring: RefCell<StreamKeyring>,
    /// Reconciler fences must not borrow a partition held by the pump across await.
    teardown: RefCell<AHashMap<IggyNamespace, crate::PartitionTeardown>>,
    /// Namespaces whose consumer group offsets need a sweep, shared with every
    /// partition here. Same single-threaded borrow rules as `tombstoned`.
    consumer_group_offsets_dirty: Rc<RefCell<BTreeSet<IggyNamespace>>>,
    /// Namespaces inserted while their copy waited for its history or held a
    /// history mark. Only a build or a load sets either, so a walk of this set
    /// finds every copy whose acknowledgements still wait.
    unsettled_history: RefCell<BTreeSet<IggyNamespace>>,
    awaiting_load: RefCell<BTreeSet<IggyNamespace>>,
    changed_tombstones: RefCell<BTreeSet<IggyNamespace>>,
    commit_signals: Rc<crate::types::CommitSignals>,
    persistence_notifier: RefCell<Option<crate::PersistenceNotifier>>,
    io_notifier: RefCell<Option<(crate::PartitionIoNotifier, usize)>>,
    /// Where the partitions here read their remote segments from. `None` on a
    /// shard without an object store.
    remote_segments: RefCell<Option<Rc<crate::RemoteSegments>>>,
    /// What the shard keeps of what it reads from object stores, which the
    /// reads of its own store and of its geo peers share.
    read_cache: RefCell<Option<Rc<crate::ReadCache>>>,
    #[cfg(feature = "simulator")]
    read_runtime: RefCell<Option<Rc<dyn crate::ReadRuntime>>>,
    /// Where the partitions that follow another cluster's log read it from,
    /// by the peer's origin name.
    peer_remote_segments: RefCell<Vec<(String, Rc<crate::RemoteSegments>)>>,
    /// Where the partitions that follow another cluster's log read the copy
    /// that this cluster keeps of it, by the peer's origin name. Only the
    /// peers that keep a copy have one.
    peer_copy_remote_segments: RefCell<Vec<(String, Rc<crate::RemoteSegments>)>>,
    repair_memory: Option<Arc<crate::RepairMemoryBudget>>,
    repair_rings: Option<Rc<crate::RepairRingBudget>>,
    /// The delays of the checkpoint rule. `None` leaves the rule off.
    checkpoint_delays: Option<crate::CheckpointDelays>,
    /// Partitions due for a checkpoint, oldest first. One entry per
    /// partition, see [`IggyPartition::in_checkpoint_queue`]. A due partition
    /// waits here asleep, so a burst of deadlines does not keep every one of
    /// them awake until a start slot frees.
    checkpoint_queue: RefCell<VecDeque<(IggyNamespace, crate::CheckpointTrigger)>>,
    /// Partitions that the queue requested a checkpoint for, until it ends.
    /// One entry per partition. Read from their state on every pop, so a
    /// cancel or a fence cannot leak a slot of
    /// [`QUEUED_CHECKPOINTS_IN_FLIGHT_MAX`].
    checkpoints_in_flight: RefCell<Vec<IggyNamespace>>,
    /// This shard's share of the WAL bytes above the checkpoints. `None`
    /// leaves the reload budget off.
    wal_reload_bytes_max: Option<u64>,
    /// The first-op stamps of the partitions, oldest first, as (namespace,
    /// tick). An entry whose partition no longer holds that stamp is stale.
    /// See [`Self::queue_reload_checkpoints`].
    reload_order: RefCell<VecDeque<(IggyNamespace, u64)>>,
    /// The partitions in the checkpoint queue or checkpointing that count
    /// toward the excess of the reload budget.
    reload_queued: RefCell<Vec<IggyNamespace>>,
    /// Receiving-side transfer sessions alive on this shard. Each holds a
    /// [`TransferSlot`] on this count.
    transfers_inflight: Rc<Cell<usize>>,
    /// Live journal gaps share the receiver queue without reserving a donor.
    transfer_sources: RefCell<BTreeMap<Option<u8>, TransferSource>>,
    transfer_waiters: RefCell<BTreeMap<IggyNamespace, TransferWaiter>>,
    queued_for_slot: Cell<bool>,
    recovering_partitions: Cell<usize>,
    transfer_space: Option<Arc<crate::FreeSpaceReserve>>,
    transfer_slots: Option<TransferSlots>,
    /// The consensus timers of every partition here run on this clock.
    /// [`Self::try_insert`] installs it.
    tick_clock: TickClock,
    primary_flows: PrimaryFlows,
    loopback_ready: Rc<LoopbackReady>,
    /// Debug-only tripwire: counts live [`Self::with_partition`] borrows so
    /// `remove` can assert no partition leaves while a sanctioned non-pump
    /// read borrow is outstanding. Cannot fire for correct code: the closure
    /// is `FnOnce` (so it cannot span an `.await`) and [`BorrowGuard`]
    /// decrements on unwind, so a panic inside it does not leave the count
    /// stuck.
    #[cfg(debug_assertions)]
    borrow_active: Cell<u32>,
}

/// A live slot of [`IggyPartitions`].
///
/// The `Box` keeps the partition at one address while the slot array grows.
/// The `UnsafeCell` lets a `&mut` to the partition come from a shared borrow
/// of the array, so a walk over the slots stays valid while the pump mutates
/// the partitions it visits.
struct Slot<B, SB>
where
    B: MessageBus,
{
    namespace: IggyNamespace,
    partition: Box<UnsafeCell<IggyPartition<B, SB>>>,
    sent_report: Cell<SentReport>,
    gauge_share: Cell<GaugeShare>,
    /// The first-op stamp of the partition that the reload order last got,
    /// held as tick + 1, so that `None` takes no more than 8 B.
    reload_stamp: Cell<Option<NonZeroU64>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct TransferWaiter {
    donor: Option<u8>,
    priority: bool,
    retry_at: u64,
}

/// A serving shard may admit only one group. Hold excess requests here
/// instead of cycling through the remote admission queue. The weak lease
/// follows the receiver through installation without pinning its resources.
#[derive(Default)]
struct TransferSource {
    active: Weak<TransferLease>,
    waiting: BTreeSet<(u64, IggyNamespace)>,
    reserved: Option<(u64, IggyNamespace)>,
    exclusive: Option<Rc<DonorTurn>>,
    queued: bool,
}

impl TransferSource {
    fn queue_if_ready(&mut self, slots: &TransferSlots, node: u8, shard: ShardId, now: u64) {
        let ready =
            self.exclusive.is_none() && self.active.strong_count() == 0 && self.next(now).is_some();
        if ready != self.queued {
            slots.donor_waiters(node).set_waiting(shard, ready);
            self.queued = ready;
        }
    }

    fn next(&self, now: u64) -> Option<(u64, IggyNamespace)> {
        self.reserved
            .filter(|&(retry_at, _)| self.exclusive.is_some() || retry_at <= now)
            .or_else(|| {
                self.waiting
                    .first()
                    .copied()
                    .filter(|&(retry_at, _)| retry_at <= now)
            })
    }
}

/// A sleeping partition, as the check for missed wake-ups reads it.
pub struct Sleeper<'a, B, SB>
where
    B: MessageBus,
{
    /// The namespace of the partition in the slot.
    pub namespace: IggyNamespace,
    /// The partition, borrowed without a wake.
    pub partition: &'a IggyPartition<B, SB>,
    /// What the shard last reported of it, as the slot holds it.
    pub sent_report: SentReport,
    /// The first of these deadlines makes the partition due.
    pub wake_at: WakeAt,
    /// Whether its recorded [`GaugeShare`] equals its levels now.
    pub gauge_share_current: bool,
}

/// VSR timers count logical ticks. Replication and member lag use the bus
/// clock, which can run ahead when a tick takes longer than its interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeAt {
    /// Deadline on the shard's VSR clock.
    pub tick: u64,
    /// Deadline on the monotonic bus clock.
    pub micros: u64,
}

/// A slot that the next shard tick visits.
const WAKE_NOW: WakeAt = WakeAt { tick: 0, micros: 0 };
/// A vacant slot. No tick reaches it.
const WAKE_NEVER: WakeAt = WakeAt {
    tick: u64::MAX,
    micros: u64::MAX,
};

/// Checkpoints that the queue keeps requested or running on one shard. Each
/// partition has its own WAL writer, so this caps the WAL rewrites and their
/// syncs that run at the same time.
pub const QUEUED_CHECKPOINTS_IN_FLIGHT_MAX: usize = 64;

/// Queue entries one tick takes. An entry whose partition has nothing left
/// to cover costs one lookup and no start, and this bounds the tick when
/// many entries went stale, after a burst of checkpoints by the WAL size
/// trigger for example.
const CHECKPOINT_QUEUE_POPS_PER_TICK_MAX: usize = 256;

/// Partitions that the reload budget counts as queued on one shard: the
/// running checkpoints and as many waiting. The budget then feeds the queue
/// as fast as it drains, not with every partition at once.
const RELOAD_CHECKPOINTS_QUEUED_MAX: usize = 2 * QUEUED_CHECKPOINTS_IN_FLIGHT_MAX;

/// Entries of the reload order that one tick takes, stale ones too.
const RELOAD_ORDER_POPS_PER_TICK_MAX: usize = 256;

/// Entries of the reload order per partition before a push drops every
/// stale entry. A partition holds one stamp at a time, so the order then
/// keeps at most one entry per partition.
const RELOAD_ORDER_ENTRIES_PER_PARTITION_MAX: usize = 2;

/// Flushes that the journal budget of one shard asks per tick. Each writes a
/// segment batch of its own.
const RELIEF_FLUSHES_PER_TICK_MAX: usize = 16;

/// Partitions that one shed visits in a queue of relief or of commands. A
/// visit that takes nothing costs one lookup, and this bounds the tick when
/// many partitions cannot flush.
const SHED_VISITS_PER_TICK_MAX: usize = 256;

/// How long a skipped or asked flush counts as relief, in ticks: one view
/// change and its retry. After it, the shed drops for that relief.
pub const RELIEF_WAIT_TICKS: u64 = 2 * consensus::TimeoutManager::VIEW_CHANGE_STATUS_TICKS;

/// What one partition last added to the shard gauges that count sleeping
/// partitions too.
///
/// The shard tick visits only the partitions with work, so it cannot sum
/// these levels over all of them: each visit replaces the share of its
/// partition, and [`IggyPartitions::gauge_sums`] is the total.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GaugeShare {
    /// Storage recovery stays visible while waiting for a source.
    pub storage_recovering: usize,
    /// Placement also counts missing copies, including learners between retries.
    pub recovery_backlog: usize,
    /// Partitions holding off voluntary primary moves, including sleeping voters.
    pub failover_pending: usize,
    /// Bytes of the partition's WAL on disk, 0 without a WAL writer.
    pub wal_disk_bytes: u64,
    /// Bytes that the partition's WAL retains, 0 without a WAL writer.
    pub wal_retained_bytes: u64,
    /// The retained bytes above the checkpoints, which a boot loads again.
    pub wal_reload_bytes: u64,
    /// Entries that the partition's repair ring pins.
    pub repair_ring_entries: usize,
    /// Bytes that the partition's repair ring pins.
    pub repair_ring_bytes: u64,
    /// Messages covered by in-memory poll windows.
    pub poll_window_offsets: u64,
    /// Encoded batch bytes in those windows.
    pub poll_window_bytes: u64,
    /// Stored segments that a verify pass found with an object missing.
    pub stored_segments_missing: usize,
    /// Stored segments that a verify pass found with an object that differs
    /// from the chain's record.
    pub stored_segments_diverged: usize,
}

impl GaugeShare {
    const fn replaced(self, old: Self, new: Self) -> Self {
        Self {
            storage_recovering: self.storage_recovering - old.storage_recovering
                + new.storage_recovering,
            recovery_backlog: self.recovery_backlog - old.recovery_backlog + new.recovery_backlog,
            failover_pending: self.failover_pending - old.failover_pending + new.failover_pending,
            stored_segments_missing: self.stored_segments_missing - old.stored_segments_missing
                + new.stored_segments_missing,
            stored_segments_diverged: self.stored_segments_diverged - old.stored_segments_diverged
                + new.stored_segments_diverged,
            wal_disk_bytes: self.wal_disk_bytes - old.wal_disk_bytes + new.wal_disk_bytes,
            wal_retained_bytes: self.wal_retained_bytes - old.wal_retained_bytes
                + new.wal_retained_bytes,
            wal_reload_bytes: self.wal_reload_bytes - old.wal_reload_bytes + new.wal_reload_bytes,
            repair_ring_entries: self.repair_ring_entries - old.repair_ring_entries
                + new.repair_ring_entries,
            repair_ring_bytes: self.repair_ring_bytes - old.repair_ring_bytes
                + new.repair_ring_bytes,
            poll_window_offsets: self.poll_window_offsets - old.poll_window_offsets
                + new.poll_window_offsets,
            poll_window_bytes: self.poll_window_bytes - old.poll_window_bytes
                + new.poll_window_bytes,
        }
    }
}

/// What the shard last sent shard 0 about one partition, so it reports again
/// only on a change.
///
/// The slot holds it, not [`IggyPartition`], which fills its allocator size
/// class. A removal drops it with the slot, and a reused slot starts from the
/// default, which owes a first report.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SentReport {
    /// The view of the last placement report, and of the last status.
    pub view: u32,
    /// The configuration epoch of `view`.
    pub configuration_epoch: u64,
    /// The in-sync nodes of the last status, 0 after a retraction.
    pub in_sync_nodes: u32,
    /// The shard tick that last checked the counters.
    pub checked_at: u64,
    /// A placement report went out.
    pub placed: bool,
    /// The last status went out from the acting primary, not as a retraction.
    pub primary: bool,
    /// The partition waits in the shard's report queue.
    pub queued: bool,
}

impl<B, SB> Slot<B, SB>
where
    B: MessageBus,
{
    #[expect(
        unsafe_code,
        reason = "a shared borrow of the boxed partition: no `&mut` from `IggyPartitions::get_mut` \
                  to that partition may be live while it is; the `slots` field doc and the docs \
                  of the `&mut` accessors leave that to the callers on the pump task"
    )]
    fn partition(&self) -> &IggyPartition<B, SB> {
        // SAFETY: a shared borrow, sound while no `&mut` from
        // `IggyPartitions::get_mut` to this partition is live: the same pump
        // discipline that `&mut` relies on.
        unsafe { &*self.partition.get() }
    }
}

#[derive(Default)]
struct LoopbackReady {
    partitions: RefCell<BTreeMap<IggyNamespace, crate::PartitionIncarnation>>,
    waker: RefCell<Option<Waker>>,
}

impl LoopbackReady {
    fn wake(&self) {
        let waker = self.waker.borrow().clone();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<B: MessageBus, SB> Drop for IggyPartitions<B, SB> {
    fn drop(&mut self) {
        if let Some(slots) = &self.transfer_slots {
            if self.queued_for_slot.get() {
                slots.receivers.set_waiting(self.shard_id, false);
            }
            for (&node, source) in self.transfer_sources.get_mut().iter() {
                if source.queued
                    && let Some(node) = node
                {
                    slots.donor_waiters(node).set_waiting(self.shard_id, false);
                }
            }
        }
        if let Some(node) = &self.transfer_space {
            node.update_recovering(self.recovering_partitions.get(), 0);
        }
    }
}

impl<B, SB> IggyPartitions<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// An empty collection for shard `shard_id`, with no slot reserved.
    #[must_use]
    pub fn new(shard_id: ShardId, config: PartitionsConfig) -> Self {
        Self::with_capacity(shard_id, config, 0)
    }

    /// Reserves slots and index entries for `capacity` partitions.
    #[must_use]
    pub fn with_capacity(shard_id: ShardId, config: PartitionsConfig, capacity: usize) -> Self {
        let keyring = RefCell::new(StreamKeyring::new(Arc::clone(&config.key_context)));
        Self {
            shard_id,
            config,
            slots: UnsafeCell::new(Vec::with_capacity(capacity)),
            free_slots: RefCell::new(Vec::new()),
            wake_at: RefCell::new(Vec::with_capacity(capacity)),
            gauge_sums: Cell::default(),
            namespace_to_local: RefCell::new(AHashMap::with_capacity(capacity)),
            tombstoned: RefCell::new(AHashMap::new()),
            keyring,
            teardown: RefCell::new(AHashMap::new()),
            consumer_group_offsets_dirty: Rc::default(),
            unsettled_history: RefCell::default(),
            awaiting_load: RefCell::default(),
            changed_tombstones: RefCell::default(),
            commit_signals: Rc::default(),
            persistence_notifier: RefCell::new(None),
            io_notifier: RefCell::new(None),
            remote_segments: RefCell::new(None),
            read_cache: RefCell::new(None),
            #[cfg(feature = "simulator")]
            read_runtime: RefCell::new(None),
            peer_remote_segments: RefCell::default(),
            peer_copy_remote_segments: RefCell::default(),
            repair_memory: None,
            repair_rings: None,
            checkpoint_delays: None,
            checkpoint_queue: RefCell::default(),
            checkpoints_in_flight: RefCell::default(),
            wal_reload_bytes_max: None,
            reload_order: RefCell::default(),
            reload_queued: RefCell::default(),
            transfers_inflight: Rc::default(),
            transfer_sources: RefCell::default(),
            transfer_waiters: RefCell::default(),
            queued_for_slot: Cell::default(),
            recovering_partitions: Cell::default(),
            transfer_space: None,
            transfer_slots: None,
            tick_clock: TickClock::default(),
            primary_flows: PrimaryFlows::default(),
            loopback_ready: Rc::default(),
            #[cfg(debug_assertions)]
            borrow_active: Cell::new(0),
        }
    }

    /// Reserves unproven repairs and snapshot repair tails of every partition
    /// inserted from now on against `budget`, which the shards of the node
    /// share.
    #[must_use]
    pub fn with_repair_memory(mut self, budget: Arc<crate::RepairMemoryBudget>) -> Self {
        self.repair_memory = Some(budget);
        self
    }

    /// Makes every transfer slot of this shard also take one of `slots`, the
    /// free transfer slots that the shards of the node share.
    #[must_use]
    pub fn with_transfer_slots(mut self, slots: TransferSlots) -> Self {
        self.transfer_slots = Some(slots);
        self
    }

    /// Charges the receiving-side transfer sessions of this shard to the
    /// node's free-space `reserve`: each session then also counts against the
    /// node's session cap and reserves its staging bytes before it pulls.
    /// `None` charges nothing to the node.
    #[must_use]
    pub fn with_transfer_space(mut self, reserve: Option<Arc<crate::FreeSpaceReserve>>) -> Self {
        let recovering = self.recovering_partitions.get();
        if let Some(node) = &self.transfer_space {
            node.update_recovering(recovering, 0);
        }
        if let Some(node) = &reserve {
            node.update_recovering(0, recovering);
        }
        self.transfer_space = reserve;
        self
    }

    /// Simulated partitions charge pending WAL bytes to the same reserve as
    /// the replica's incoming transfers.
    #[cfg(feature = "simulator")]
    #[must_use]
    pub fn transfer_space(&self) -> Option<Arc<crate::FreeSpaceReserve>> {
        self.transfer_space.clone()
    }

    /// A slot for one receiving-side transfer session: `None` while `cap`
    /// sessions are alive on this shard, while the node has no free slot
    /// left, when [`Self::with_transfer_slots`] set the node's count, or while
    /// `cap` sessions are alive on the node, when [`Self::with_transfer_space`]
    /// set the node's reserve. Queued shards have first claim on free slots,
    /// including when a live journal gap escalates to a transfer.
    /// The slot gives its counts back when it drops.
    #[must_use]
    pub fn try_transfer_slot(&self, cap: usize) -> Option<TransferSlot> {
        // Count and take under one lock so two shards cannot both take a spare slot.
        let mut receivers = self
            .transfer_slots
            .as_ref()
            .map(|slots| slots.receivers.lock());
        if let Some(queue) = &receivers {
            let free = self.free_transfer_slots(cap);
            if queue.len() >= free && !queue.iter().take(free).any(|&id| id == self.shard_id) {
                return None;
            }
        }
        let slot = TransferSlot::try_acquire(
            &self.transfers_inflight,
            self.transfer_space.as_ref(),
            self.transfer_slots.as_ref().map(|slots| &slots.available),
            cap,
        )?;
        if let Some(queue) = &mut receivers
            && self.queued_for_slot.replace(false)
        {
            queue.retain(|&id| id != self.shard_id);
        }
        drop(receivers);
        Some(slot)
    }

    /// Only missing materializations also reserve a donor.
    #[must_use]
    pub fn try_recovery_slot(
        &self,
        cap: usize,
        node: u8,
        namespace: IggyNamespace,
    ) -> Option<TransferSlot> {
        let mut sources = self.transfer_sources.borrow_mut();
        let source = sources.entry(Some(node)).or_default();
        let now = self.tick_clock.now();
        if source.active.strong_count() != 0
            || source
                .next(now)
                .is_some_and(|(retry_at, next)| retry_at > now || next != namespace)
            || (source.exclusive.is_none()
                && self
                    .transfer_slots
                    .as_ref()
                    .is_some_and(|slots| slots.donor_busy(node, self.shard_id)))
        {
            return None;
        }
        let mut slot = self.try_transfer_slot(cap)?;
        slot.donor = Some(if let Some(turn) = source.exclusive.take() {
            turn
        } else {
            let turn = DonorTurn::acquire(self.transfer_slots.as_ref(), node, self.shard_id)?;
            source.queued = false;
            turn
        });
        source.active = Rc::downgrade(&slot.lease);
        Some(slot)
    }

    /// A retry blocked on the store cannot use either the slot or the donor.
    pub fn yield_transfer_turn(&self, namespace: IggyNamespace) {
        self.queue_for_slot(false);
        if let Some(slots) = &self.transfer_slots
            && let Some(waiter) = self.transfer_waiters.borrow().get(&namespace)
            && let Some(node) = waiter.donor
            && let Some(source) = self.transfer_sources.borrow_mut().get_mut(&Some(node))
            && source.queued
        {
            slots.donor_waiters(node).set_waiting(self.shard_id, false);
            source.queued = false;
        }
    }

    fn queue_for_slot(&self, ready: bool) {
        if let Some(slots) = &self.transfer_slots
            && self.queued_for_slot.replace(ready) != ready
        {
            slots.receivers.set_waiting(self.shard_id, ready);
        }
    }

    /// Wake the head of each idle source and give the oldest one the first
    /// chance at a shared receive slot, regardless of namespace order.
    pub fn wake_transfer_waiters(&self, cap: usize) -> Option<IggyNamespace> {
        let full = self.transfer_slots_full(cap);
        let now = self.tick_clock.now();
        let mut oldest = None;
        let mut ready = false;
        for (&node, source) in self.transfer_sources.borrow_mut().iter_mut() {
            let Some(key @ (retry_at, namespace)) = source.next(now) else {
                continue;
            };
            if source.active.strong_count() != 0 || retry_at > now {
                continue;
            }
            // A shard may always see the last slot taken. Join the donor's
            // queue before checking capacity so the holder cannot cut in.
            if let Some(node) = node
                && source.exclusive.is_none()
                && let Some(slots) = &self.transfer_slots
            {
                source.queue_if_ready(slots, node, self.shard_id, now);
                if slots.donor_busy(node, self.shard_id) {
                    continue;
                }
            }
            ready = true;
            if full {
                continue;
            }
            self.wake_namespace(namespace);
            if oldest.is_none_or(|first| key < first) {
                oldest = Some(key);
            }
        }
        self.queue_for_slot(ready);
        oldest.map(|(_, namespace)| namespace)
    }

    /// Register a repeated refusal before the next sweep. Alternating groups
    /// during backoff can keep each other's donor reservations alive forever.
    pub fn reserve_recovery_retry(
        &self,
        partition: &IggyPartition<B, SB>,
        previous: &TransferSlot,
        reservation_window: u32,
    ) {
        if let Some(turn) = &previous.donor
            && turn.retries.get() < reservation_window
            && let Some(waiter) = self.transfer_waiter(partition)
            && waiter.donor == Some(turn.node)
        {
            turn.retries.set(turn.retries.get() + 1);
            self.update_transfer_waiter(partition.namespace(), Some(waiter), Some(Rc::clone(turn)));
        }
    }

    fn update_transfer_waiter(
        &self,
        namespace: IggyNamespace,
        next: Option<TransferWaiter>,
        exclusive: Option<Rc<DonorTurn>>,
    ) {
        let mut waiters = self.transfer_waiters.borrow_mut();
        if waiters.get(&namespace) == next.as_ref() && exclusive.is_none() {
            return;
        }
        let previous = match next {
            Some(waiter) => waiters.insert(namespace, waiter),
            None => waiters.remove(&namespace),
        };
        if waiters.is_empty() {
            self.queue_for_slot(false);
        }
        let mut sources = self.transfer_sources.borrow_mut();
        if let Some(old) = previous {
            let source = sources.entry(old.donor).or_default();
            let key = (old.retry_at, namespace);
            let _: bool = source.waiting.remove(&key);
            if source.reserved == Some(key) {
                source.reserved = None;
                source.exclusive = None;
            }
            if let Some(node) = old.donor
                && next.is_none_or(|waiter| waiter.donor != old.donor)
                && let Some(slots) = &self.transfer_slots
            {
                source.queue_if_ready(slots, node, self.shard_id, self.tick_clock.now());
            }
        }
        if let Some(waiter) = next {
            let source = sources.entry(waiter.donor).or_default();
            let key = (waiter.retry_at, namespace);
            let _: bool = source.waiting.insert(key);
            let Some(node) = waiter.donor else {
                return;
            };
            // The first refusal still lets others use the source during backoff.
            if exclusive.is_some() || (waiter.priority && source.reserved.is_none()) {
                source.reserved = Some(key);
                source.exclusive = exclusive;
            }
            if let Some(slots) = &self.transfer_slots {
                source.queue_if_ready(slots, node, self.shard_id, self.tick_clock.now());
            }
        }
    }

    /// Charges the repair ring of every partition inserted from now on to
    /// `budget`, which this shard owns. [`Self::shed_repair_rings`] enforces
    /// it.
    #[must_use]
    pub fn with_repair_rings(mut self, budget: Rc<crate::RepairRingBudget>) -> Self {
        self.repair_rings = Some(budget);
        self
    }

    /// Turns on the checkpoint rule with `delays` for the partitions of this
    /// shard.
    #[must_use]
    pub const fn with_checkpoint_delays(mut self, delays: crate::CheckpointDelays) -> Self {
        self.checkpoint_delays = Some(delays);
        self
    }

    /// The delays of the checkpoint rule. `None` leaves the rule off.
    #[must_use]
    pub const fn checkpoint_delays(&self) -> Option<crate::CheckpointDelays> {
        self.checkpoint_delays
    }

    /// Turns on the reload budget with `bytes_max`, this shard's share of the
    /// WAL bytes above the checkpoints.
    #[must_use]
    pub const fn with_wal_reload_budget(mut self, bytes_max: u64) -> Self {
        self.wal_reload_bytes_max = Some(bytes_max);
        self
    }

    /// This shard's share of the WAL bytes above the checkpoints. `None`
    /// leaves the reload budget off.
    #[must_use]
    pub const fn wal_reload_bytes_max(&self) -> Option<u64> {
        self.wal_reload_bytes_max
    }

    /// Receiving-side transfer sessions alive on this shard. A partition
    /// removed or tombstoned during its transfer counts until it drops.
    #[must_use]
    pub fn transfers_inflight(&self) -> usize {
        self.transfers_inflight.get()
    }

    /// Publish this shard's share once per persistence pass. Transfers give
    /// up their slots between retries even when the backlog is large.
    pub fn set_recovering_partitions(&self, count: usize) {
        let previous = self.recovering_partitions.replace(count);
        if previous != count
            && let Some(node) = &self.transfer_space
        {
            node.update_recovering(previous, count);
        }
    }

    /// A snapshot for placement only. Recovery must still be able to take slots.
    #[must_use]
    pub fn recovery_at_capacity(&self, cap: usize) -> bool {
        let capacity = self
            .transfer_slots
            .as_ref()
            .map_or(cap, |slots| cap.min(slots.capacity));
        self.transfer_slots_full(cap)
            || self.transfer_space.as_ref().map_or_else(
                || self.recovering_partitions.get(),
                |node| node.recovering_partitions(),
            ) >= capacity
    }

    /// Only `try_transfer_slot` reserves capacity.
    #[must_use]
    pub fn transfer_slots_full(&self, cap: usize) -> bool {
        self.free_transfer_slots(cap) == 0
    }

    fn free_transfer_slots(&self, cap: usize) -> usize {
        let mut free = cap.saturating_sub(self.transfers_inflight());
        if let Some(node) = &self.transfer_space {
            free = free.min(cap.saturating_sub(node.transfers_inflight()));
        }
        if let Some(slots) = &self.transfer_slots {
            free = free.min(slots.available.load(Ordering::Relaxed));
        }
        free
    }

    /// A transfer slot on this shard's count, with no limit and no node
    /// slot. Only tests in other crates call it.
    #[must_use]
    pub fn transfer_slot(&self) -> TransferSlot {
        TransferSlot::new(&self.transfers_inflight)
    }

    /// The clock of the partition timers on this shard. The shard tick
    /// advances it once per tick, and the shard reads its tick count from it.
    #[must_use]
    pub const fn tick_clock(&self) -> &TickClock {
        &self.tick_clock
    }

    /// Record the answer of the backup `partition` of `namespace` to the
    /// checkpoint probe of the primary of its view: the held prefix, or
    /// `None` when it answered that it cannot take prepares.
    pub fn note_primary_probe_answer(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        held_op: Option<u64>,
    ) {
        self.primary_flows.note_answer(
            namespace,
            partition.consensus().view(),
            held_op,
            self.tick_clock.now(),
        );
    }

    /// Drop the probe answers of backups that no primary probed for
    /// [`crate::PRIMARY_FLOW_STALL_TICKS`].
    pub fn expire_primary_flows(&self) {
        self.primary_flows.expire(self.tick_clock.now());
    }

    /// Whether a repair request of the backup `partition` of `namespace` now
    /// would fetch ops that the replication flow of its primary still
    /// brings: the primary probed it lately, and the backup may leave them to
    /// the flow ([`IggyPartition::may_leave_repair_to_primary`]).
    #[must_use]
    pub fn primary_replays_missing_ops(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) -> bool {
        // `may_leave_repair_to_primary` can walk the journal, so it runs last.
        self.primary_flows.replays_missing_ops(
            namespace,
            partition.consensus().view(),
            self.tick_clock.now(),
        ) && partition.may_leave_repair_to_primary()
    }

    /// Puts a partition that came due at the back of the checkpoint queue.
    /// [`IggyPartition::take_due_checkpoint`] returns the trigger only for a
    /// partition outside the queue.
    pub fn enqueue_checkpoint(&self, namespace: IggyNamespace, trigger: crate::CheckpointTrigger) {
        self.checkpoint_queue
            .borrow_mut()
            .push_back((namespace, trigger));
    }

    /// Requests checkpoints for the partitions at the front of the queue:
    /// at most `starts_max`, and only while fewer than
    /// `QUEUED_CHECKPOINTS_IN_FLIGHT_MAX` are in flight. Returns how many it
    /// requested. A request that waits for its start can come due again, and
    /// then takes no second slot.
    ///
    /// Runs before the tick takes its namespaces. A requested partition is
    /// woken, so the same tick can start its checkpoint.
    pub fn request_queued_checkpoints(&self, starts_max: usize) -> usize {
        let mut in_flight = self.checkpoints_in_flight.borrow_mut();
        in_flight.retain(|namespace| {
            self.find(*namespace)
                .is_some_and(IggyPartition::queued_checkpoint_in_flight)
        });
        let mut queue = self.checkpoint_queue.borrow_mut();
        let mut requested = 0;
        let mut pops = 0;
        while requested < starts_max
            && in_flight.len() < QUEUED_CHECKPOINTS_IN_FLIGHT_MAX
            && pops < CHECKPOINT_QUEUE_POPS_PER_TICK_MAX
            && let Some((namespace, trigger)) = queue.pop_front()
        {
            pops += 1;
            if self
                .find(namespace)
                .is_some_and(|partition| partition.request_queued_checkpoint(trigger))
            {
                self.wake_namespace(namespace);
                if !in_flight.contains(&namespace) {
                    in_flight.push(namespace);
                    requested += 1;
                }
            }
        }
        requested
    }

    /// Partitions that wait in the checkpoint queue.
    #[must_use]
    pub fn checkpoint_queue_len(&self) -> usize {
        self.checkpoint_queue.borrow().len()
    }

    /// Partitions whose checkpoint the queue requested and that has not
    /// ended yet, as the last [`Self::request_queued_checkpoints`] counted.
    #[must_use]
    pub fn queued_checkpoints_in_flight(&self) -> usize {
        self.checkpoints_in_flight.borrow().len()
    }

    /// Queues checkpoints while the WAL bytes above the checkpoints of this
    /// shard pass its reload budget: for the partitions whose first op since
    /// their checkpoint is oldest, until the bytes of the queued partitions
    /// cover the excess. Returns how many it queued, 0 without a budget.
    ///
    /// Runs after the settle pass of a tick, so the sums and the shares it
    /// reads agree. A partition that waits in the queue already counts. One
    /// with a running checkpoint or with only uncommitted ops is armed again,
    /// as at its deadline. At most `RELOAD_CHECKPOINTS_QUEUED_MAX` queued
    /// partitions count.
    pub fn queue_reload_checkpoints(&self) -> usize {
        let Some(bytes_max) = self.wal_reload_bytes_max else {
            return 0;
        };
        let mut counted = self.reload_queued.borrow_mut();
        counted.retain(|namespace| self.reload_checkpoint_pending(*namespace));
        let mut covered: u64 = counted
            .iter()
            .filter_map(|namespace| self.slot(*namespace))
            .map(|slot| slot.gauge_share.get().wal_reload_bytes)
            .sum();
        let excess = self
            .gauge_sums
            .get()
            .wal_reload_bytes
            .saturating_sub(bytes_max);
        let now = self.tick_clock.now();
        let mut queued = 0;
        for _ in 0..RELOAD_ORDER_POPS_PER_TICK_MAX {
            let Some((namespace, tick)) = self.reload_order.borrow().front().copied() else {
                break;
            };
            // An entry of this tick waits for the next one, so a partition
            // armed again here is not taken twice in one pass.
            if tick >= now {
                break;
            }
            let holder = self
                .slot(namespace)
                .filter(|slot| slot.partition().checkpoint_first_op_tick() == Some(tick))
                .filter(|_| !self.is_tombstoned(&namespace));
            if holder.is_some()
                && (covered >= excess || counted.len() >= RELOAD_CHECKPOINTS_QUEUED_MAX)
            {
                break;
            }
            let _: Option<(IggyNamespace, u64)> = self.reload_order.borrow_mut().pop_front();
            let Some(slot) = holder else {
                continue;
            };
            let partition = slot.partition();
            if let Some(trigger) =
                partition.queue_stamped_checkpoint(now, crate::CheckpointTrigger::Reload)
            {
                self.enqueue_checkpoint(namespace, trigger);
                queued += 1;
            }
            if partition.in_checkpoint_queue() && !counted.contains(&namespace) {
                counted.push(namespace);
                covered += slot.gauge_share.get().wal_reload_bytes;
            }
            self.track_reload_stamp(slot);
        }
        queued
    }

    /// Whether a partition that the reload budget counts still frees its
    /// bytes, or its share in the sums is not yet the level it has now. A
    /// checkpoint that ended leaves the count in the tick that its share
    /// leaves the sums.
    fn reload_checkpoint_pending(&self, namespace: IggyNamespace) -> bool {
        self.find(namespace).is_some_and(|partition| {
            partition.in_checkpoint_queue() || partition.queued_checkpoint_in_flight()
        }) || self
            .slot(namespace)
            .is_some_and(|slot| slot.gauge_share.get() != slot.partition().gauge_share())
    }

    /// Puts a new first-op stamp of the partition in `slot` at the back of
    /// the reload order. Settles run in slot order, so the order can be one
    /// tick out of stamp order, and only an equal tick names the same stamp.
    fn track_reload_stamp(&self, slot: &Slot<B, SB>) {
        if self.wal_reload_bytes_max.is_none() {
            return;
        }
        let stamp = slot.partition().checkpoint_first_op_tick();
        let held = stamp.map(|tick| NonZeroU64::MIN.saturating_add(tick));
        if slot.reload_stamp.replace(held) == held {
            return;
        }
        let Some(first_op_tick) = stamp else {
            return;
        };
        let mut order = self.reload_order.borrow_mut();
        order.push_back((slot.namespace, first_op_tick));
        let partitions = self.namespace_to_local.borrow().len();
        if order.len() > RELOAD_ORDER_ENTRIES_PER_PARTITION_MAX * partitions {
            order.retain(|(namespace, tick)| {
                self.find(*namespace)
                    .is_some_and(|partition| partition.checkpoint_first_op_tick() == Some(*tick))
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn reload_order_len(&self) -> usize {
        self.reload_order.borrow().len()
    }

    /// The slot of `namespace`, tombstoned or not.
    fn slot(&self, namespace: IggyNamespace) -> Option<&Slot<B, SB>> {
        self.slots().get(*self.local_idx(&namespace)?)?.as_ref()
    }

    /// Keeps the partitions that a graceful stop can still checkpoint, at
    /// most `reach`, and holds the stop of each one until its checkpoint
    /// starts. The requests that wait for their start come first, then the
    /// oldest queue entries. If the queue is shorter, the partitions with a
    /// committed op above their checkpoint follow, the oldest first op first.
    /// Returns how many partitions need a checkpoint that the stop cannot
    /// serve.
    ///
    /// Every other partition passes the hold at once, so it does not wait
    /// for a start that cannot come.
    pub fn plan_stop_checkpoints(&self, reach: usize) -> usize {
        let waiting: Vec<IggyNamespace> = self
            .checkpoints_in_flight
            .borrow()
            .iter()
            .copied()
            .filter(|namespace| {
                self.find(*namespace)
                    .is_some_and(IggyPartition::needs_stop_checkpoint)
            })
            .collect();
        let reach = reach.saturating_sub(waiting.len());
        let mut queue = self.checkpoint_queue.borrow_mut();
        // No partition enters the queue again in the stop, so the queue flags
        // of the dropped entries can stay set.
        queue.retain(|(namespace, _)| {
            self.find(*namespace)
                .is_some_and(IggyPartition::needs_stop_checkpoint)
        });
        let dropped = queue.len().saturating_sub(reach);
        queue.truncate(reach);
        let mut extra: Vec<_> = self
            .slots()
            .iter()
            .flatten()
            .filter(|slot| {
                !self.is_tombstoned(&slot.namespace) && !waiting.contains(&slot.namespace)
            })
            .map(|slot| (slot.namespace, slot.partition()))
            .filter(|(_, partition)| {
                partition.needs_stop_checkpoint() && !partition.in_checkpoint_queue()
            })
            .map(|(namespace, partition)| {
                (
                    partition.checkpoint_first_op_tick().unwrap_or(u64::MAX),
                    namespace,
                )
            })
            .collect();
        extra.sort_unstable();
        let room = reach - queue.len();
        let unserved = dropped + extra.len().saturating_sub(room);
        extra.truncate(room);
        for (_, namespace) in extra {
            if let Some(partition) = self.find(namespace) {
                partition.join_checkpoint_queue();
            }
            queue.push_back((namespace, crate::CheckpointTrigger::Stop));
        }
        let served = waiting
            .iter()
            .chain(queue.iter().map(|(namespace, _)| namespace));
        for namespace in served {
            if let Some(partition) = self.find(*namespace) {
                partition.hold_shutdown_for_checkpoint();
            }
        }
        unserved
    }

    /// Ends the stop hold of every queued partition and empties the queue:
    /// no checkpoint starts for them in this stop. Returns how many still
    /// held, so their checkpoint did not start.
    pub fn release_stop_checkpoints(&self) -> usize {
        let queue = std::mem::take(&mut *self.checkpoint_queue.borrow_mut());
        let mut released = queue
            .iter()
            .filter(|(namespace, _)| {
                self.find(*namespace)
                    .is_some_and(IggyPartition::release_checkpoint_hold)
            })
            .count();
        for namespace in self.checkpoints_in_flight.borrow().iter() {
            released += usize::from(
                self.find(*namespace)
                    .is_some_and(IggyPartition::release_checkpoint_hold),
            );
        }
        released
    }

    /// Sheds journal memory once the shard is past its budget, and reports
    /// what it took. `None` without a budget.
    ///
    /// 1. The rings that grew earliest release their oldest bodies to
    ///    segments, down to the low watermark of the budget. Repair still
    ///    serves a released entry, from disk.
    /// 2. While the asked flushes bring less than the excess, the journals
    ///    whose committed messages waited longest get a flush through their
    ///    commit point. It moves those messages to the ring, where step 1
    ///    releases their bodies.
    /// 3. For the excess that no counted relief covers, the rings with no
    ///    body left to release drop their oldest entries, and then the
    ///    journals whose commands grew earliest release checkpointed
    ///    commands. Either sends a lagging replica to state transfer. Every
    ///    ring keeps its newest entry, and every journal the command at its
    ///    commit point.
    pub fn shed_repair_rings(&self) -> Option<RepairRingShed> {
        let budget = self.repair_rings.as_deref()?;
        budget.retain_live(|ticket| self.ring_charge_of(ticket).map(|charge| charge.relief()));
        let mut bodies_released = 0;
        let mut entries_dropped = 0;
        if budget.excess().is_some() {
            // A visit that keeps its ticket took the bytes it was asked for,
            // so every pass takes a ticket out of its queue or is the last.
            while let Some(excess) = budget.excess_over_low_watermark()
                && let Some(ticket) = budget.oldest_grown()
            {
                let visit = self.shed_ring_owner(ticket).map(|partition| {
                    partition
                        .log
                        .journal()
                        .inner
                        .release_ring_bodies(excess, partition.pinned_transfer_tail())
                });
                bodies_released += visit.map_or(0, |visit| visit.released);
                entries_dropped += visit.map_or(0, |visit| visit.dropped);
                if visit.is_some_and(|visit| visit.left) {
                    break;
                }
                budget.pop_grown();
            }
        }
        self.expire_relief(budget);
        let flushes_asked = self.ask_relief_flushes(budget);
        while let Some(excess) = budget.costly_excess()
            && let Some(ticket) = budget.oldest_released()
        {
            let visit = self.shed_ring_owner(ticket).map(|partition| {
                partition
                    .log
                    .journal()
                    .inner
                    .drop_ring_entries(excess, partition.pinned_transfer_tail())
            });
            entries_dropped += visit.map_or(0, |visit| visit.dropped);
            if visit.is_some_and(|visit| visit.left) {
                break;
            }
            budget.pop_released();
        }
        let (commands_released, checkpoints_asked) = self.release_commands(budget);
        self.report_ring_floor(budget);
        Some(RepairRingShed {
            bodies_released,
            entries_dropped,
            flushes_asked,
            checkpoints_asked,
            commands_released,
            usage: budget.usage(),
        })
    }

    /// Stops counting the relief of the skips and asks that waited
    /// [`RELIEF_WAIT_TICKS`].
    fn expire_relief(&self, budget: &crate::RepairRingBudget) {
        let now = self.tick_clock.now();
        while let Some((ticket, stamp)) = budget.pop_expired_stamp(now, RELIEF_WAIT_TICKS) {
            if let Some(charge) = self.ring_charge_of(ticket) {
                charge.expire_relief(stamp);
            }
        }
    }

    /// Step 2 of [`Self::shed_repair_rings`]. Returns how many flushes it
    /// asked.
    fn ask_relief_flushes(&self, budget: &crate::RepairRingBudget) -> usize {
        let now = self.tick_clock.now();
        let mut asked = 0;
        let mut visits = budget.relief_waiting_len().min(SHED_VISITS_PER_TICK_MAX);
        while visits > 0
            && asked < RELIEF_FLUSHES_PER_TICK_MAX
            && budget.wants_flushes()
            && let Some(ticket) = budget.pop_relief_waiting()
        {
            visits -= 1;
            let Some(charge) = self.ring_charge_of(ticket) else {
                continue;
            };
            charge.relief_visited();
            if charge.relief_bytes() == 0 {
                continue;
            }
            let previous = charge.relief();
            // A partition fenced for delete takes no flush.
            let flush = self
                .get_mut_by_ns(&ticket.namespace)
                .map_or(ReliefFlush::Never, IggyPartition::ask_relief_flush);
            charge.set_relief(match flush {
                ReliefFlush::Asked => {
                    asked += 1;
                    self.wake_namespace(ticket.namespace);
                    Relief::Asked(now)
                }
                ReliefFlush::Pending => match previous {
                    Relief::Waiting | Relief::Skipped(_) => Relief::Asked(now),
                    Relief::Asked(_) | Relief::Excluded => previous,
                },
                ReliefFlush::Blocked => {
                    charge.queue_relief();
                    match previous {
                        Relief::Waiting | Relief::Asked(_) => Relief::Skipped(now),
                        Relief::Skipped(_) | Relief::Excluded => previous,
                    }
                }
                ReliefFlush::Never => Relief::Excluded,
            });
        }
        asked
    }

    /// Step 3 of [`Self::shed_repair_rings`] for held commands. Returns how
    /// many it released and how many checkpoints it asked, so that more can
    /// go.
    fn release_commands(&self, budget: &crate::RepairRingBudget) -> (usize, usize) {
        let mut released = 0;
        let mut checkpoints = 0;
        let mut visits = budget.commands_grown_len().min(SHED_VISITS_PER_TICK_MAX);
        while visits > 0
            && let Some(excess) = budget.costly_excess()
            && let Some(ticket) = budget.pop_commands_grown()
        {
            visits -= 1;
            let (Some(partition), Some(charge)) =
                (self.ring_owner(ticket), self.ring_charge_of(ticket))
            else {
                continue;
            };
            charge.commands_visited();
            let (count, wants_checkpoint) = partition.release_commands_for(excess);
            if count > 0 {
                released += count;
                self.wake_namespace(ticket.namespace);
            }
            if charge.command_bytes() > 0 {
                charge.queue_commands();
            }
            if wants_checkpoint
                && !partition.in_checkpoint_queue()
                && !partition.checkpoint_in_progress()
                && !partition.queued_checkpoint_in_flight()
            {
                partition.join_checkpoint_queue();
                self.enqueue_checkpoint(ticket.namespace, crate::CheckpointTrigger::Demand);
                checkpoints += 1;
            }
        }
        (released, checkpoints)
    }

    /// The charge that `ticket` names, while its partition holds it.
    fn ring_charge_of(&self, ticket: RingTicket) -> Option<Rc<RingCharge>> {
        self.ring_owner(ticket)?.log.journal().inner.ring_charge()
    }

    /// The partition whose ring `ticket` charges, fenced for delete or not:
    /// its ring holds memory until the partition leaves. `None` once the
    /// partition left the shard or took a new charge. Does not wake it: the
    /// shed asks for the owner of every ticket on every tick.
    fn ring_owner(&self, ticket: RingTicket) -> Option<&IggyPartition<B, SB>> {
        let local_idx = self.local_idx(&ticket.namespace)?;
        self.slots()
            .get(*local_idx)?
            .as_ref()
            .map(Slot::partition)
            .filter(|partition| partition.log.journal().inner.charged_by(ticket))
    }

    /// [`Self::ring_owner`] for a shed that takes memory from the ring, which
    /// changes the gauge share of the partition.
    fn shed_ring_owner(&self, ticket: RingTicket) -> Option<&IggyPartition<B, SB>> {
        let owner = self.ring_owner(ticket)?;
        self.wake_namespace(ticket.namespace);
        Some(owner)
    }

    fn report_ring_floor(&self, budget: &crate::RepairRingBudget) {
        let Some(over) = budget.floor_crossed() else {
            return;
        };
        let usage = budget.usage();
        if over {
            warn!(
                shard = self.shard_id.id(),
                floor_bytes = usage.floor_bytes,
                budget_bytes = usage.budget_bytes,
                "the newest entry of every repair ring takes more than the repair ring budget of the shard: \
                 the rings hold that entry only, and a lagging replica catches up by state transfer. \
                 Raise partition.journal_memory_node_bytes_max"
            );
        } else {
            info!(
                shard = self.shard_id.id(),
                floor_bytes = usage.floor_bytes,
                budget_bytes = usage.budget_bytes,
                "the newest entries of the repair rings fit the repair ring budget of the shard again"
            );
        }
    }

    /// This node's key-encryption keys, for wrapping new stream keys.
    #[must_use]
    pub fn key_context(&self) -> Arc<ServerKeyContext> {
        Arc::clone(&self.config.key_context)
    }

    /// The encryptor of one stream incarnation, `None` only for a plaintext
    /// stream.
    ///
    /// # Errors
    ///
    /// See [`StreamKeyring::resolve`]: the stream is unavailable on this node.
    pub fn resolve_stream_encryptor(
        &self,
        identity: StreamKeyIdentity,
        encryption: &StreamEncryption,
    ) -> Result<Option<Arc<EncryptorKind>>, IggyError> {
        self.keyring.borrow_mut().resolve(identity, encryption)
    }

    /// Whether this shard holds the key of any stream incarnation.
    #[must_use]
    pub fn has_stream_keys(&self) -> bool {
        !self.keyring.borrow().is_empty()
    }

    /// Drop the encryptors of the stream incarnations `is_live` rejects, among
    /// the streams with an id in `streams`.
    pub fn retain_stream_keys(
        &self,
        streams: RangeInclusive<usize>,
        is_live: impl FnMut(StreamKeyIdentity) -> bool,
    ) {
        self.keyring.borrow_mut().retain(streams, is_live);
    }

    /// Gives `notifier` to every partition here and to every one inserted
    /// later. Their WAL writers call it after they publish progress, and
    /// after a failure fences the WAL.
    pub fn set_persistence_notifier(&self, notifier: crate::PersistenceNotifier) {
        for namespace in self.namespaces() {
            if let Some(partition) = self.get_by_ns(namespace) {
                partition.set_persistence_notifier(Rc::clone(&notifier));
            }
        }
        *self.persistence_notifier.borrow_mut() = Some(notifier);
    }

    /// Gives `notifier` to every partition here and to every one inserted
    /// later, with `bytes_max`, the largest allocation charge that one of
    /// their I/O jobs may take. A partition calls the notifier to wake the
    /// shard's dispatch of its I/O.
    pub fn set_io_notifier(&self, notifier: crate::PartitionIoNotifier, bytes_max: usize) {
        for partition in self.partitions() {
            partition.set_io_notifier(Rc::clone(&notifier), bytes_max);
        }
        *self.io_notifier.borrow_mut() = Some((notifier, bytes_max));
    }

    /// Give every partition here, and every one inserted later, the store
    /// its remote segments are read from.
    ///
    /// A partition that is here already takes it the next time the pump
    /// reaches for it through [`Self::get_mut_with_remote`]: the pump can
    /// hold a partition across a suspension, so no other task writes to one.
    pub fn set_remote_segments(&self, remote: Rc<crate::RemoteSegments>) {
        *self.remote_segments.borrow_mut() = Some(remote);
    }

    /// Give the shard the cache that its reads of object stores share.
    pub fn set_read_cache(&self, cache: Rc<crate::ReadCache>) {
        *self.read_cache.borrow_mut() = Some(cache);
    }

    /// Run detached disk poll retries on the shard's virtual clock.
    #[cfg(feature = "simulator")]
    pub fn set_read_runtime(&self, runtime: Rc<dyn crate::ReadRuntime>) {
        *self.read_runtime.borrow_mut() = Some(runtime);
    }

    /// The cache that the shard's reads of object stores share, `None` on a
    /// shard that was given none.
    #[must_use]
    pub fn read_cache(&self) -> Option<Rc<crate::ReadCache>> {
        self.read_cache.borrow().clone()
    }

    /// Give the partitions here that follow another cluster's log the store
    /// of their peer, by origin name, in place of the stores they had. A
    /// partition here already takes its peer's store the next time the pump
    /// reaches for it, as [`Self::set_remote_segments`] says.
    pub fn set_peer_remote_segments(&self, peers: Vec<(String, Rc<crate::RemoteSegments>)>) {
        *self.peer_remote_segments.borrow_mut() = peers;
    }

    /// Give the partitions here that follow another cluster's log the reads
    /// of the copy that this cluster keeps of it, by the peer's origin name,
    /// in place of the reads they had. A partition takes them at its next
    /// [`Self::set_peer_copy`].
    pub fn set_peer_copy_remote_segments(&self, peers: Vec<(String, Rc<crate::RemoteSegments>)>) {
        *self.peer_copy_remote_segments.borrow_mut() = peers;
    }

    /// Hand the polls of the partition `namespace` of the incarnation
    /// `created_revision` the segments that `copied`, the manifest of the
    /// copy that this cluster keeps of its peer's log, lists, and the
    /// `exposed` segments from the peer's store. `None`, a partition that
    /// follows no peer, and a peer without copy reads take the copy away.
    /// Returns whether the partition reads a copy now.
    ///
    /// Pump only, as [`Self::get_mut_by_ns`].
    pub fn set_peer_copy(
        &self,
        namespace: &IggyNamespace,
        created_revision: u64,
        copied: Option<&PartitionManifest>,
        exposed: &[(u64, u64)],
    ) -> bool {
        let Some(partition) = self
            .get_mut_by_ns(namespace)
            .filter(|partition| partition.created_revision() == created_revision)
        else {
            return false;
        };
        let reads = copied.zip(partition.peer_log()).and_then(|(copied, peer)| {
            self.peer_copy_remote_segments
                .borrow()
                .iter()
                .find(|(origin, _)| origin == peer.origin())
                .map(|(_, remote)| {
                    crate::PeerCopyReads::new(Rc::clone(remote), copied, exposed.iter().copied())
                })
        });
        let reads_copy = reads.is_some();
        partition.set_peer_copy(reads);
        reads_copy
    }

    /// [`Self::get_mut_by_ns`] for work that reads the partition's remote
    /// data: a poll, or the rewrite of its placed batches. A partition that
    /// was here before the shard got its store takes the store now.
    ///
    /// Pump only, as [`Self::get_mut_by_ns`].
    pub fn get_mut_with_remote(
        &self,
        namespace: &IggyNamespace,
    ) -> Option<&mut IggyPartition<B, SB>> {
        let partition = self.get_mut_by_ns(namespace)?;
        if !partition.has_remote_segments()
            && let Some(remote) = self.remote_segments_for(partition)
        {
            partition.set_remote_segments(remote);
        }
        Some(partition)
    }

    /// The store `partition` reads its remote segments from: its peer's, for
    /// a partition that follows another cluster's log, and the node's own for
    /// any other. A peer's partition never gets the node's own store, whose
    /// root holds other objects under the same prefix.
    fn remote_segments_for(
        &self,
        partition: &IggyPartition<B, SB>,
    ) -> Option<Rc<crate::RemoteSegments>> {
        partition.peer_log().map_or_else(
            || self.remote_segments.borrow().clone(),
            |peer| {
                self.peer_remote_segments
                    .borrow()
                    .iter()
                    .find(|(origin, _)| origin == peer.origin())
                    .map(|(_, remote)| Rc::clone(remote))
            },
        )
    }

    /// The store the partitions here read their remote data from, `None` on
    /// a shard that was given none.
    #[must_use]
    pub fn remote_segments(&self) -> Option<Rc<crate::RemoteSegments>> {
        self.remote_segments.borrow().clone()
    }

    /// Access the physical owner through the tombstone gate for I/O settlement,
    /// shutdown, fault scans, and ticks. Admission must use the live lookup.
    pub fn get_io_owner(&self, namespace: &IggyNamespace) -> Option<&mut IggyPartition<B, SB>> {
        self.get_mut(self.local_idx(namespace)?)
    }

    /// Capture writer ownership even when a previous teardown already tombstoned it.
    pub fn capture_teardown(&self, namespace: &IggyNamespace) -> Option<crate::PartitionTeardown> {
        let teardown = self.teardown.borrow().get(namespace)?.clone();
        teardown.delete();
        self.wake_namespace(*namespace);
        Some(teardown)
    }

    /// Takes the partitions whose loopback queue of self-addressed messages
    /// became non-empty since the last call, each with its incarnation. A
    /// tombstoned or removed partition leaves the set.
    #[must_use]
    pub fn take_ready_loopbacks(&self) -> BTreeMap<IggyNamespace, crate::PartitionIncarnation> {
        std::mem::take(&mut *self.loopback_ready.partitions.borrow_mut())
    }

    /// Whether [`Self::take_ready_loopbacks`] would return a partition.
    #[must_use]
    pub fn has_ready_loopbacks(&self) -> bool {
        !self.loopback_ready.partitions.borrow().is_empty()
    }

    /// Sets the waker that a queued loopback message wakes, unless the one
    /// set already wakes the same task.
    pub fn register_loopback_waker(&self, waker: &Waker) {
        let mut registered = self.loopback_ready.waker.borrow_mut();
        if registered
            .as_ref()
            .is_none_or(|previous| !previous.will_wake(waker))
        {
            *registered = Some(waker.clone());
        }
    }

    /// Metadata shares the pump wake without entering partition readiness.
    pub fn loopback_wake_notifier(&self) -> consensus::LoopbackNotifier {
        let ready = Rc::clone(&self.loopback_ready);
        consensus::LoopbackNotifier::new(move || ready.wake())
    }

    fn install_loopback_notifier(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) {
        let ready = Rc::clone(&self.loopback_ready);
        let incarnation = partition.incarnation();
        let io = partition.teardown_handle().io;
        partition
            .consensus()
            .set_loopback_notifier(Some(consensus::LoopbackNotifier::new(move || {
                if io.is_retiring() {
                    return;
                }
                let _: Option<crate::PartitionIncarnation> =
                    ready.partitions.borrow_mut().insert(namespace, incarnation);
                ready.wake();
            })));
    }

    /// The settings that every partition on this shard shares.
    pub const fn config(&self) -> &PartitionsConfig {
        &self.config
    }

    #[expect(
        unsafe_code,
        reason = "the slot array stays read-only for the duration of a lookup or walk, \
                  as required by the `slots` invariant"
    )]
    fn slots(&self) -> &Vec<Option<Slot<B, SB>>> {
        // SAFETY: the `slots` invariant excludes mutation during a read.
        // A suspension can let reconciliation run even on a single thread.
        unsafe { &*self.slots.get() }
    }

    /// Every partition on this shard, in slot order, tombstoned ones too.
    /// Does not wake them.
    fn partitions(&self) -> impl Iterator<Item = &IggyPartition<B, SB>> {
        self.slots().iter().flatten().map(Slot::partition)
    }

    /// Every partition on this shard with its namespace, in slot order,
    /// tombstoned ones too. Does not wake them.
    pub(crate) fn stored(&self) -> impl Iterator<Item = (&IggyNamespace, &IggyPartition<B, SB>)> {
        self.slots()
            .iter()
            .flatten()
            .map(|slot| (&slot.namespace, slot.partition()))
    }

    /// Live partitions, not slots.
    pub fn len(&self) -> usize {
        self.namespace_to_local.borrow().len()
    }

    /// Whether no partition is live here, slots aside.
    pub fn is_empty(&self) -> bool {
        self.namespace_to_local.borrow().is_empty()
    }

    /// Get partition by local index. Wakes it: the caller can change it
    /// through its cells.
    pub fn get(&self, local_idx: LocalIdx) -> Option<&IggyPartition<B, SB>> {
        let partition = self
            .slots()
            .get(*local_idx)?
            .as_ref()
            .map(Slot::partition)?;
        self.wake(local_idx);
        Some(partition)
    }

    /// Get mutable partition by local index. Wakes it.
    #[expect(
        unsafe_code,
        reason = "a `&mut` to one boxed partition through its own `UnsafeCell`: no other \
                  reference to that partition may be live while it is; the `slots` field doc and \
                  the docs of the `&mut` accessors `get_mut_by_ns`, `get_io_owner` and \
                  `get_mut_with_remote` leave that to the callers on the pump task"
    )]
    #[expect(
        clippy::mut_from_ref,
        reason = "each partition sits in its own `UnsafeCell`, so `get_mut_by_ns`, \
                  `get_io_owner` and `get_mut_with_remote` give out this `&mut` from `&self`: no \
                  other reference to that partition may be live while it is, and the `slots` \
                  field doc and the docs of those accessors leave that to the callers on the \
                  pump task"
    )]
    fn get_mut(&self, local_idx: LocalIdx) -> Option<&mut IggyPartition<B, SB>> {
        let slot = self.slots().get(*local_idx)?.as_ref()?;
        self.wake(local_idx);
        // SAFETY: the slot array is only read, so a walk over it stays valid.
        // The `&mut` covers this one partition, through its own `UnsafeCell`,
        // and is sound on the pump task only (the sole mutator).
        // Single-threadedness alone is not enough.
        Some(unsafe { &mut *slot.partition.get() })
    }

    /// Lookup local index by namespace.
    pub fn local_idx(&self, namespace: &IggyNamespace) -> Option<LocalIdx> {
        self.namespace_to_local.borrow().get(namespace).copied()
    }

    /// Reserve the recovered floor before the reconciler stages a mount.
    /// A refused build must release the totals it added during recovery.
    ///
    /// # Errors
    /// Returns backpressure if the recovered history exceeds the shard budget.
    pub fn reserve_mount(
        &self,
        namespace: IggyNamespace,
        partition: &mut IggyPartition<B, SB>,
    ) -> Result<(), IggyError> {
        partition.set_disk_io(self.config.disk_io);
        if let Some(budget) = &self.repair_rings
            && let Err(error) = partition
                .log
                .journal()
                .inner
                .attach_ring_budget(Rc::clone(budget), namespace)
        {
            if !self.contains(&namespace) {
                partition.stats.zero_out_all();
            }
            return Err(error);
        }
        Ok(())
    }

    /// Infallible mount for the simulator and fixtures, which start without
    /// a recovered direct-mode floor. Server mounts use [`Self::try_insert`].
    #[cfg(any(test, feature = "simulator"))]
    #[doc(hidden)]
    #[expect(
        clippy::expect_used,
        reason = "only fixtures and the simulator use this entry point"
    )]
    pub fn insert(&self, namespace: IggyNamespace, partition: IggyPartition<B, SB>) -> LocalIdx {
        self.try_insert(namespace, partition)
            .expect("a simulated partition has no direct repair floor")
    }

    /// Insert a new partition and return its slot: the last vacant slot
    /// freed, otherwise a new one at the end. A namespace that is already
    /// here leaves first, through [`Self::remove`].
    ///
    /// Insertion is the moment a build becomes the addressable incarnation,
    /// so this is also where its offset counter is published into the shared
    /// `PartitionStats` ([`IggyPartition::publish_current_offset`]). No
    /// earlier point is safe: a build that is never adopted must leave the
    /// live incarnation's counters alone.
    /// Configure persistence before insertion; teardown retains the mounted writer.
    ///
    /// # Safety discipline (compiler cannot enforce)
    ///
    /// Finish all slot walks before insertion. After boot, the server routes
    /// insertions through `ReconcileOp::InsertOwned` on the shard's pump.
    /// The simulator calls `IggyShard::publish_partition` synchronously after
    /// the executor stalls and before it polls the pumps again.
    /// Growth moves only the `Box` pointers. A reference to a different
    /// partition survives growth, but replacement requires [`Self::remove`]'s
    /// exclusive access to the old partition.
    #[doc(hidden)]
    #[expect(
        unsafe_code,
        reason = "boot, pump reconciliation and simulator publication each have exclusive \
                  access to the slot array under the `slots` invariant"
    )]
    pub fn try_insert(
        &self,
        namespace: IggyNamespace,
        mut partition: IggyPartition<B, SB>,
    ) -> Result<LocalIdx, IggyError> {
        self.reserve_mount(namespace, &mut partition)?;
        if partition.disk_io() == DiskIo::Direct
            && let Some(cache) = self.read_cache()
        {
            partition.log.set_read_cache(cache);
        }
        if self.contains(&namespace) {
            drop(self.remove(&namespace));
        }
        if let Some(notifier) = self.persistence_notifier.borrow().as_ref() {
            partition.set_persistence_notifier(Rc::clone(notifier));
        }
        if let Some((notifier, bytes_max)) = self.io_notifier.borrow().as_ref() {
            partition.set_io_notifier(Rc::clone(notifier), *bytes_max);
        }
        partition
            .consensus()
            .install_tick_clock(self.tick_clock.clone());
        partition.reset_checkpoint_stamps();
        if let Some(budget) = &self.repair_memory {
            partition.proof_walk_memory = Some(budget.reservation());
        }
        if let Some(remote) = self.remote_segments_for(&partition) {
            partition.set_remote_segments(remote);
        }
        self.stop_awaiting_load(&namespace);
        self.install_loopback_notifier(namespace, &partition);
        partition.publish_current_offset();
        partition.set_consumer_group_offsets_dirty(Rc::clone(&self.consumer_group_offsets_dirty));
        partition.set_commit_signals(Rc::clone(&self.commit_signals));
        if partition.requires_state_transfer() || !partition.consensus().holds_history_record() {
            let _: bool = self.unsettled_history.borrow_mut().insert(namespace);
        }
        let _: Option<crate::PartitionTeardown> = self
            .teardown
            .borrow_mut()
            .insert(namespace, partition.teardown_handle());
        let slot = Some(Slot {
            namespace,
            partition: Box::new(UnsafeCell::new(partition)),
            sent_report: Cell::default(),
            gauge_share: Cell::default(),
            reload_stamp: Cell::default(),
        });
        // SAFETY: the `slots` invariant excludes other array borrows during insertion.
        let slots = unsafe { &mut *self.slots.get() };
        let local_idx = if let Some(local_idx) = self.free_slots.borrow_mut().pop() {
            slots[*local_idx] = slot;
            self.wake(local_idx);
            local_idx
        } else {
            slots.push(slot);
            self.wake_at.borrow_mut().push(Cell::new(WAKE_NOW));
            LocalIdx::new(slots.len() - 1)
        };
        let _: Option<LocalIdx> = self
            .namespace_to_local
            .borrow_mut()
            .insert(namespace, local_idx);
        Ok(local_idx)
    }

    /// Counts `namespace` as a partition that this shard waits to load,
    /// unless it is here already or tombstoned. [`Self::try_insert`],
    /// [`Self::tombstone`] and [`Self::fence`] end the wait.
    pub fn await_load(&self, namespace: IggyNamespace) {
        if !self.contains(&namespace) && !self.is_tombstoned(&namespace) {
            let _: bool = self.awaiting_load.borrow_mut().insert(namespace);
        }
    }

    /// Ends the wait for `namespace` that [`Self::await_load`] started.
    pub fn stop_awaiting_load(&self, namespace: &IggyNamespace) {
        let _: bool = self.awaiting_load.borrow_mut().remove(namespace);
    }

    /// Partitions that this shard waits to load, see [`Self::await_load`].
    #[must_use]
    pub fn awaiting_load_count(&self) -> usize {
        self.awaiting_load.borrow().len()
    }

    /// The namespaces whose copy was inserted without a settled history, see
    /// the `unsettled_history` field.
    #[must_use]
    pub fn unsettled_history(&self) -> Vec<IggyNamespace> {
        self.unsettled_history.borrow().iter().copied().collect()
    }

    /// Stop watching `namespace`: its copy settled its history or is gone.
    pub fn settle_history(&self, namespace: &IggyNamespace) {
        let _: bool = self.unsettled_history.borrow_mut().remove(namespace);
    }

    /// Takes the namespaces whose consumer group offsets need a sweep. A
    /// partition records itself when it is inserted, installs a group owner,
    /// creates or deletes a group-keyed offset, and at the first operation
    /// that sees a new view.
    #[must_use]
    pub fn take_consumer_group_offsets_dirty(&self) -> BTreeSet<IggyNamespace> {
        self.consumer_group_offsets_dirty.take()
    }

    /// Records `namespace` for the next sweep of consumer group offsets, see
    /// [`Self::take_consumer_group_offsets_dirty`].
    pub fn mark_consumer_group_offsets_dirty(&self, namespace: IggyNamespace) {
        let _: bool = self
            .consumer_group_offsets_dirty
            .borrow_mut()
            .insert(namespace);
    }

    /// Whether a partition here published a fence since the last call.
    pub fn take_fence_published(&self) -> bool {
        self.commit_signals.fence_published.replace(false)
    }

    /// How many session retirement debts the partitions here paid as
    /// primaries since the last call.
    pub fn take_retirement_debts_paid(&self) -> u64 {
        self.commit_signals.retirement_debts_paid.take()
    }

    /// Check if a namespace exists.
    pub fn contains(&self, namespace: &IggyNamespace) -> bool {
        self.namespace_to_local.borrow().contains_key(namespace)
    }

    /// Get partition by namespace directly.
    ///
    /// Returns `None` for tombstoned namespaces so callers outside
    /// [`Plane`] (view-change handlers, loopback drain, `tick_partitions`)
    /// can't drive journal writes against a partition the reconciler has
    /// already fenced for delete.
    ///
    /// A pump-task caller MAY hold the returned reference across an `.await`:
    /// the slab mutators (`apply_reconcile_ops`) run on the same task and so
    /// cannot remove the partition while the pump is suspended.
    /// `tick_partitions` is such a caller (it holds the partition across the
    /// VSR action dispatch await) and still relies on the tombstone gate above.
    /// A non-pump caller must instead use [`Self::with_partition`], which scopes
    /// the borrow to a synchronous closure, and must never hold the reference
    /// across an `.await` (a sibling task's reconcile could remove the
    /// partition mid-await).
    pub fn get_by_ns(&self, namespace: &IggyNamespace) -> Option<&IggyPartition<B, SB>> {
        if self.is_tombstoned(namespace) {
            return None;
        }
        self.get(self.local_idx(namespace)?)
    }

    /// Run `f` against the partition for `namespace`, returning its result.
    ///
    /// Sanctioned non-pump read path: unlike [`Self::get_by_ns`], the borrow
    /// cannot escape `f`, so it cannot be held across an `.await` while the
    /// pump task removes the partition. Returns `None` for a missing or
    /// tombstoned namespace.
    pub fn with_partition<R>(
        &self,
        namespace: &IggyNamespace,
        f: impl FnOnce(&IggyPartition<B, SB>) -> R,
    ) -> Option<R> {
        let partition = self.get_by_ns(namespace)?;
        #[cfg(debug_assertions)]
        let _guard = BorrowGuard::new(&self.borrow_active);
        Some(f(partition))
    }

    /// TEST / SIMULATOR ONLY, DELIBERATELY UNSOUND. Acquire a
    /// [`Self::with_partition`]-style borrow and hold it across `suspend.await`
    /// -- the exact borrow-across-`.await` anti-pattern PR #3557 closed and
    /// which `with_partition`'s `FnOnce` bound structurally forbids.
    ///
    /// Exists only so the simulator's deterministic dispatch shell can prove
    /// its detector for that async-concurrency class: parked here (borrow
    /// live), a concurrent [`Self::remove`] on a sibling task trips the debug
    /// borrow tripwire, exactly as a real reconcile dropping the partition
    /// under a stale read would. The `simulator` feature / `cfg(test)` gate
    /// excludes it from every production build.
    #[cfg(any(test, feature = "simulator"))]
    pub async fn hold_borrow_across_await(&self, suspend: impl std::future::Future<Output = ()>) {
        // The guard IS the borrow the tripwire counts; holding it across the
        // await models a partition reference outliving a suspension point.
        #[cfg(debug_assertions)]
        let _guard = BorrowGuard::new(&self.borrow_active);
        suspend.await;
    }

    /// Get mutable partition by namespace directly. Tombstone-gated like
    /// [`Self::get_by_ns`].
    pub fn get_mut_by_ns(&self, namespace: &IggyNamespace) -> Option<&mut IggyPartition<B, SB>> {
        if self.is_tombstoned(namespace) {
            return None;
        }
        self.get_mut(self.local_idx(namespace)?)
    }

    /// Remove a partition by namespace. Its slot turns vacant for a later
    /// [`Self::try_insert`], and every other partition keeps its slot.
    ///
    /// # Safety discipline (compiler cannot enforce)
    ///
    /// Remove only outside slot walks, on the pump, during boot or between
    /// simulator pump turns. Removing a partition while any reference to
    /// it is live is UB, for example a `&mut` from [`Self::get_mut_by_ns`]
    /// that a sibling task holds across an `.await`. Other partitions do not
    /// move. New external call sites MUST route through
    /// `ReconcileOp::ConfirmRemove` instead.
    ///
    /// # Panics
    ///
    /// Panics if the namespace maps to a missing or vacant slot, an invariant
    /// violation. Going on would put that slot on the free list twice and hand
    /// it to two partitions.
    ///
    /// The debug check tracks [`Self::with_partition`] borrows only. The caller
    /// must also rule out any outstanding mutable reference to this partition.
    #[doc(hidden)]
    #[expect(
        unsafe_code,
        reason = "the `slots` invariant excludes other array borrows during removal, and the \
                  caller must also exclude references to the partition being removed"
    )]
    #[expect(
        clippy::expect_used,
        reason = "`namespace_to_local` maps a namespace only to the slot that `insert` filled for \
                  it, and only `remove` empties a slot, after it took the mapping out; a broken \
                  map must stop the replica before a slot goes on the free list twice"
    )]
    pub fn remove(&self, namespace: &IggyNamespace) -> Option<IggyPartition<B, SB>> {
        #[cfg(debug_assertions)]
        debug_assert_eq!(
            self.borrow_active.get(),
            0,
            "IggyPartitions::remove while a with_partition borrow is live"
        );
        let local_idx = self.namespace_to_local.borrow_mut().remove(namespace)?;
        // SAFETY: the `slots` invariant excludes other array borrows during removal.
        let slots = unsafe { &mut *self.slots.get() };
        let slot = slots
            .get_mut(*local_idx)
            .and_then(Option::take)
            .expect("IggyPartitions invariant: a namespace maps to no live slot");
        self.wake_at.borrow()[*local_idx].set(WAKE_NEVER);
        self.update_transfer_waiter(*namespace, None, None);
        self.gauge_sums.set(
            self.gauge_sums
                .get()
                .replaced(slot.gauge_share.get(), GaugeShare::default()),
        );
        self.free_slots.borrow_mut().push(local_idx);
        let partition = UnsafeCell::into_inner(*slot.partition);
        let _: Option<crate::PartitionTeardown> = self.teardown.borrow_mut().remove(namespace);
        self.primary_flows.forget(*namespace);
        partition.invalidate_workerless_offset_files();
        partition.consensus().set_loopback_notifier(None);
        let _: Option<crate::PartitionIncarnation> = self
            .loopback_ready
            .partitions
            .borrow_mut()
            .remove(namespace);
        if let Some(remote) = self.remote_segments.borrow().as_deref() {
            remote.forget_partition(*namespace);
        }
        partition.forget_reads();
        Some(partition)
    }

    /// Iterate over all namespaces owned by this shard, in slot order. That
    /// order follows the inserts and removes, so it is deterministic, but a
    /// reused slot puts a namespace out of numeric order.
    pub fn namespaces(&self) -> impl Iterator<Item = &IggyNamespace> {
        self.slots().iter().flatten().map(|slot| &slot.namespace)
    }

    /// One item per slot for up to `limit` slots from `first_slot` on, in
    /// slot order: the namespace of the partition there, `None` for a vacant
    /// slot. A walk in parts goes on at the slot after the last one it read.
    /// Returns copies, so no borrow of the slots outlives the call and an
    /// insert between two parts cannot invalidate one.
    pub fn slot_namespaces(&self, first_slot: usize, limit: usize) -> Vec<Option<IggyNamespace>> {
        self.slots()
            .iter()
            .skip(first_slot)
            .take(limit)
            .map(|slot| slot.as_ref().map(|slot| slot.namespace))
            .collect()
    }

    /// The partition of `namespace`, tombstoned or not, with what its shard
    /// last reported of it. Wakes it.
    pub fn sent_report(
        &self,
        namespace: &IggyNamespace,
    ) -> Option<(&IggyPartition<B, SB>, &Cell<SentReport>)> {
        let local_idx = self.local_idx(namespace)?;
        let slot = self.slots().get(*local_idx)?.as_ref()?;
        self.wake(local_idx);
        Some((slot.partition(), &slot.sent_report))
    }

    /// The commit fault of the first fenced partition in slot order,
    /// tombstoned ones too. Wakes none: it reads the fault and hands out no
    /// partition.
    pub fn first_commit_fault(&self) -> Option<crate::types::FatalCommit> {
        self.partitions()
            .find_map(|partition| partition.fatal().cloned())
    }

    /// Makes the next shard tick visit the partition in `local_idx`.
    fn wake(&self, local_idx: LocalIdx) {
        self.wake_at.borrow()[*local_idx].set(WAKE_NOW);
    }

    fn wake_namespace(&self, namespace: IggyNamespace) {
        if let Some(local_idx) = self.local_idx(&namespace) {
            self.wake(local_idx);
        }
    }

    /// Appends awake and due slots in slot order, tombstoned ones too.
    pub fn due_namespaces(&self, tick: u64, micros: u64, due: &mut Vec<IggyNamespace>) {
        let wake_ticks = self.wake_at.borrow();
        let slots = self.slots();
        for (index, wake_at) in wake_ticks.iter().enumerate() {
            let deadline = wake_at.get();
            if (deadline.tick <= tick || deadline.micros <= micros)
                && let Some(slot) = &slots[index]
            {
                due.push(slot.namespace);
            }
        }
    }

    /// The last step of a shard tick for a partition that the tick visited.
    /// A quiet partition sleeps until either deadline or an accessor wakes it.
    /// Any other partition stays awake.
    ///
    /// The gauge share is read here, in the step that decides the sleep, so
    /// a sleeping partition always holds its current share.
    pub fn settle(&self, namespace: &IggyNamespace, quiet_until: Option<WakeAt>) {
        let Some(local_idx) = self.local_idx(namespace) else {
            return;
        };
        let Some(slot) = self.slots().get(*local_idx).and_then(Option::as_ref) else {
            return;
        };
        let partition = slot.partition();
        self.update_transfer_waiter(*namespace, self.transfer_waiter(partition), None);
        let share = partition.gauge_share();
        let old = slot.gauge_share.replace(share);
        self.gauge_sums
            .set(self.gauge_sums.get().replaced(old, share));
        self.track_reload_stamp(slot);
        self.wake_at.borrow()[*local_idx].set(quiet_until.unwrap_or(WAKE_NOW));
    }

    fn transfer_waiter(&self, partition: &IggyPartition<B, SB>) -> Option<TransferWaiter> {
        partition
            .transfer_rearm
            .filter(|_| {
                (partition.requires_state_transfer() || self.transfer_slots.is_some())
                    && partition.fatal().is_none()
                    && !self.is_tombstoned(&partition.namespace())
                    && partition.transfer().is_none()
                    // A re-arm that its vote parks, or that waits for the view
                    // its replica was elected in to start or fail, takes no
                    // slot meanwhile. Queued, it would hold the head of the
                    // queue for its donor, and keep other shards from a free
                    // receive slot, until it fires.
                    && !partition.offer_predates_acked_view(partition.consensus().view())
                    && (partition.requires_state_transfer()
                        || !partition.consensus().is_primary_elect())
            })
            .and_then(|pending| {
                let donor = if partition.requires_state_transfer() {
                    Some(partition.consensus().members().node(pending.peer)?)
                } else {
                    None
                };
                Some(TransferWaiter {
                    donor,
                    priority: pending.priority,
                    retry_at: pending.retry_at,
                })
            })
    }

    /// Slots so far, vacant ones too.
    pub fn slot_count(&self) -> usize {
        self.slots().len()
    }

    /// The partition in slot `index`, when it sleeps past `now`. Does NOT
    /// wake it: this is the read of the check that a sleeping partition has
    /// no work.
    pub fn sleeper(&self, index: usize, now: u64) -> Option<Sleeper<'_, B, SB>> {
        let wake_at = self.wake_at.borrow().get(index)?.get();
        let slot = self.slots().get(index)?.as_ref()?;
        (wake_at.tick > now
            && wake_at.micros
                > slot
                    .partition()
                    .consensus()
                    .message_bus()
                    .monotonic_micros())
        .then(|| Sleeper {
            namespace: slot.namespace,
            partition: slot.partition(),
            sent_report: slot.sent_report.get(),
            wake_at,
            gauge_share_current: slot.gauge_share.get() == slot.partition().gauge_share(),
        })
    }

    /// The partition of `namespace` for a read that changes nothing, such as a
    /// scan of the whole shard or the oracle of a simulation. Unlike
    /// [`Self::get_by_ns`] it does NOT wake the partition, so a scan leaves
    /// quiet partitions asleep and an observer cannot hide a missed wake-up.
    pub fn peek_by_ns(&self, namespace: &IggyNamespace) -> Option<&IggyPartition<B, SB>> {
        self.find(*namespace)
    }

    /// Handoff admission counts both deferred transfers and elections. Neither
    /// can sleep, so the count can skip the cold partition objects.
    #[must_use]
    pub fn primary_changes_in_flight(&self) -> usize {
        let slots = self.slots();
        self.wake_at
            .borrow()
            .iter()
            .enumerate()
            .filter(|(_, deadline)| deadline.get() == WAKE_NOW)
            .filter_map(|(index, _)| slots[index].as_ref())
            .filter(|slot| {
                let partition = slot.partition();
                (partition.primary_transfer_pending()
                    || partition.consensus().view_change_in_flight())
                    && !self.is_tombstoned(&slot.namespace)
            })
            .count()
    }

    /// A live partition, without a wake. Only for a read, or for a change
    /// that wakes the partition itself when it gives the partition work.
    fn find(&self, namespace: IggyNamespace) -> Option<&IggyPartition<B, SB>> {
        if self.is_tombstoned(&namespace) {
            return None;
        }
        self.slots()
            .get(*self.local_idx(&namespace)?)?
            .as_ref()
            .map(Slot::partition)
    }

    /// Every partition here, tombstoned ones too, for a read that changes
    /// nothing. Like [`Self::peek_by_ns`] it does NOT wake them.
    #[cfg(any(test, feature = "simulator"))]
    pub fn peek_all(&self) -> impl Iterator<Item = &IggyPartition<B, SB>> {
        self.partitions()
    }

    /// Makes the next shard tick visit every partition, as a tick did before
    /// partitions slept. A run that calls it before each tick must behave as
    /// a run that never does.
    #[cfg(any(test, feature = "simulator"))]
    pub fn wake_all(&self) {
        for (wake_at, slot) in self.wake_at.borrow().iter().zip(self.slots()) {
            if slot.is_some() {
                wake_at.set(WAKE_NOW);
            }
        }
    }

    /// The gauge levels of every partition here, sleeping ones too.
    pub const fn gauge_sums(&self) -> GaugeShare {
        self.gauge_sums.get()
    }

    /// Whether `namespace` carries a tombstone: a teardown from
    /// [`Self::tombstone`] or a fence from [`Self::fence`]. The live lookups
    /// return `None` for it.
    pub fn is_tombstoned(&self, namespace: &IggyNamespace) -> bool {
        self.tombstoned.borrow().contains_key(namespace)
    }

    /// Namespaces whose local fence or teardown state changed since the previous reconciliation.
    #[must_use]
    pub fn take_changed_tombstones(&self) -> BTreeSet<IggyNamespace> {
        self.changed_tombstones.take()
    }

    /// Snapshot every tombstoned namespace, including ones never
    /// materialised: a boot-time damage verdict fences a namespace before
    /// any partition exists, so it appears in no other view of this map.
    pub fn tombstoned_namespaces(&self) -> Vec<IggyNamespace> {
        self.tombstoned.borrow().keys().copied().collect()
    }

    fn retire_io(&self, namespace: IggyNamespace) {
        let _: bool = self.changed_tombstones.borrow_mut().insert(namespace);
        self.stop_awaiting_load(&namespace);
        if let Some(teardown) = self.teardown.borrow().get(&namespace) {
            teardown.retire();
        }
    }

    /// Mark a namespace as tombstoned. Callable from any task on the
    /// shard's runtime (reconciler sets the fence synchronously before
    /// awaiting disk delete).
    pub fn tombstone(&self, namespace: IggyNamespace) {
        self.retire_io(namespace);
        let _: Option<crate::PartitionIncarnation> = self
            .loopback_ready
            .partitions
            .borrow_mut()
            .remove(&namespace);
        let _: &mut Option<PartitionFence> = self
            .tombstoned
            .borrow_mut()
            .entry(namespace)
            .or_insert(None);
        if let Some(remote) = self.remote_segments.borrow().as_deref() {
            remote.forget_partition(namespace);
        }
        // The blocks its reads keep go at its removal, which follows the
        // fence: this can run off the pump, which may hold the partition.
        self.wake_namespace(namespace);
    }

    /// Keep this incarnation of the partition offline for good, unlike a
    /// temporary teardown tombstone. Retirement must persist this
    /// incarnation's fence before reporting success.
    ///
    /// A partition that recovery could not read goes through
    /// [`Self::refuse`], which also says so in the log.
    pub fn fence(&self, namespace: IggyNamespace, created_revision: u64) {
        self.retire_io(namespace);
        let mut tombstones = self.tombstoned.borrow_mut();
        let fence = tombstones.entry(namespace).or_default();
        if fence.is_none_or(|fence| fence.revision != created_revision) {
            *fence = Some(PartitionFence {
                revision: created_revision,
                recovery_view: None,
            });
        }
        drop(tombstones);
        self.wake_namespace(namespace);
    }

    /// Fence a partition that recovery refused to serve: its durable state
    /// is unreadable, untrusted or lost. The caller logs the reason. This
    /// adds the one line that is the same for every reason.
    pub fn refuse(&self, namespace: IggyNamespace, created_revision: u64) {
        error!(
            namespace_raw = namespace.inner(),
            stream_id = namespace.stream_id(),
            topic_id = namespace.topic_id(),
            partition_id = namespace.partition_id(),
            created_revision,
            "{PARTITION_REFUSED_MARKER}: recovery refused this partition, so this node does \
             not serve it"
        );
        self.fence(namespace, created_revision);
    }

    /// The created revision of the fence on `namespace`, `None` for a
    /// namespace without a tombstone or with a temporary one.
    #[must_use]
    pub fn failed_revision(&self, namespace: &IggyNamespace) -> Option<u64> {
        self.tombstoned
            .borrow()
            .get(namespace)
            .copied()
            .flatten()
            .map(|fence| fence.revision)
    }

    /// Raises the view recorded on the fence of incarnation `revision` of
    /// `namespace` to `view`, and keeps the highest view recorded. Does
    /// nothing unless the namespace holds a fence of that revision.
    pub fn set_refused_view(&self, namespace: IggyNamespace, revision: u64, view: u32) {
        if let Some(Some(fence)) = self.tombstoned.borrow_mut().get_mut(&namespace)
            && fence.revision == revision
        {
            fence.recovery_view = Some(fence.recovery_view.map_or(view, |known| known.max(view)));
        }
    }

    /// The highest view that [`Self::set_refused_view`] recorded on the
    /// fence of incarnation `revision` of `namespace`, `None` without such a
    /// fence or view.
    #[must_use]
    pub fn refused_view(&self, namespace: &IggyNamespace, revision: u64) -> Option<u32> {
        let fence = (*self.tombstoned.borrow().get(namespace)?)?;
        (fence.revision == revision)
            .then_some(fence.recovery_view)
            .flatten()
    }

    /// Clear a namespace tombstone. Pump-side hook called from
    /// `ReconcileOp::ConfirmRemove` after the partition is dropped.
    pub fn untombstone(&self, namespace: &IggyNamespace) {
        let _: bool = self.changed_tombstones.borrow_mut().insert(*namespace);
        let _: Option<Option<PartitionFence>> = self.tombstoned.borrow_mut().remove(namespace);
        self.wake_namespace(*namespace);
    }

    /// Snapshot read resources under a synchronous borrow on the owning pump,
    /// for a partition whose topic sets nothing for its reads of the store.
    /// Returns `None` for a missing or tombstoned namespace. Execution carries
    /// no partition borrow; its result returns to [`Self::complete_poll`].
    pub fn build_poll_snapshot(
        &self,
        namespace: &IggyNamespace,
        consumer: PollingConsumer,
        args: &PollingArgs,
    ) -> Option<PollPlan> {
        self.build_poll_snapshot_within(namespace, consumer, args, usize::MAX)
    }

    /// [`Self::build_poll_snapshot`] for a poll whose reply holds at most
    /// `byte_budget` bytes of messages, so the snapshot stops at the segment
    /// that covers them instead of at the partition's tail. The caller hands
    /// the settings of its reads of the store to
    /// [`PollPlan::read_store_with`].
    pub fn build_poll_snapshot_within(
        &self,
        namespace: &IggyNamespace,
        consumer: PollingConsumer,
        args: &PollingArgs,
        byte_budget: usize,
    ) -> Option<PollPlan> {
        self.build_poll_snapshot_with_limits(namespace, consumer, args, byte_budget, byte_budget)
    }

    /// Deferred reads can visit more segment bytes than their reservation
    /// allows them to pin in the direct journal.
    pub fn build_poll_snapshot_with_limits(
        &self,
        namespace: &IggyNamespace,
        consumer: PollingConsumer,
        args: &PollingArgs,
        max_selected_bytes: usize,
        snapshot_bytes: usize,
    ) -> Option<PollPlan> {
        // `build_poll_plan` touches the partition's sealed-read-handle LRU, so it
        // needs `&mut`. Sound on the pump: it is fully synchronous (no `.await`
        // inside), so no sibling task can remove the partition under it.
        // Read the knob first: the `&mut` borrow below covers `self.config` too.
        let validate_checksum = self.config.validate_checksum;
        let partition = self.get_mut_with_remote(namespace)?;
        let plan = partition.build_poll_plan_with_limits(
            consumer,
            args,
            validate_checksum,
            max_selected_bytes,
            snapshot_bytes,
        );
        #[cfg(feature = "simulator")]
        let mut plan = plan;
        #[cfg(feature = "simulator")]
        match &mut plan.tier {
            crate::poll_plan::PollTier::Disk { disk, .. } => {
                disk.local.runtime.clone_from(&self.read_runtime.borrow());
            }
            crate::poll_plan::PollTier::Placed { placed, .. } => {
                placed.local.runtime.clone_from(&self.read_runtime.borrow());
            }
            crate::poll_plan::PollTier::Empty | crate::poll_plan::PollTier::Resident { .. } => {}
        }
        Some(plan)
    }

    /// Validate and accept a poll synchronously on the owning pump.
    /// Attempt the reply synchronously, then immediately await any returned
    /// continuation through [`Self::replicate_poll_completion`] on the same pump.
    /// Do not suspend between acceptance and that call or discard the continuation.
    /// Success does not acknowledge a durable offset commit.
    ///
    /// Acceptance is independent of reply delivery. A caller that stopped
    /// waiting does not cancel completion: an accepted read can still advance
    /// progress and admit an automatic commit even if its reply cannot be sent.
    /// A history rejection accepts no progress from this read, but cannot
    /// replace a response the transport already sent.
    ///
    /// # Errors
    /// Rejects stale history, unavailable partition or admission state, invalid
    /// consumer identifiers, and exhausted consumer, queue, or journal capacity.
    /// A read of the served history that failed for good, over damaged data or
    /// at the object store, is rejected with that failure. Rejection does not
    /// accept progress from this read.
    pub fn complete_poll(
        &self,
        namespace: &IggyNamespace,
        result: PollReadResult,
    ) -> Result<PollCompletion, IggyError> {
        let partition = self
            .get_mut_by_ns(namespace)
            .ok_or(IggyError::TransientNotAccepted)?;
        partition.complete_poll(result)
    }

    /// Drive an accepted poll's replication on the owning pump after its reply.
    /// Use the continuation returned by [`Self::complete_poll`] for this namespace.
    /// Begin this call immediately after the synchronous reply attempt, with no
    /// intervening suspension. Dropping the assigned prepare would leave an
    /// unjournaled operation in the pipeline and prevent later commits.
    /// This call may suspend with a partition borrow, so it must remain on the
    /// owning pump.
    ///
    /// # Panics
    /// Panics if the namespace is missing or tombstoned. Its availability cannot
    /// change between acceptance and this call in the same synchronous owner turn.
    #[expect(
        clippy::expect_used,
        reason = "the one caller outside tests, `accept_poll_result` in `shard`, calls this only \
                  after `complete_poll` found the namespace through `get_mut_by_ns`, with no \
                  `.await` in between, so no other task on the shard ran to remove or tombstone it"
    )]
    pub async fn replicate_poll_completion(
        &self,
        namespace: &IggyNamespace,
        replication: PollReplication,
    ) {
        let partition = self
            .get_mut_by_ns(namespace)
            .expect("IggyPartitions invariant: accepted poll namespace missing or tombstoned");
        partition.replicate_poll_completion(replication).await;
    }

    /// Read a consumer's stored offset + the partition commit offset. Fully
    /// synchronous (atomics + lock-free maps), so it runs under a single
    /// [`Self::with_partition`] borrow. `None` for a missing/tombstoned
    /// namespace.
    pub fn consumer_offset_read(
        &self,
        namespace: &IggyNamespace,
        consumer: PollingConsumer,
    ) -> Option<(Option<u64>, u64)> {
        self.with_partition(namespace, |partition| {
            (
                partition.get_consumer_offset(consumer),
                partition.offsets().commit_offset,
            )
        })
    }

    /// [`Self::consumer_offset_read`] for an external group, which is never polled.
    pub fn external_group_offset_read(
        &self,
        namespace: &IggyNamespace,
        group_id: u32,
    ) -> Option<(Option<u64>, u64)> {
        self.with_partition(namespace, |partition| {
            (
                partition.geo_external_group_offset(group_id),
                partition.offsets().commit_offset,
            )
        })
    }

    /// [`Self::external_group_offset_read`] for a group that this cluster
    /// does not have, by its name: the position that another datacenter
    /// published for its external offsets, if any.
    pub fn external_position_read(
        &self,
        namespace: &IggyNamespace,
        name: String,
    ) -> Option<(Option<u64>, u64)> {
        let holder = PositionHolder::ExternalGroup(name);
        self.with_partition(namespace, |partition| {
            (
                partition.geo_position_offset(&holder),
                partition.offsets().commit_offset,
            )
        })
    }

    /// Cooperative-rebalance: a group's `(last_polled, committed)` offsets on the
    /// partition for `namespace`. Synchronous (lock-free maps), under a single
    /// [`Self::with_partition`] borrow. `None` for a missing/tombstoned namespace.
    pub fn group_offset_state(
        &self,
        namespace: &IggyNamespace,
        group_id: u64,
    ) -> Option<(Option<u64>, Option<u64>)> {
        self.with_partition(namespace, |partition| {
            partition.group_offset_state(group_id)
        })
    }

    /// Resolve a `DeleteSegments` count to the `end_offset` of the `count`-th
    /// oldest sealed segment on the partition for `namespace`. The outer `None`
    /// is a missing/tombstoned namespace; the inner `None` is a partition with
    /// no deletable sealed segment.
    pub fn nth_oldest_sealed_end_offset(
        &self,
        namespace: &IggyNamespace,
        count: u32,
    ) -> Option<Option<u64>> {
        self.with_partition(namespace, |partition| {
            partition.nth_oldest_sealed_end_offset(count)
        })
    }

    /// Read `(end_offset, lagging, created_revision)` in one partition access.
    /// The caller compares this local history with committed metadata before
    /// submitting the resolved watermark.
    /// A replica that is not a normal primary that applied the view it
    /// started, or that installs a transfer, may miss whole sealed segments,
    /// so it lags for every answer. That primary's commits above `commit_min`
    /// only seal its active segment and append after it: they leave a sealed
    /// offset settled and make only a no-op lag. A `count` above the sealed
    /// segments resolves to the newest one even though those commits may seal
    /// another, so the delete can remove fewer segments than `count`. Lagging
    /// there would answer `TransientNotAccepted` for as long as disk-bound load
    /// keeps commits waiting. `None` means no local partition.
    pub fn segment_delete_resolution(
        &self,
        namespace: &IggyNamespace,
        count: u32,
    ) -> Option<(Option<u64>, bool, u64)> {
        self.with_partition(namespace, |partition| {
            let consensus = partition.consensus();
            let up_to_offset = partition.nth_oldest_sealed_end_offset(count);
            // A sealed source handed the partition to its target, and a copy
            // whose history this fence deleted no longer owns the incarnation
            // the delete names: each reports itself lagging, which refuses the
            // delete as transient for the client to retry, with no redirect to
            // another copy.
            let lagging = !consensus.applied_view_start()
                || consensus.is_follower()
                || !consensus.is_normal()
                || consensus.is_transferring()
                || partition.sealed_source()
                || partition.history_deleted()
                || (up_to_offset.is_none() && consensus.commit_min() < consensus.commit_max());
            (up_to_offset, lagging, partition.created_revision())
        })
    }
}

impl<B, SB> IggyPartitions<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// [`Plane::on_request`] carrying the in-process reply channel a
    /// `PartitionSubmit` arrived with; `None` keeps the bus-reply path.
    pub async fn on_request_with_reply(
        &self,
        request: <VsrConsensus<B> as Consensus>::Message<RoutedRequestHeader>,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        let namespace = IggyNamespace::from_raw(request.header().group);
        // Every exit below that drops the request answers its waiter first: a
        // submit's reply cannot be routed by `header.client` (the VSR id), so
        // an unanswered channel costs the client a full read-timeout for an
        // outcome that was decided here and now.
        let mut reply = reply;
        if self.is_tombstoned(&namespace) {
            warn!(
                target: "iggy.partitions.diag",
                namespace_raw = namespace.inner(),
                "dropping request: namespace tombstoned"
            );
            Self::answer_waiter(
                reply.take(),
                request.header(),
                IggyError::TransientNotAccepted.as_code(),
            );
            return;
        }
        let Some(partition) = self.get_mut_by_ns(&namespace) else {
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = namespace.inner(),
                operation = ?request.header().operation,
                "partition not initialized for namespace"
            );
            Self::answer_waiter(
                reply.take(),
                request.header(),
                IggyError::TransientNotAccepted.as_code(),
            );
            return;
        };
        // At-rest encryption happens HERE, once, before the op enters
        // consensus: canonicalize the wire form first so both the legacy and
        // v2 request encodings encrypt identically, then encrypt payload +
        // user headers per message. The ciphertext is what gets journaled,
        // replicated, checksummed, and persisted -- every replica stores
        // identical bytes -- and the poll reply is the single decrypt point.
        // The partition's own encryptor: each stream has its own key, pinned
        // to the partition when it was built.
        let message = if request.header().operation == Operation::SendMessages
            && let Some(encryptor) = partition.encryptor()
        {
            // Compute the batch checksum: this canonical output is validated by
            // `encrypt_batch_request`'s decode before re-encryption, and the
            // re-encrypted batch (checksum kept by `encrypt_batch_request`) then
            // re-enters `convert` as the canonical-vs-legacy discriminator.
            // The header outlives the message consumed by the conversion, so a
            // failure can still be answered with the frame's own identity.
            let header = *request.header();
            let canonical = convert_request_message(namespace, request, ChecksumMode::Compute)
                .and_then(|message| encrypt_batch_request(message, encryptor));
            match canonical {
                Ok(message) => message,
                Err(error) => {
                    warn!(
                        target: "iggy.partitions.diag",
                        namespace_raw = namespace.inner(),
                        %error,
                        "dropping send_messages: failed to encrypt batch at ingestion"
                    );
                    Self::answer_waiter(reply.take(), &header, error.as_code());
                    return;
                }
            }
        } else {
            request
        };
        partition.on_request(message, reply).await;
    }

    /// [`Self::on_request_with_reply`] for the request that commits where a
    /// client's batch sits in the object store, see
    /// [`IggyPartition::on_placed_request`]. Only the shard's own upload path
    /// calls it, once the object is stored.
    pub async fn on_placed_request_with_reply(
        &self,
        message: <VsrConsensus<B> as Consensus>::Message<RoutedRequestHeader>,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        let namespace = IggyNamespace::from_raw(message.header().group);
        // The partition takes its store before the batch commits, so the
        // commit can tell the shard's cache where the batch ends.
        let partition = (!self.is_tombstoned(&namespace))
            .then(|| self.get_mut_with_remote(&namespace))
            .flatten();
        let Some(partition) = partition else {
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = namespace.inner(),
                "dropping a placed request: its partition is gone"
            );
            Self::answer_waiter(
                reply,
                message.header(),
                IggyError::TransientNotAccepted.as_code(),
            );
            return;
        };
        partition.on_placed_request(message, reply).await;
    }

    /// [`Self::on_request_with_reply`] for a batch of another cluster, see
    /// [`IggyPartition::on_linked_request`]. Only the shard's own link calls
    /// it. A partition that is not here answers `reply` as not accepted.
    ///
    /// # Errors
    /// As [`IggyPartition::on_linked_request`].
    pub async fn on_linked_request_with_reply(
        &self,
        message: <VsrConsensus<B> as Consensus>::Message<RoutedRequestHeader>,
        gap: LinkedGap,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> Result<(), LinkedAppendError> {
        let namespace = IggyNamespace::from_raw(message.header().group);
        let partition = (!self.is_tombstoned(&namespace))
            .then(|| self.get_mut_with_remote(&namespace))
            .flatten();
        let Some(partition) = partition else {
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = namespace.inner(),
                "dropping a linked request: its partition is gone"
            );
            Self::answer_waiter(
                reply,
                message.header(),
                IggyError::TransientNotAccepted.as_code(),
            );
            return Ok(());
        };
        partition.on_linked_request(message, gap, reply).await
    }

    /// The offset the next linked batch of the partition of `namespace` must
    /// start at, see [`IggyPartition::linked_next_offset`]. `None` when the
    /// partition is not here or would not propose a linked batch now.
    #[must_use]
    pub fn linked_next_offset(&self, namespace: &IggyNamespace) -> Option<u64> {
        self.get_by_ns(namespace)
            .filter(|partition| partition.takes_linked_batches())
            .map(IggyPartition::linked_next_offset)
    }

    /// Whether the partition of `namespace` is here and places its batches,
    /// so a client's send goes to the object store before it is committed.
    #[must_use]
    pub fn places_batches(&self, namespace: &IggyNamespace) -> bool {
        self.get_by_ns(namespace)
            .is_some_and(IggyPartition::places_batches)
    }

    /// Whether the partition of `namespace` is here and keeps the long-term
    /// log, whatever shape its next send has.
    #[must_use]
    pub fn keeps_long_term_log(&self, namespace: &IggyNamespace) -> bool {
        self.get_by_ns(namespace)
            .is_some_and(IggyPartition::keeps_long_term_log)
    }

    /// Deny a request that never reached its partition on the submit channel
    /// it arrived with, if any. The bus path has no waiter to answer and keeps
    /// its drop-and-warn behaviour.
    fn answer_waiter(
        waiter: Option<consensus::Sender<Message<ReplyHeader>>>,
        header: &RoutedRequestHeader,
        status: u32,
    ) {
        if let Some(waiter) = waiter {
            // A waiter that stopped waiting has no use for the denial.
            let _: Option<()> = waiter
                .send(build_deny_reply_from_request_header(header, status))
                .ok();
        }
    }
}

impl<B, SB> Plane<VsrConsensus<B>> for IggyPartitions<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    async fn on_request(
        &self,
        message: <VsrConsensus<B> as Consensus>::Message<RoutedRequestHeader>,
    ) {
        self.on_request_with_reply(message, None).await;
    }

    async fn on_replicate(&self, message: <VsrConsensus<B> as Consensus>::Message<PrepareHeader>) {
        let group = IggyNamespace::from_raw(message.header().group);
        if self.is_tombstoned(&group) {
            warn!(
                target: "iggy.partitions.diag",
                namespace_raw = group.inner(),
                "dropping prepare: namespace tombstoned"
            );
            return;
        }
        let Some(partition) = self.get_mut_by_ns(&group) else {
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = group.inner(),
                op = message.header().op,
                operation = ?message.header().operation,
                "partition not initialized for namespace"
            );
            return;
        };
        partition.on_replicate(message).await;
    }

    async fn on_ack(&self, message: <VsrConsensus<B> as Consensus>::Message<PrepareOkHeader>) {
        let group = IggyNamespace::from_raw(message.header().group);
        if self.is_tombstoned(&group) {
            warn!(
                target: "iggy.partitions.diag",
                namespace_raw = group.inner(),
                "dropping prepare-ok: namespace tombstoned"
            );
            return;
        }
        let Some(partition) = self.get_mut_by_ns(&group) else {
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = group.inner(),
                op = message.header().op,
                "partition not initialized for namespace"
            );
            return;
        };
        partition.on_ack(message, &self.config).await;
    }
}

impl<B, SB> PlaneIdentity<VsrConsensus<B>> for IggyPartitions<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    fn is_applicable<H>(&self, message: &<VsrConsensus<B> as Consensus>::Message<H>) -> bool
    where
        H: ConsensusHeader,
    {
        assert!(matches!(
            message.header().command(),
            Command::Request | Command::Prepare | Command::PrepareOk
        ));
        message.header().operation().is_partition()
    }
}

#[cfg(test)]
mod tests;
