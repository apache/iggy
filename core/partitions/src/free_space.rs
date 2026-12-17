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

use server_common::DiskUsage;
use server_common::sharding::ShardId;
use std::cell::Cell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// What the last sample said: nothing yet, room, short, or a disk with no
/// size.
const NO_SAMPLE: u8 = 0;
const FITS: u8 = 1;
const SHORT: u8 = 2;
const SIZELESS: u8 = 3;

/// One measurement of the data disk, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSample {
    /// 0 on a disk that reports no size, as ramfs does.
    pub total: u64,
    /// What the server can still write, without the free blocks kept for
    /// root.
    pub free: u64,
}

/// The free space a node keeps on its data disk, shared by every partition of
/// the node and by the sampler that measures the disk.
///
/// Reclaim writes before it frees, and a node whose WAL write fails stops. So
/// a primary refuses new messages while the disk is short, and everything
/// that frees space keeps running.
///
/// A sample alone is a second old, and a burst can write through the reserve
/// in less. So the free space is the last sample minus the bytes that the
/// write sites charged and the sample does not hold.
///
/// A write is charged when it starts, and a partition accepts messages before
/// that. So the free space also leaves out the pending bytes: accepted, and
/// not written yet.
#[derive(Debug)]
pub struct FreeSpaceReserve {
    reserve_bytes: u64,
    usage: &'static DiskUsage,
    /// Free bytes plus settled bytes of the last sample, or `u64::MAX` before
    /// the first and while the disk reports no size. The charged bytes minus
    /// the settled ones are what the sample does not hold. One value, so a
    /// reader never pairs one sample with the settled bytes of another.
    sampled_baseline_bytes: AtomicU64,
    pending_bytes: AtomicU64,
    transfers: AtomicUsize,
    recovering_partitions: AtomicUsize,
    transfer_buffers: AtomicU64,
    /// Whether the last sample fit, was short or had no size, for the sampler
    /// to log a change once. Admission reads the estimate instead.
    sampled_state: AtomicU8,
    refused_requests: AtomicU64,
}

/// What a sample changed, for the sampler to log once per change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreeSpaceChange {
    /// The sample is on the same side of the reserve as the one before.
    Unchanged,
    /// The free bytes fell below the reserve.
    FellShort,
    /// The free bytes are back at or above the reserve.
    Recovered,
    /// The disk reports no size, so the reserve refuses nothing. The first
    /// sample of a disk that never had a size reports it too.
    NoSize,
    /// The disk reports a size after a sample without one, and it is above
    /// the reserve.
    HasSize,
}

impl FreeSpaceReserve {
    /// A reserve of 0 never refuses. `usage` is the estimate of the volume
    /// that the samples describe.
    #[must_use]
    pub const fn new(reserve_bytes: u64, usage: &'static DiskUsage) -> Self {
        Self {
            reserve_bytes,
            usage,
            sampled_baseline_bytes: AtomicU64::new(u64::MAX),
            pending_bytes: AtomicU64::new(0),
            transfers: AtomicUsize::new(0),
            recovering_partitions: AtomicUsize::new(0),
            transfer_buffers: AtomicU64::new(0),
            sampled_state: AtomicU8::new(NO_SAMPLE),
            refused_requests: AtomicU64::new(0),
        }
    }

    /// Records a sample of the data disk that [`DiskUsage::rebase`] of
    /// `usage` measured, with the settled bytes it returned: the charges whose
    /// bytes the sample holds.
    ///
    /// ramfs, and tmpfs mounted with size=0, report a size of 0 however much
    /// they hold. Such a sample counts as no sample, so the reserve refuses
    /// nothing until the disk reports a size again. A tmpfs with a size can
    /// lose it under a running server, by a remount with size=0.
    pub fn observe(&self, sample: DiskSample, settled_bytes: u64) -> FreeSpaceChange {
        // Release pairs with the acquire in `free_bytes`. `rebase` loaded the
        // settled bytes with acquire before, so a reader of this value sees at
        // least as many charged bytes.
        let state = if sample.total == 0 {
            self.sampled_baseline_bytes
                .store(u64::MAX, Ordering::Release);
            SIZELESS
        } else {
            // `u64::MAX` stays the mark of no sample.
            self.sampled_baseline_bytes.store(
                sample.free.saturating_add(settled_bytes).min(u64::MAX - 1),
                Ordering::Release,
            );
            if sample.free < self.reserve_bytes {
                SHORT
            } else {
                FITS
            }
        };
        match (self.sampled_state.swap(state, Ordering::Relaxed), state) {
            (previous, SIZELESS) if previous != SIZELESS => FreeSpaceChange::NoSize,
            (SIZELESS, FITS) => FreeSpaceChange::HasSize,
            (previous, SHORT) if previous != SHORT => FreeSpaceChange::FellShort,
            (SHORT, FITS) => FreeSpaceChange::Recovered,
            _ => FreeSpaceChange::Unchanged,
        }
    }

    /// Whether the estimated free space is below the reserve.
    #[must_use]
    pub fn is_short(&self) -> bool {
        self.free_bytes() < self.reserve_bytes
    }

    /// Admits `bytes` of new messages if the reserve still stands once they
    /// are written, and counts them as pending.
    ///
    /// The bytes are added before the check, so partitions on different
    /// shards cannot each see the same room and take it. The caller hands
    /// them back with [`Self::release_pending`] once its WAL counts them.
    #[must_use]
    pub fn admit(&self, bytes: u64) -> bool {
        self.add_pending(bytes);
        let admitted = !self.is_short();
        if !admitted {
            self.release_pending(bytes);
        }
        admitted
    }

    /// Counts a send that a primary refused for the reserve.
    pub fn count_refusal(&self) {
        let _: u64 = self.refused_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts bytes that are accepted and will be written to the data disk.
    pub fn add_pending(&self, bytes: u64) {
        let _: u64 = self.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Takes back what [`Self::add_pending`] or [`Self::admit`] counted, once
    /// the bytes are written, dropped or counted elsewhere.
    pub fn release_pending(&self, bytes: u64) {
        let _: u64 = self.pending_bytes.fetch_sub(bytes, Ordering::Relaxed);
    }

    #[must_use]
    pub(crate) fn pending_bytes(&self) -> u64 {
        self.pending_bytes.load(Ordering::Relaxed)
    }

    /// Free bytes the data disk keeps: a send that would leave less is refused.
    #[must_use]
    pub const fn reserve_bytes(&self) -> u64 {
        self.reserve_bytes
    }

    /// The last sample minus what was written since and what is pending, or
    /// `u64::MAX` before the first sample and while the disk reports no size.
    /// Space freed since the sample shows with the next one.
    #[must_use]
    pub fn free_bytes(&self) -> u64 {
        // Loaded before the charged bytes, so they are never below the settled
        // bytes of the sample, and the result never exceeds its free bytes.
        let sampled_baseline = self.sampled_baseline_bytes.load(Ordering::Acquire);
        if sampled_baseline == u64::MAX {
            return u64::MAX;
        }
        sampled_baseline
            .saturating_sub(self.usage.charged_bytes())
            .saturating_sub(self.pending_bytes())
    }

    /// Sends refused for the reserve, as [`Self::count_refusal`] counts them.
    #[must_use]
    pub fn refused_requests(&self) -> u64 {
        self.refused_requests.load(Ordering::Relaxed)
    }

    pub(crate) fn transfers_inflight(&self) -> usize {
        self.transfers.load(Ordering::Relaxed)
    }

    pub(crate) fn update_recovering(&self, previous: usize, current: usize) {
        if current > previous {
            let _: usize = self
                .recovering_partitions
                .fetch_add(current - previous, Ordering::Relaxed);
        } else if current < previous {
            let _: usize = self
                .recovering_partitions
                .fetch_sub(previous - current, Ordering::Relaxed);
        }
    }

    pub(crate) fn recovering_partitions(&self) -> usize {
        self.recovering_partitions.load(Ordering::Relaxed)
    }
}

/// Counts one live transfer session against the transfer caps of its shard
/// and its node, and holds the disk and buffer bytes reserved for it.
///
/// Every clone shares one lease, and the last one to drop gives back the
/// counts and the bytes. A staging writer holds the node-wide permit until
/// its write lands. The session or its queued install owns the slot, so every
/// path that drops them frees it, a partition dropped during its transfer
/// included.
#[derive(Clone, Debug)]
pub struct TransferSlot {
    pub(crate) lease: Rc<TransferLease>,
    pub(crate) node_permit: Option<Rc<NodeTransferSlot>>,
    pub(crate) donor: Option<Rc<DonorTurn>>,
}

/// The memory limit is fixed at boot. Placement needs it even when a
/// transfer has returned its permit between retries.
#[derive(Clone, Debug)]
pub struct TransferSlots {
    pub(crate) capacity: usize,
    pub(crate) available: Arc<AtomicUsize>,
    pub(crate) receivers: Arc<ShardQueue>,
    donors: Arc<[Donor; consensus::REPLICAS_MAX]>,
}

#[derive(Debug, Default)]
struct Donor {
    active: AtomicBool,
    waiting: ShardQueue,
}

#[derive(Debug, Default)]
pub struct ShardQueue(Mutex<VecDeque<ShardId>>);

impl ShardQueue {
    pub(crate) fn lock(&self) -> MutexGuard<'_, VecDeque<ShardId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set_waiting(&self, shard: ShardId, waiting: bool) {
        if waiting {
            self.lock().push_back(shard);
        } else {
            self.lock().retain(|&id| id != shard);
        }
    }
}

impl TransferSlots {
    /// Share the node's receive capacity across its partition shards.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            available: Arc::new(AtomicUsize::new(capacity)),
            receivers: Arc::default(),
            donors: Arc::new(std::array::from_fn(|_| Donor::default())),
        }
    }

    pub(crate) fn donor_busy(&self, node: u8, shard: ShardId) -> bool {
        let Some(donor) = self.donors.get(usize::from(node)) else {
            return true;
        };
        donor.active.load(Ordering::Relaxed)
            || donor
                .waiting
                .lock()
                .front()
                .is_some_and(|&next| next != shard)
    }

    pub(crate) fn donor_waiters(&self, node: u8) -> &ShardQueue {
        &self.donors[usize::from(node)].waiting
    }
}

/// One receiver at a time may renew a donor's reservation. The turn
/// survives backoff without holding receive memory or disk space.
#[derive(Debug)]
pub struct DonorTurn {
    donors: Option<Arc<[Donor; consensus::REPLICAS_MAX]>>,
    pub(crate) node: u8,
    pub(crate) extra_retries: u32,
    pub(crate) retries: Cell<u32>,
}

impl DonorTurn {
    pub(crate) fn acquire(
        slots: Option<&TransferSlots>,
        node: u8,
        shard: ShardId,
        extra_retries: u32,
    ) -> Option<Rc<Self>> {
        if let Some(slots) = slots {
            let donor = slots.donors.get(usize::from(node))?;
            let mut queue = donor.waiting.lock();
            if queue.front().is_some_and(|&next| next != shard)
                || donor.active.swap(true, Ordering::Relaxed)
            {
                return None;
            }
            let _: Option<ShardId> = queue.pop_front();
        }
        Some(Rc::new(Self {
            donors: slots.map(|slots| Arc::clone(&slots.donors)),
            node,
            extra_retries,
            retries: Cell::new(0),
        }))
    }

    pub(crate) fn another_shard_waits(&self) -> bool {
        self.donors
            .as_ref()
            .is_some_and(|donors| !donors[usize::from(self.node)].waiting.lock().is_empty())
    }
}

impl Drop for DonorTurn {
    fn drop(&mut self) {
        if let Some(donors) = &self.donors {
            donors[usize::from(self.node)]
                .active
                .store(false, Ordering::Relaxed);
        }
    }
}

#[derive(Debug)]
pub struct NodeTransferSlot(Arc<AtomicUsize>);

impl Drop for NodeTransferSlot {
    fn drop(&mut self) {
        let _: usize = self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
pub struct TransferLease {
    shard: Rc<Cell<usize>>,
    node: Option<Arc<FreeSpaceReserve>>,
    disk: Cell<u64>,
    buffers: Cell<u64>,
}

impl TransferSlot {
    /// Counts one more session in `shard`, without a node reserve or a
    /// node-wide permit. The last drop counts it out again.
    #[must_use]
    pub fn new(shard: &Rc<Cell<usize>>) -> Self {
        Self::acquired(shard, None, None)
    }

    pub(crate) fn try_acquire(
        shard: &Rc<Cell<usize>>,
        node: Option<&Arc<FreeSpaceReserve>>,
        available: Option<&Arc<AtomicUsize>>,
        cap: usize,
    ) -> Option<Self> {
        if shard.get() >= cap {
            return None;
        }
        let node_permit = if let Some(available) = available {
            let _: usize = available
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |free| {
                    free.checked_sub(1)
                })
                .ok()?;
            Some(Rc::new(NodeTransferSlot(Arc::clone(available))))
        } else {
            None
        };
        if let Some(node) = node {
            let _: usize = node
                .transfers
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |active| {
                    (active < cap).then(|| active + 1)
                })
                .ok()?;
        }
        Some(Self::acquired(shard, node.cloned(), node_permit))
    }

    fn acquired(
        shard: &Rc<Cell<usize>>,
        node: Option<Arc<FreeSpaceReserve>>,
        node_permit: Option<Rc<NodeTransferSlot>>,
    ) -> Self {
        shard.set(shard.get() + 1);
        Self {
            lease: Rc::new(TransferLease {
                shard: Rc::clone(shard),
                node,
                disk: Cell::new(0),
                buffers: Cell::new(0),
            }),
            node_permit,
            donor: None,
        }
    }

    /// Takes `bytes` that the session staged on disk out of the node's
    /// pending bytes, at most the disk bytes that the slot still holds.
    pub fn staged(&self, bytes: u64) {
        let remaining = self.lease.disk.get();
        let used = bytes.min(remaining);
        self.lease.disk.set(remaining - used);
        if let Some(node) = &self.lease.node {
            node.release_pending(used);
        }
    }

    /// Reserves `disk` pending bytes on the node, and `buffers` bytes of the
    /// node's transfer buffers up to `buffer_limit`, for the session. `false`
    /// when the node lacks either, or before the first sample of the disk.
    ///
    /// Always `true` without a node reserve. Once the slot holds reserved
    /// bytes, a later call reserves nothing and returns whether it asks for
    /// the same amounts.
    #[must_use]
    pub(crate) fn reserve(&self, disk: u64, buffers: u64, buffer_limit: u64) -> bool {
        let lease = &self.lease;
        let Some(node) = &lease.node else { return true };
        if lease.disk.get() != 0 || lease.buffers.get() != 0 {
            return lease.disk.get() == disk && lease.buffers.get() == buffers;
        }
        if node
            .transfer_buffers
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(buffers).filter(|sum| *sum <= buffer_limit)
            })
            .is_err()
        {
            return false;
        }
        let admitted = node
            .pending_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |pending| {
                // Loaded before the charged bytes, as in `free_bytes`.
                let sampled_baseline = node.sampled_baseline_bytes.load(Ordering::Acquire);
                if sampled_baseline == u64::MAX {
                    return None;
                }
                let available = sampled_baseline
                    .saturating_sub(node.usage.charged_bytes())
                    .saturating_sub(node.reserve_bytes);
                pending.checked_add(disk).filter(|sum| *sum <= available)
            })
            .is_ok();
        if admitted {
            lease.disk.set(disk);
            lease.buffers.set(buffers);
        } else {
            let _: u64 = node.transfer_buffers.fetch_sub(buffers, Ordering::Relaxed);
        }
        admitted
    }
}

impl Drop for TransferLease {
    fn drop(&mut self) {
        self.shard.set(self.shard.get() - 1);
        if let Some(node) = &self.node {
            node.release_pending(self.disk.get());
            let _: u64 = node
                .transfer_buffers
                .fetch_sub(self.buffers.get(), Ordering::Relaxed);
            let _: usize = node.transfers.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;
    use std::thread;

    const RESERVE: u64 = 1024;
    const USED: u64 = 1 << 30;
    /// Any size above 0: only a disk that reports no size is told apart.
    const TOTAL: u64 = 2 * USED;

    /// Measures the disk as the sampler does: the sample goes with the
    /// settled bytes of its re-base.
    fn observe_disk(reserve: &FreeSpaceReserve, usage: &DiskUsage, free: u64) -> FreeSpaceChange {
        let (sample, settled_bytes) = usage
            .rebase(|| Some((DiskSample { total: TOTAL, free }, USED)))
            .unwrap();
        reserve.observe(sample, settled_bytes)
    }

    /// ramfs reports a size of 0, and so 0 free and 0 used bytes.
    fn observe_no_size(reserve: &FreeSpaceReserve, usage: &DiskUsage) -> FreeSpaceChange {
        let (sample, settled_bytes) = usage
            .rebase(|| Some((DiskSample { total: 0, free: 0 }, 0)))
            .unwrap();
        reserve.observe(sample, settled_bytes)
    }

    #[test]
    fn given_a_reserved_transfer_when_a_segment_is_staged_should_charge_its_bytes_once() {
        static USAGE: DiskUsage = DiskUsage::new();
        let node = Arc::new(FreeSpaceReserve::new(RESERVE, &USAGE));
        observe_disk(&node, &USAGE, RESERVE + 200);
        let slot = TransferSlot::try_acquire(&Rc::default(), Some(&node), None, 1).unwrap();
        assert!(slot.reserve(200, 50, 50));
        drop(USAGE.charge(90));
        slot.staged(90);
        assert_eq!(node.free_bytes(), RESERVE);
        assert_eq!(node.pending_bytes(), 110);
        drop(slot);
        assert_eq!(node.free_bytes(), RESERVE + 110);
    }

    #[test]
    fn given_no_sample_when_asked_should_not_refuse() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);

        assert!(reserve.admit(1));
    }

    #[test]
    fn given_free_space_below_the_reserve_when_sampled_should_refuse_until_space_returns() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);

        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE),
            FreeSpaceChange::Unchanged
        );
        assert!(!reserve.is_short());
        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE - 1),
            FreeSpaceChange::FellShort
        );
        assert_eq!(
            observe_disk(&reserve, &USAGE, 0),
            FreeSpaceChange::Unchanged
        );
        assert!(!reserve.admit(0));
        reserve.count_refusal();
        assert_eq!(reserve.refused_requests(), 1);
        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE),
            FreeSpaceChange::Recovered
        );
        assert!(reserve.admit(0));
        assert_eq!(reserve.refused_requests(), 1);
        assert_eq!(reserve.free_bytes(), RESERVE);
    }

    /// The sampler runs once a second, and a burst can write through the
    /// reserve in less.
    #[test]
    fn given_writes_since_the_sample_when_they_cross_the_reserve_should_refuse_before_the_next_sample()
     {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        observe_disk(&reserve, &USAGE, RESERVE + 100);

        drop(USAGE.charge(100));
        assert_eq!(reserve.free_bytes(), RESERVE);
        assert!(!reserve.is_short());
        let in_flight = USAGE.charge(1);
        assert!(
            reserve.is_short(),
            "a write still in flight already takes its space"
        );
        drop(in_flight);

        // The next sample holds the writes, so they are not counted twice.
        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE - 1),
            FreeSpaceChange::FellShort
        );
        assert_eq!(reserve.free_bytes(), RESERVE - 1);

        // Deleted segments show with the sample that measures them.
        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE + 100),
            FreeSpaceChange::Recovered
        );
        assert!(!reserve.is_short());
    }

    /// Accepted messages wait in a WAL queue before their write is charged,
    /// and every partition of the node has such a queue.
    #[test]
    fn given_accepted_bytes_not_written_yet_when_they_would_cross_the_reserve_should_refuse() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        observe_disk(&reserve, &USAGE, RESERVE + 100);

        assert!(reserve.admit(60));
        assert!(
            !reserve.admit(41),
            "the first send has not been written, and still takes its space"
        );
        assert_eq!(reserve.pending_bytes(), 60, "a refused send takes nothing");
        assert!(reserve.admit(40));
        assert_eq!(reserve.free_bytes(), RESERVE);

        // Written: the charge takes over from the pending bytes.
        drop(USAGE.charge(100));
        reserve.release_pending(100);
        assert_eq!(reserve.free_bytes(), RESERVE);
        assert!(!reserve.admit(1));
    }

    /// A remount with size=0 changes the free and the used bytes at once. A
    /// read between the re-base and the record of a sample must not take the
    /// old free bytes with the new used bytes.
    #[test]
    fn given_a_disk_losing_its_size_when_read_from_another_thread_should_never_mix_two_samples() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        observe_disk(&reserve, &USAGE, RESERVE + 100);

        thread::scope(|scope| {
            let sampler = scope.spawn(|| {
                for _ in 0..2_000_000 {
                    observe_no_size(&reserve, &USAGE);
                    observe_disk(&reserve, &USAGE, RESERVE + 100);
                }
            });
            while !sampler.is_finished() {
                let free_bytes = reserve.free_bytes();
                assert!(
                    free_bytes == RESERVE + 100 || free_bytes == u64::MAX,
                    "{free_bytes}"
                );
            }
        });
    }

    #[test]
    fn given_a_reserve_of_zero_when_the_disk_is_full_should_not_refuse() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(0, &USAGE);

        assert_eq!(
            observe_disk(&reserve, &USAGE, 0),
            FreeSpaceChange::Unchanged
        );
        drop(USAGE.charge(RESERVE));
        assert!(reserve.admit(RESERVE));
    }

    /// ramfs reports a size of 0, and so 0 free bytes, however much it holds.
    #[test]
    fn given_a_disk_with_no_size_when_sampled_should_not_refuse() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);

        assert_eq!(observe_no_size(&reserve, &USAGE), FreeSpaceChange::NoSize);
        assert!(!reserve.is_short());
        assert!(reserve.admit(1));
        assert_eq!(reserve.free_bytes(), u64::MAX);
        assert_eq!(
            observe_no_size(&reserve, &USAGE),
            FreeSpaceChange::Unchanged
        );
    }

    /// A remount with size=0 lifts the size of a tmpfs under a running
    /// server, and every partition already holds this reserve.
    #[test]
    fn given_a_short_disk_when_it_loses_its_size_should_accept_sends() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE - 1),
            FreeSpaceChange::FellShort
        );
        assert!(!reserve.admit(1));

        assert_eq!(observe_no_size(&reserve, &USAGE), FreeSpaceChange::NoSize);
        assert!(reserve.admit(1));
        assert_eq!(reserve.free_bytes(), u64::MAX);
    }

    #[test]
    fn given_a_disk_with_no_size_when_it_reports_a_size_again_should_apply_the_reserve() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        observe_no_size(&reserve, &USAGE);

        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE),
            FreeSpaceChange::HasSize
        );
        assert!(reserve.admit(0));

        observe_no_size(&reserve, &USAGE);
        assert_eq!(
            observe_disk(&reserve, &USAGE, RESERVE - 1),
            FreeSpaceChange::FellShort
        );
        assert!(!reserve.admit(0));
    }

    /// Only the size tells a disk with no size apart, never the free bytes.
    #[test]
    fn given_a_full_disk_with_a_size_when_sampled_should_refuse() {
        static USAGE: DiskUsage = DiskUsage::new();
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);

        assert_eq!(
            observe_disk(&reserve, &USAGE, 0),
            FreeSpaceChange::FellShort
        );
        assert!(reserve.is_short());
        assert!(!reserve.admit(1));
    }
}
