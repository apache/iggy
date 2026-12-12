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
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

/// The free space a node keeps on its data disk, shared by every partition of
/// the node and by the sampler that measures the disk.
///
/// Reclaim writes before it frees, and a node whose WAL write fails stops. So
/// a primary refuses new messages while the disk is short, and everything
/// that frees space keeps running.
///
/// A sample alone is a second old, and a burst can write through the reserve
/// in less. So the free space is the last sample minus what the disk usage
/// estimate grew by since, which the write sites charge as they write.
///
/// A write is charged when it starts, and a partition accepts messages before
/// that. So the free space also leaves out the pending bytes: accepted, and
/// not written yet.
#[derive(Debug)]
pub struct FreeSpaceReserve {
    reserve_bytes: u64,
    usage: &'static DiskUsage,
    /// Free plus used bytes of the last sample, or `u64::MAX` before the
    /// first. One value, so a reader never pairs the free bytes of one sample
    /// with the used bytes of another.
    sampled_total_bytes: AtomicU64,
    pending_bytes: AtomicU64,
    transfers: AtomicUsize,
    transfer_buffers: AtomicU64,
    /// Whether the last sample was short, for the sampler to log a crossing
    /// once. Admission reads the estimate instead.
    sampled_short: AtomicBool,
    refused_requests: AtomicU64,
}

/// What a sample changed, for the sampler to log once per crossing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreeSpaceChange {
    /// The sample is on the same side of the reserve as the one before.
    Unchanged,
    /// The free bytes fell below the reserve.
    FellShort,
    /// The free bytes are back at or above the reserve.
    Recovered,
}

impl FreeSpaceReserve {
    /// A reserve of 0 never refuses. `usage` is the estimate of the volume
    /// that the samples describe.
    #[must_use]
    pub const fn new(reserve_bytes: u64, usage: &'static DiskUsage) -> Self {
        Self {
            reserve_bytes,
            usage,
            sampled_total_bytes: AtomicU64::new(u64::MAX),
            pending_bytes: AtomicU64::new(0),
            transfers: AtomicUsize::new(0),
            transfer_buffers: AtomicU64::new(0),
            sampled_short: AtomicBool::new(false),
            refused_requests: AtomicU64::new(0),
        }
    }

    /// Records a sample of the data disk: its free bytes, and the used bytes
    /// that the same measurement re-based `usage` on.
    pub fn observe(&self, free_bytes: u64, used_bytes: u64) -> FreeSpaceChange {
        // `u64::MAX` stays the mark of no sample.
        self.sampled_total_bytes.store(
            free_bytes.saturating_add(used_bytes).min(u64::MAX - 1),
            Ordering::Relaxed,
        );
        let short = free_bytes < self.reserve_bytes;
        match (self.sampled_short.swap(short, Ordering::Relaxed), short) {
            (false, true) => FreeSpaceChange::FellShort,
            (true, false) => FreeSpaceChange::Recovered,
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
    /// `u64::MAX` before the first sample. Space freed since the sample shows
    /// with the next one.
    #[must_use]
    pub fn free_bytes(&self) -> u64 {
        let sampled_total = self.sampled_total_bytes.load(Ordering::Relaxed);
        if sampled_total == u64::MAX {
            return u64::MAX;
        }
        // `observe` requires a re-based estimate, so this is before the
        // first sample too.
        let Some(used) = self.usage.used_bytes() else {
            return u64::MAX;
        };
        sampled_total
            .saturating_sub(used)
            .saturating_sub(self.pending_bytes())
    }

    /// Sends refused for the reserve, as [`Self::count_refusal`] counts them.
    #[must_use]
    pub fn refused_requests(&self) -> u64 {
        self.refused_requests.load(Ordering::Relaxed)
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
    lease: Rc<TransferLease>,
    pub(crate) node_permit: Option<Rc<NodeTransferSlot>>,
}

#[derive(Debug)]
pub struct NodeTransferSlot(Arc<AtomicUsize>);

impl Drop for NodeTransferSlot {
    fn drop(&mut self) {
        let _: usize = self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct TransferLease {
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
                let total = node.sampled_total_bytes.load(Ordering::Relaxed);
                if total == u64::MAX {
                    return None;
                }
                let available = total
                    .saturating_sub(node.usage.used_bytes()?)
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

    #[test]
    fn given_a_reserved_transfer_when_a_segment_is_staged_should_charge_its_bytes_once() {
        static USAGE: DiskUsage = DiskUsage::new();
        USAGE.rebase(|| Some(((), USED)));
        let node = Arc::new(FreeSpaceReserve::new(RESERVE, &USAGE));
        node.observe(RESERVE + 200, USED);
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
        USAGE.rebase(|| Some(((), USED)));
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);

        assert_eq!(reserve.observe(RESERVE, USED), FreeSpaceChange::Unchanged);
        assert!(!reserve.is_short());
        assert_eq!(
            reserve.observe(RESERVE - 1, USED),
            FreeSpaceChange::FellShort
        );
        assert_eq!(reserve.observe(0, USED), FreeSpaceChange::Unchanged);
        assert!(!reserve.admit(0));
        reserve.count_refusal();
        assert_eq!(reserve.refused_requests(), 1);
        assert_eq!(reserve.observe(RESERVE, USED), FreeSpaceChange::Recovered);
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
        USAGE.rebase(|| Some(((), USED)));
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        reserve.observe(RESERVE + 100, USED);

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
        USAGE.rebase(|| Some(((), USED + 101)));
        assert_eq!(
            reserve.observe(RESERVE - 1, USED + 101),
            FreeSpaceChange::FellShort
        );
        assert_eq!(reserve.free_bytes(), RESERVE - 1);

        // Deleted segments show with the sample that measures them.
        USAGE.rebase(|| Some(((), USED)));
        assert_eq!(
            reserve.observe(RESERVE + 100, USED),
            FreeSpaceChange::Recovered
        );
        assert!(!reserve.is_short());
    }

    /// Accepted messages wait in a WAL queue before their write is charged,
    /// and every partition of the node has such a queue.
    #[test]
    fn given_accepted_bytes_not_written_yet_when_they_would_cross_the_reserve_should_refuse() {
        static USAGE: DiskUsage = DiskUsage::new();
        USAGE.rebase(|| Some(((), USED)));
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        reserve.observe(RESERVE + 100, USED);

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

    /// Both samples are short once the 200 bytes written since the first are
    /// taken off. The free bytes of the first with the used bytes of the
    /// second are not.
    #[test]
    fn given_a_sample_being_recorded_when_read_from_another_thread_should_never_mix_two_samples() {
        static USAGE: DiskUsage = DiskUsage::new();
        USAGE.rebase(|| Some(((), USED)));
        drop(USAGE.charge(200));
        let reserve = FreeSpaceReserve::new(RESERVE, &USAGE);
        reserve.observe(RESERVE + 100, USED);

        thread::scope(|scope| {
            let sampler = scope.spawn(|| {
                for _ in 0..2_000_000 {
                    reserve.observe(RESERVE - 100, USED + 200);
                    reserve.observe(RESERVE + 100, USED);
                }
            });
            while !sampler.is_finished() {
                assert_eq!(reserve.free_bytes(), RESERVE - 100);
            }
        });
    }

    #[test]
    fn given_a_reserve_of_zero_when_the_disk_is_full_should_not_refuse() {
        static USAGE: DiskUsage = DiskUsage::new();
        USAGE.rebase(|| Some(((), USED)));
        let reserve = FreeSpaceReserve::new(0, &USAGE);

        assert_eq!(reserve.observe(0, USED), FreeSpaceChange::Unchanged);
        drop(USAGE.charge(RESERVE));
        assert!(reserve.admit(RESERVE));
    }
}
