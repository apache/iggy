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

//! Estimated usage of the volume holding the data directory.
//!
//! A periodic `statvfs` sample sets the base and the sites that allocate disk
//! space add what they write, so the estimate follows a burst between two
//! samples without a syscall on the write path. Each sample re-bases the
//! estimate, so anything the write sites cannot see (hard links, temporary
//! files replaced by rename, logs, other processes, deleted segments) is wrong
//! for at most one sampling interval.
//!
//! The write sites add to a total of their own that samples never touch, and
//! a sample only moves the base under it. The total then says what Iggy
//! charged, apart from what the volume did, which is how a test checks that
//! every write site charges while the sampler keeps running.
//!
//! A write site charges before it writes, so a sample taken while the write is
//! in flight does not hold its bytes yet. Each charge therefore returns a
//! [`DiskCharge`], and a sample only takes over the charges whose
//! [`DiskCharge`] was dropped, once their writes finished or failed.
//!
//! Re-basing assumes `statvfs` already counts every write that finished
//! before the sample. ext4 and XFS do: they take a write's blocks out of the
//! free count as soon as the write reserves them. btrfs and `OpenZFS` do not:
//! they update the free count only when they commit, every 30 s on btrfs
//! (later for writes still waiting in the page cache) and every 5 s on `OpenZFS`
//! by default. On those filesystems the estimate can read low after a sample,
//! by the writes that finished since the last commit, until the next commit.

use crossbeam::utils::CachePadded;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The process-wide estimate. It has no value until the first sample.
pub static DISK_USAGE: DiskUsage = DiskUsage::new();

/// The estimate of the bytes used on the volume that holds the data
/// directory: the last sample plus what the write sites charged since. See
/// the module docs.
#[derive(Debug)]
pub struct DiskUsage {
    // Every shard adds to both, so each gets a cache line of its own.
    charged: CachePadded<AtomicU64>,
    /// The part of `charged` whose writes finished or failed.
    settled: CachePadded<AtomicU64>,
    /// The last sample minus what was settled before it. Charges outgrow the
    /// volume once files are deleted, so it wraps below zero and the
    /// estimate adds the charges back with wrapping arithmetic.
    base: AtomicU64,
    measured: AtomicBool,
}

impl DiskUsage {
    /// An estimate with no sample and no charge yet.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            charged: CachePadded::new(AtomicU64::new(0)),
            settled: CachePadded::new(AtomicU64::new(0)),
            base: AtomicU64::new(0),
            measured: AtomicBool::new(false),
        }
    }

    /// Adds `bytes` that Iggy is about to write to, or has reserved on, the
    /// volume. Hold the returned [`DiskCharge`] until the write finishes or
    /// fails.
    #[inline]
    pub fn charge(&self, bytes: u64) -> DiskCharge<'_> {
        if bytes > 0 {
            let _: u64 = self.charged.fetch_add(bytes, Ordering::Relaxed);
        }
        DiskCharge { usage: self, bytes }
    }

    /// Estimated bytes used on the volume: the last sample plus the bytes
    /// charged since. `None` until a sample sets the base, since the charges
    /// alone say nothing about the volume.
    #[must_use]
    #[inline]
    pub fn used_bytes(&self) -> Option<u64> {
        if !self.measured.load(Ordering::Acquire) {
            return None;
        }
        // Pairs with the release in `rebase`, which follows its acquire of
        // `settled`, which follows each settled charge's `fetch_add`. So the
        // `charged` load below sees every charge the base subtracted, and the
        // estimate never reads below the sample. The base must be loaded first.
        let base = self.base.load(Ordering::Acquire);
        Some(base.wrapping_add(self.charged.load(Ordering::Relaxed)))
    }

    /// Every byte charged since the process started. Samples do not move it.
    /// `/metrics` exports it as `disk_allocated_bytes`.
    #[must_use]
    #[inline]
    pub fn charged_bytes(&self) -> u64 {
        self.charged.load(Ordering::Relaxed)
    }

    /// Runs `measure` and re-bases the estimate on the used bytes it returns,
    /// passing its sample through. Call it from one thread only.
    ///
    /// The base subtracts only the charges settled before `measure` runs,
    /// because their writes are on the volume when it is measured. A charge
    /// whose write is still in flight stays in the estimate, and so does a
    /// charge that lands after `measure` returns. A write that settles while
    /// `measure` runs is counted twice until the next sample, which errs
    /// towards a fuller disk. When `measure` returns `None` the estimate keeps
    /// counting from the previous base.
    ///
    /// Returns the sample with the settled total that the base subtracts.
    /// [`Self::charged_bytes`] minus it is what the sample does not hold, so a
    /// reader that keeps it with the sample needs no read of the base.
    ///
    /// On btrfs and `OpenZFS` the volume shows a finished write only after its
    /// commit, so the estimate reads low until then (see the module docs).
    pub fn rebase<T>(&self, measure: impl FnOnce() -> Option<(T, u64)>) -> Option<(T, u64)> {
        // Pairs with the release in `DiskCharge::drop`: every write settled
        // here finished before the volume is measured.
        let settled = self.settled.load(Ordering::Acquire);
        let (sample, used_bytes) = measure()?;
        self.base
            .store(used_bytes.wrapping_sub(settled), Ordering::Release);
        self.measured.store(true, Ordering::Release);
        Some((sample, settled))
    }
}

impl Default for DiskUsage {
    fn default() -> Self {
        Self::new()
    }
}

/// Bytes charged before they are written.
///
/// Dropping it, once the write finished or failed, lets the next sample take them over: a finished write is on the
/// volume, and a failed one allocated only what the volume shows.
#[derive(Debug)]
#[must_use = "a charge settles when dropped, so hold it until the write finishes"]
pub struct DiskCharge<'a> {
    usage: &'a DiskUsage,
    bytes: u64,
}

impl Drop for DiskCharge<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.bytes > 0 {
            let _: u64 = self.usage.settled.fetch_add(self.bytes, Ordering::Release);
        }
    }
}

/// How many bytes of a write at `position..end` take new disk space when the
/// file's reservation covers `..reserved_end`.
///
/// Writes below the end of the
/// reservation take none. The part past it does: a segment can grow past its
/// reservation because the last batch may cross it, and a file without a
/// reservation (`reserved_end` 0) takes new space for the whole write.
#[must_use]
pub const fn unreserved_bytes(position: u64, end: u64, reserved_end: u64) -> u64 {
    let start = if position > reserved_end {
        position
    } else {
        reserved_end
    };
    end.saturating_sub(start)
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn given_no_sample_when_charging_should_have_no_estimate_yet() {
        let usage = DiskUsage::new();

        drop(usage.charge(3 * MIB));

        assert_eq!(usage.used_bytes(), None);
        assert_eq!(usage.charged_bytes(), 3 * MIB);
    }

    #[test]
    fn given_charges_when_rebasing_should_replace_them_with_the_sample() {
        let usage = DiskUsage::new();
        drop(usage.charge(5 * MIB));

        let sample = usage.rebase(|| Some(("sample", 100 * MIB)));

        assert_eq!(sample, Some(("sample", 5 * MIB)));
        assert_eq!(usage.used_bytes(), Some(100 * MIB));
    }

    #[test]
    fn given_a_write_in_flight_when_rebasing_should_return_only_the_settled_charges() {
        let usage = DiskUsage::new();
        drop(usage.charge(5 * MIB));
        let _write = usage.charge(MIB);

        let sample = usage.rebase(|| Some(((), 100 * MIB)));

        assert_eq!(sample, Some(((), 5 * MIB)));
    }

    #[test]
    fn given_a_sample_below_the_estimate_when_rebasing_should_lower_it() {
        let usage = DiskUsage::new();
        usage.rebase(|| Some(((), 100 * MIB)));
        drop(usage.charge(40 * MIB));

        usage.rebase(|| Some(((), 90 * MIB)));

        assert_eq!(
            usage.used_bytes(),
            Some(90 * MIB),
            "space freed since the last sample must lower the estimate"
        );
    }

    #[test]
    fn given_a_charge_from_another_thread_after_the_measurement_when_rebasing_should_keep_it() {
        let usage = DiskUsage::new();
        usage.rebase(|| Some(((), 100 * MIB)));
        let measured = Barrier::new(2);
        let charged = Barrier::new(2);

        thread::scope(|scope| {
            scope.spawn(|| {
                measured.wait();
                drop(usage.charge(MIB));
                charged.wait();
            });
            usage.rebase(|| {
                // The volume is measured before the writer charges, so the
                // sample cannot hold its bytes; the base is stored after.
                let sample = 100 * MIB;
                measured.wait();
                charged.wait();
                Some(((), sample))
            });
        });

        assert_eq!(
            usage.used_bytes(),
            Some(101 * MIB),
            "storing the base must not drop a charge that landed after the measurement"
        );
        assert_eq!(usage.charged_bytes(), MIB);
    }

    #[test]
    fn given_a_charge_during_the_sample_when_rebasing_should_count_it_until_the_next_sample() {
        let usage = DiskUsage::new();
        usage.rebase(|| Some(((), 100 * MIB)));

        usage.rebase(|| {
            drop(usage.charge(MIB));
            Some(((), 100 * MIB))
        });

        assert_eq!(
            usage.used_bytes(),
            Some(101 * MIB),
            "a charge the sample may have missed must still be counted"
        );
    }

    #[test]
    fn given_a_write_in_flight_when_rebasing_should_keep_its_charge_until_it_settles() {
        let usage = DiskUsage::new();
        usage.rebase(|| Some(((), 100 * MIB)));
        let write = usage.charge(MIB);

        // The write has not reached the volume, so the sample does not hold it.
        usage.rebase(|| Some(((), 100 * MIB)));

        assert_eq!(
            usage.used_bytes(),
            Some(101 * MIB),
            "a sample taken while a write is in flight must not drop its charge"
        );

        drop(write);
        usage.rebase(|| Some(((), 101 * MIB)));

        assert_eq!(
            usage.used_bytes(),
            Some(101 * MIB),
            "the first sample that holds a settled write must replace its charge"
        );
    }

    #[test]
    fn given_a_write_in_flight_on_another_thread_when_rebasing_should_keep_its_charge() {
        let usage = DiskUsage::new();
        usage.rebase(|| Some(((), 100 * MIB)));
        let charged = Barrier::new(2);
        let sampled = Barrier::new(2);

        thread::scope(|scope| {
            scope.spawn(|| {
                let write = usage.charge(MIB);
                charged.wait();
                // The bytes reach the volume only after the sample.
                sampled.wait();
                drop(write);
            });
            charged.wait();
            usage.rebase(|| Some(((), 100 * MIB)));
            sampled.wait();
        });

        assert_eq!(
            usage.used_bytes(),
            Some(101 * MIB),
            "a sample must not drop the charge of a write that was still in flight"
        );
    }

    #[test]
    fn given_a_failed_write_when_its_charge_settles_should_let_the_next_sample_remove_it() {
        let usage = DiskUsage::new();
        usage.rebase(|| Some(((), 100 * MIB)));
        let write = usage.charge(MIB);

        // The write failed before allocating anything.
        drop(write);
        usage.rebase(|| Some(((), 100 * MIB)));

        assert_eq!(usage.used_bytes(), Some(100 * MIB));
        assert_eq!(usage.charged_bytes(), MIB);
    }

    #[test]
    fn given_a_failed_sample_when_rebasing_should_keep_counting_from_the_previous_base() {
        let usage = DiskUsage::new();
        usage.rebase(|| Some(((), 100 * MIB)));
        drop(usage.charge(MIB));

        let sample: Option<((), u64)> = usage.rebase(|| None);

        assert!(sample.is_none());
        assert_eq!(usage.used_bytes(), Some(101 * MIB));
    }

    #[test]
    fn given_samples_between_charges_when_reading_the_charged_total_should_count_only_charges() {
        let usage = DiskUsage::new();
        drop(usage.charge(5 * MIB));
        usage.rebase(|| Some(((), 100 * MIB)));
        drop(usage.charge(2 * MIB));
        usage.rebase(|| Some(((), 50 * MIB)));

        assert_eq!(usage.charged_bytes(), 7 * MIB);
        assert_eq!(usage.used_bytes(), Some(50 * MIB));
    }

    #[test]
    fn given_more_charged_than_the_volume_holds_when_rebasing_should_wrap_the_base() {
        let usage = DiskUsage::new();
        drop(usage.charge(30000 * MIB));

        usage.rebase(|| Some(((), 100 * MIB)));
        drop(usage.charge(MIB));

        assert_eq!(usage.used_bytes(), Some(101 * MIB));
        assert_eq!(usage.charged_bytes(), 30001 * MIB);
    }

    #[test]
    fn given_a_reservation_when_writing_should_count_only_the_bytes_past_it() {
        const RESERVED: u64 = 4 * MIB;

        assert_eq!(unreserved_bytes(0, MIB, 0), MIB, "no reservation");
        assert_eq!(unreserved_bytes(0, MIB, RESERVED), 0, "inside it");
        assert_eq!(
            unreserved_bytes(RESERVED - MIB, RESERVED + MIB, RESERVED),
            MIB,
            "crossing its end"
        );
        assert_eq!(
            unreserved_bytes(RESERVED + MIB, RESERVED + 2 * MIB, RESERVED),
            MIB,
            "past its end"
        );
    }
}
