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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{Mutex, Notify};

/// FIFO byte admission. Only the head waits for capacity, so cancelling
/// a waiter never leaves an unserviceable reservation behind.
#[derive(Clone, Debug)]
pub struct ByteBudget(Arc<Budget>);

#[derive(Debug)]
struct Budget {
    limit: u64,
    used: AtomicU64,
    queue: Mutex<()>,
    room: Notify,
}

/// A charge held until the last owner of the associated bytes releases it.
#[derive(Debug)]
#[must_use]
pub struct BytePermit {
    budget: ByteBudget,
    read_share: Option<ByteBudget>,
    bytes: u64,
}

impl ByteBudget {
    /// Capacity is measured in bytes, including any alignment padding.
    #[must_use]
    pub fn new(limit: u64) -> Self {
        Self(Arc::new(Budget {
            limit,
            used: AtomicU64::new(0),
            queue: Mutex::new(()),
            room: Notify::new(),
        }))
    }

    /// Count all admitted bytes, including oversized operations.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.0.used.load(Ordering::Relaxed)
    }

    /// Wait in FIFO order. An operation larger than the budget runs alone.
    pub async fn acquire(&self, bytes: usize) -> BytePermit {
        let bytes = bytes as u64;
        let _head = self.0.queue.lock().await;
        while !self.fits(bytes) && self.used() != 0 {
            self.0.room.notified().await;
        }
        self.charge(bytes)
    }

    /// Reject oversized operations and never jump queued requests.
    #[must_use]
    pub fn try_acquire(&self, bytes: usize) -> Option<BytePermit> {
        let bytes = bytes as u64;
        let _head = self.0.queue.try_lock().ok()?;
        self.fits(bytes).then(|| self.charge(bytes))
    }

    fn try_charge_share(&self, bytes: u64, alone: bool) -> bool {
        let Ok(_head) = self.0.queue.try_lock() else {
            return false;
        };
        if !alone && !self.fits(bytes) {
            return false;
        }
        let _: u64 = self.0.used.fetch_add(bytes, Ordering::Relaxed);
        true
    }

    fn fits(&self, bytes: u64) -> bool {
        bytes <= self.0.limit.saturating_sub(self.used())
    }

    fn charge(&self, bytes: u64) -> BytePermit {
        let _: u64 = self.0.used.fetch_add(bytes, Ordering::Relaxed);
        BytePermit {
            budget: self.clone(),
            read_share: None,
            bytes,
        }
    }

    fn release(&self, bytes: u64) {
        let _: u64 = self.0.used.fetch_sub(bytes, Ordering::Relaxed);
        self.0.room.notify_one();
    }
}

impl BytePermit {
    /// Also charge this read and its growth to a smaller pool until the
    /// read ends. One oversized batch can still run alone in the main pool.
    #[must_use]
    pub fn try_share_read(&mut self, share: &ByteBudget) -> bool {
        if self.read_share.is_some()
            || !share.try_charge_share(self.bytes, self.budget.used() == self.bytes)
        {
            return false;
        }
        self.read_share = Some(share.clone());
        true
    }

    /// Grow without waiting behind an operation that needs our own bytes.
    /// A refusal leaves this charge intact and respects queued waiters.
    /// An oversized first batch may grow the sole outstanding reservation.
    #[must_use]
    pub fn try_grow(&mut self, additional: usize, allow_oversized_alone: bool) -> bool {
        let additional = additional as u64;
        if additional == 0 {
            return true;
        }
        let Ok(_head) = self.budget.0.queue.try_lock() else {
            return false;
        };
        let alone = allow_oversized_alone && self.budget.used() == self.bytes;
        if !alone && !self.budget.fits(additional) {
            return false;
        }
        let Some(next) = self.bytes.checked_add(additional) else {
            return false;
        };
        if self
            .read_share
            .as_ref()
            .is_some_and(|share| !share.try_charge_share(additional, alone))
        {
            return false;
        }
        let _: u64 = self.budget.0.used.fetch_add(additional, Ordering::Relaxed);
        self.bytes = next;
        true
    }

    /// Convert a read's reservation into its final reply charge without
    /// temporarily releasing the bytes already in use.
    #[must_use]
    pub fn try_resize(&mut self, bytes: usize) -> bool {
        if let Some(share) = self.read_share.take() {
            share.release(self.bytes);
        }
        let next = bytes as u64;
        if next > self.budget.0.limit {
            return false;
        }
        if next > self.bytes {
            return usize::try_from(next - self.bytes)
                .is_ok_and(|extra| self.try_grow(extra, false));
        }
        self.shrink_to(bytes);
        true
    }

    /// Release excess bytes once a copy no longer needs its sources.
    pub fn shrink_to(&mut self, bytes: usize) {
        self.shrink_by(self.bytes.saturating_sub(bytes as u64));
    }

    /// Return the unused part of a read without releasing its earlier selections.
    pub fn shrink_by(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        if bytes != 0 {
            if let Some(share) = &self.read_share {
                share.release(bytes);
            }
            self.budget.release(bytes);
            self.bytes -= bytes;
        }
    }
}

impl Drop for BytePermit {
    fn drop(&mut self) {
        if let Some(share) = &self.read_share {
            share.release(self.bytes);
        }
        self.budget.release(self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::ByteBudget;
    use futures::{FutureExt, executor::block_on};

    #[test]
    fn stalled_reads_keep_their_share_and_release_it_on_cancellation_or_reply() {
        let budget = ByteBudget::new(8);
        let cold = ByteBudget::new(4);
        let mut first = budget.try_acquire(2).unwrap();
        let mut second = budget.try_acquire(1).unwrap();
        assert!(first.try_share_read(&cold));
        assert!(second.try_share_read(&cold));
        assert!(first.try_grow(1, false));
        assert!(!second.try_grow(1, true));
        assert_eq!(cold.used(), 4);
        let warm = budget.try_acquire(4).unwrap();
        drop(first);
        assert_eq!(cold.used(), 1);
        assert!(second.try_resize(2));
        assert_eq!(cold.used(), 0);
        assert_eq!(budget.used(), 6);
        drop((warm, second));
        let mut wide = budget.try_acquire(5).unwrap();
        assert!(wide.try_share_read(&cold));
        assert!(wide.try_grow(4, true));
        assert_eq!(cold.used(), 9);
        assert!(wide.try_resize(7));
        assert_eq!(cold.used(), 0);
    }

    #[test]
    fn oversized_waiter_blocks_smaller_requests_and_runs_alone() {
        let budget = ByteBudget::new(8);
        let first = budget.try_acquire(4).unwrap();
        let mut large = Box::pin(budget.acquire(9));
        assert!(large.as_mut().now_or_never().is_none());
        assert!(budget.try_acquire(1).is_none());
        drop(first);
        let permit = block_on(large);
        assert_eq!(budget.used(), 9);
        assert!(budget.try_acquire(1).is_none());
        drop(permit);
        assert!(budget.try_acquire(9).is_none());
        assert!(budget.try_acquire(8).is_some());
    }

    #[test]
    fn cancelled_head_releases_the_next_waiter() {
        let budget = ByteBudget::new(8);
        let _first = budget.try_acquire(4).unwrap();
        let mut head = Box::pin(budget.acquire(5));
        assert!(head.as_mut().now_or_never().is_none());
        let mut next = Box::pin(budget.acquire(4));
        assert!(next.as_mut().now_or_never().is_none());
        drop(head);
        let _second = block_on(next);
        assert_eq!(budget.used(), 8);
    }

    #[test]
    fn resizing_respects_capacity_and_releases_only_the_difference() {
        let budget = ByteBudget::new(8);
        let mut read = budget.try_acquire(4).unwrap();
        assert!(read.try_grow(2, false));
        assert!(!read.try_resize(9));
        assert_eq!(budget.used(), 6);
        let mut waiter = Box::pin(budget.acquire(4));
        assert!(waiter.as_mut().now_or_never().is_none());
        assert!(!read.try_grow(1, true), "a reader must not jump the queue");
        assert!(read.try_resize(4));
        let other = block_on(waiter);
        assert_eq!(budget.used(), 8);
        drop(other);
        assert!(read.try_resize(8));
        assert_eq!(budget.used(), 8);
        drop(read);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn only_a_sole_reader_can_hold_a_wide_batch_until_selection() {
        let budget = ByteBudget::new(8);
        let mut read = budget.try_acquire(4).unwrap();
        let other = budget.try_acquire(1).unwrap();
        assert!(!read.try_grow(8, true));
        drop(other);
        assert!(read.try_grow(8, true));
        assert_eq!(budget.used(), 12);
        assert!(budget.try_acquire(1).is_none());
        assert!(!read.try_resize(9));
        assert!(read.try_resize(7));
        assert!(budget.try_acquire(1).is_some());
        drop(read);
        assert_eq!(budget.used(), 0);
    }
}
