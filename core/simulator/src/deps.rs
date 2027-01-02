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

use crate::executor::{TimerHandle, yield_once};
use crate::storage::Crash;
use clock::Clock;
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyTimestamp, variadic};
use journal::superblock::{SuperblockContents, SuperblockStore};
use journal::{Journal, JournalHandle, Storage};
use metadata::MuxStateMachine;
use metadata::impls::recovery::replay_prefix;
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use server_common::{Message, iobuf::Owned};
use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::HashMap;
use std::ops::RangeInclusive;
#[cfg(test)]
use std::task::{Poll, Waker};
use std::time::Duration;

/// Fixed synthetic epoch for [`SimClock`]: 2026-01-01T00:00:00Z in micros.
///
/// Virtual time starts at zero; without a base every primary-stamped
/// `created_at` would decode as 1970 and expiry math would sit on the
/// epoch edge. A constant base keeps timestamps realistic while staying
/// a pure function of the seed.
pub const SIM_EPOCH_MICROS: u64 = 1_767_225_600_000_000;

/// Deterministic [`Clock`] over the executor's virtual timeline, injected
/// into every consensus group so prepare timestamps replay with the seed.
#[derive(Debug)]
pub struct SimClock {
    timer: TimerHandle,
}

impl SimClock {
    #[must_use]
    pub const fn new(timer: TimerHandle) -> Self {
        Self { timer }
    }
}

impl Clock for SimClock {
    type Realtime = IggyTimestamp;

    fn realtime(&self) -> IggyTimestamp {
        IggyTimestamp::from(
            SIM_EPOCH_MICROS.saturating_add_signed(self.timer.realtime_skew_micros())
                + self.timer.now().as_nanos() / 1_000,
        )
    }
}

/// In-memory storage backend for testing/simulation
#[derive(Debug, Default)]
pub struct MemStorage {
    data: RefCell<Vec<u8>>,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the storage is a byte vector in memory, so a read or a write finishes at once"
)]
impl Storage for MemStorage {
    type Buffer = Vec<u8>;

    async fn write_at(&self, offset: usize, buf: Self::Buffer) -> std::io::Result<usize> {
        let len = buf.len();
        let mut data = self.data.borrow_mut();
        let end = offset + len;
        if end > data.len() {
            data.resize(end, 0);
        }
        data[offset..end].copy_from_slice(&buf);
        Ok(len)
    }

    async fn read_at(
        &self,
        offset: usize,
        mut buffer: Self::Buffer,
    ) -> std::io::Result<Self::Buffer> {
        let data = self.data.borrow();
        let end = offset + buffer.len();
        if offset < data.len() && end <= data.len() {
            buffer[..].copy_from_slice(&data[offset..end]);
        }
        Ok(buffer)
    }
}

struct PendingAppend {
    header: PrepareHeader,
    offset: usize,
    written_back: bool,
    active: bool,
}

struct PendingSync<'a> {
    entries: &'a RefCell<Vec<PendingAppend>>,
    offset: usize,
}

impl Drop for PendingSync<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self
            .entries
            .borrow_mut()
            .iter_mut()
            .find(|entry| entry.offset == self.offset)
        {
            entry.active = false;
        }
    }
}

// TODO: Replace with actual Journal, the only thing that we will need to change is the `Storage` impl for an in-memory one.
/// Generic in-memory journal implementation for testing/simulation
pub struct SimJournal<S: Storage> {
    storage: S,
    headers: UnsafeCell<HashMap<u64, PrepareHeader>>,
    offsets: UnsafeCell<HashMap<u64, usize>>,
    write_offset: Cell<usize>,
    /// Highest op appended, `None` when empty. Tracked so a restart reads the
    /// retained head in O(1) without scanning `headers` (see
    /// [`SimJournal::last_op`]).
    last_op: Cell<Option<u64>>,
    /// Snapshot watermark. A real value here is what makes `RangeEvicted`
    /// reachable; see the `Journal::snapshot_op` impl.
    snapshot_op: Cell<u64>,
    /// Slots this journal pretends to have, or `None` for unbounded.
    ///
    /// `SnapshotCoordinator::should_checkpoint` gates on `remaining_capacity`, so
    /// unbounded means no checkpoint ever. A test wanting one sets a small count.
    slot_count: Cell<Option<usize>>,
    #[cfg(test)]
    fail_next_truncate: Cell<bool>,
    /// Appends into the slot of an op above the watermark fail while set, as
    /// they do in a WAL ring. See [`SimJournal::refuse_slot_collisions`].
    #[cfg(test)]
    slot_collisions_refused: Cell<bool>,
    /// Appends park while set, the way a write in flight stays unfinished in a
    /// stopped process. See [`SimJournal::hold_appends`].
    #[cfg(test)]
    append_hold: Cell<bool>,
    #[cfg(test)]
    append_waiters: RefCell<Vec<Waker>>,
    /// Entry reads park while set, the way a read of the WAL waits on a busy
    /// disk. See [`SimJournal::hold_reads`].
    read_hold: Cell<bool>,
    #[cfg(test)]
    read_waiters: RefCell<Vec<Waker>>,
    /// Appends waiting for their sync to complete, including cancelled ones.
    /// A process restart discovers the writes in the page cache. Only writes
    /// that reached disk survive power loss.
    unsynced: RefCell<Vec<PendingAppend>>,
    /// Durable entries hidden by unsynced writes rediscovered on a process restart.
    cached: RefCell<HashMap<u64, Option<(PrepareHeader, usize)>>>,
    /// Entries power losses took from the unsynced tail, for fault counts.
    lost_to_power: Cell<usize>,
    /// Appends park between their write and their sync while set. See
    /// [`SimJournal::hold_syncs`].
    sync_hold: Cell<bool>,
    #[cfg(test)]
    sync_delay: RefCell<Option<(TimerHandle, u64)>>,
    #[cfg(test)]
    sync_waiters: RefCell<Vec<Waker>>,
    /// Rewrites refuse to keep an entry without a body while set. See
    /// [`SimJournal::verify_kept_bodies`].
    #[cfg(test)]
    kept_bodies_verified: Cell<bool>,
    /// Debug-only single-accessor tripwire. `entry` / `append` hold a
    /// [`JournalAccessGuard`] across their whole body, including the storage
    /// `.await`, so if a suspending storage tier ever let a second task touch
    /// the journal while one is parked mid-read the assert fires before the
    /// aliasing `UnsafeCell` access could become UB.
    #[cfg(debug_assertions)]
    accessing: Cell<bool>,
}

impl<S: Storage + Default> Default for SimJournal<S> {
    fn default() -> Self {
        Self {
            storage: S::default(),
            headers: UnsafeCell::new(HashMap::new()),
            offsets: UnsafeCell::new(HashMap::new()),
            write_offset: Cell::new(0),
            last_op: Cell::new(None),
            snapshot_op: Cell::new(0),
            slot_count: Cell::new(None),
            #[cfg(test)]
            fail_next_truncate: Cell::new(false),
            #[cfg(test)]
            slot_collisions_refused: Cell::new(false),
            #[cfg(test)]
            append_hold: Cell::new(false),
            #[cfg(test)]
            append_waiters: RefCell::new(Vec::new()),
            read_hold: Cell::new(false),
            #[cfg(test)]
            read_waiters: RefCell::new(Vec::new()),
            unsynced: RefCell::new(Vec::new()),
            cached: RefCell::default(),
            lost_to_power: Cell::new(0),
            sync_hold: Cell::new(false),
            #[cfg(test)]
            sync_delay: RefCell::new(None),
            #[cfg(test)]
            sync_waiters: RefCell::new(Vec::new()),
            #[cfg(test)]
            kept_bodies_verified: Cell::new(false),
            #[cfg(debug_assertions)]
            accessing: Cell::new(false),
        }
    }
}

#[expect(
    clippy::missing_fields_in_debug,
    reason = "the view prints the write offset and placeholders for the storage and the \
              `UnsafeCell` maps, which `fmt` cannot read without an unsafe access, and leaves out \
              the op watermarks and the test hooks"
)]
impl<S: Storage> std::fmt::Debug for SimJournal<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimJournal")
            .field("storage", &"<Storage>")
            .field("headers", &"<UnsafeCell>")
            .field("offsets", &"<UnsafeCell>")
            .field("write_offset", &self.write_offset.get())
            .finish()
    }
}

#[expect(
    unsafe_code,
    reason = "the maps are `UnsafeCell`s, so the journal is not `Sync` and only the thread that \
              drives it reaches it; the insert holds no reference across an `.await` and every \
              caller is done with any header reference before it changes the journal"
)]
impl<S: Storage> SimJournal<S> {
    fn rewrite_from_index(&self) {
        // The replacement WAL syncs indexed entries and omits unindexed writes,
        // even those that reached the old file before cancellation.
        self.cached.borrow_mut().clear();
        self.unsynced.borrow_mut().clear();
    }

    /// Make a synced entry visible, as production indexes an entry after its fsync.
    fn index(&self, header: PrepareHeader, offset: usize) {
        let offsets = unsafe { &mut *self.offsets.get() };
        if offsets
            .get(&header.op)
            .is_some_and(|existing| *existing > offset)
        {
            return;
        }
        unsafe { &mut *self.headers.get() }.insert(header.op, header);
        offsets.insert(header.op, offset);
        let head = self.last_op.get().map_or(header.op, |op| op.max(header.op));
        self.last_op.set(Some(head));
    }

    #[cfg(test)]
    fn refuse_slot_collision(&self, op: u64) -> std::io::Result<()> {
        let Some(slots) = self
            .slot_count
            .get()
            .filter(|_| self.slot_collisions_refused.get())
        else {
            return Ok(());
        };
        let headers = unsafe { &*self.headers.get() };
        let snapshot_op = self.snapshot_op.get();
        let resident = std::iter::successors(op.checked_sub(slots as u64), |earlier| {
            earlier.checked_sub(slots as u64)
        })
        .take_while(|earlier| *earlier > snapshot_op)
        .find(|earlier| headers.contains_key(earlier));
        resident.map_or(Ok(()), |resident| {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "journal slot collision: appending op {op} would evict op {resident} \
                     which has not been snapshotted (snapshot_op={snapshot_op})"
                ),
            ))
        })
    }

    /// Refuse a rewrite that keeps an entry without a body, as a
    /// `PrepareJournal` rewrite reads back each entry that it keeps.
    #[cfg(test)]
    fn refuse_unreadable_kept(
        &self,
        headers: &HashMap<u64, PrepareHeader>,
        offsets: &HashMap<u64, usize>,
        removed: impl Fn(u64) -> bool,
    ) -> std::io::Result<()> {
        if !self.kept_bodies_verified.get() {
            return Ok(());
        }
        headers
            .keys()
            .copied()
            .filter(|op| !removed(*op))
            .find(|op| !offsets.contains_key(op))
            .map_or(Ok(()), |op| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("the rewrite keeps op {op}, whose body does not read back"),
                ))
            })
    }
}

/// Debug-only RAII guard enforcing [`SimJournal`]'s single-accessor
/// invariant. Trips if a journal op runs while another is already in flight
/// (the precondition for the `UnsafeCell` borrows in `entry` / `append` to
/// alias). Decrements on drop so an early `?` return or an unwind clears it.
#[cfg(debug_assertions)]
struct JournalAccessGuard<'a>(&'a Cell<bool>);

#[cfg(debug_assertions)]
impl<'a> JournalAccessGuard<'a> {
    fn new(flag: &'a Cell<bool>) -> Self {
        assert!(
            !flag.replace(true),
            "SimJournal accessed re-entrantly: a borrow spans an .await while \
             another task touches the journal. Sound only while MemStorage \
             never suspends and journal access stays pump-serialized; a \
             suspending storage tier would make the UnsafeCell access aliasing UB."
        );
        Self(flag)
    }
}

#[cfg(debug_assertions)]
impl Drop for JournalAccessGuard<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

#[expect(
    unsafe_code,
    reason = "the maps are `UnsafeCell`s, so the journal is not `Sync` and only the thread that \
              drives it reaches it; each method here ends its references into the maps before it \
              returns and holds none across an `.await`, and its `&mut` aliases no reference \
              from `header` or `previous_header`, as every caller is done with one before it \
              changes the journal"
)]
impl<S: Storage<Buffer = Vec<u8>>> Journal for SimJournal<S> {
    type Header = PrepareHeader;
    type Entry = Message<PrepareHeader>;
    type HeaderRef<'a>
        = &'a PrepareHeader
    where
        Self: 'a;

    fn last_op(&self) -> Option<u64> {
        self.last_op.get()
    }

    fn slot_count(&self) -> Option<usize> {
        self.slot_count.get()
    }

    fn ops_below(&self, op: u64) -> Vec<u64> {
        #[cfg(debug_assertions)]
        let _guard = JournalAccessGuard::new(&self.accessing);
        let headers = unsafe { &*self.headers.get() };
        let mut ops: Vec<u64> = headers
            .keys()
            .copied()
            .filter(|held| (1..op).contains(held))
            .collect();
        ops.sort_unstable();
        ops
    }

    /// Slots left before a checkpoint is forced, mirroring
    /// `PrepareJournal::remaining_capacity`: the ring holds `slot_count`, everything
    /// at or below the watermark is reclaimable, so `last_op - snapshot_op` is
    /// occupied. `None` while unbounded, which `should_checkpoint` reads as never.
    fn remaining_capacity(&self) -> Option<usize> {
        let slot_count = self.slot_count.get()?;
        let Some(last) = self.last_op.get() else {
            return Some(slot_count);
        };
        let snapshot = self.snapshot_op.get();
        if last <= snapshot {
            return Some(slot_count);
        }
        let used = usize::try_from(last - snapshot).unwrap_or(usize::MAX);
        Some(slot_count.saturating_sub(used))
    }

    /// Drop the suffix, so a simulated backup whose entries disagree with a started
    /// view reconciles the way a real one does. Mirrors
    /// `PrepareJournal::truncate_from`, whose watermark stays put; here it never moves.
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the journal drops the entries from its in-memory maps at once"
    )]
    async fn remove_range(&self, ops: std::ops::RangeInclusive<u64>) -> std::io::Result<usize> {
        #[cfg(test)]
        if self.fail_next_truncate.replace(false) {
            return Err(std::io::Error::other("injected journal truncation failure"));
        }
        if *ops.start() == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "journal removal requires 1-based operations",
            ));
        }
        #[cfg(debug_assertions)]
        let _guard = JournalAccessGuard::new(&self.accessing);
        let headers = unsafe { &mut *self.headers.get() };
        let offsets = unsafe { &mut *self.offsets.get() };
        let doomed: Vec<u64> = headers
            .keys()
            .copied()
            .filter(|op| ops.contains(op))
            .collect();
        if doomed.is_empty() {
            return Ok(0);
        }
        #[cfg(test)]
        self.refuse_unreadable_kept(headers, offsets, |op| ops.contains(&op))?;
        self.rewrite_from_index();
        for op in &doomed {
            headers.remove(op);
            offsets.remove(op);
        }
        self.last_op.set(headers.keys().copied().max());
        Ok(doomed.len())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the journal drops the entries from its in-memory maps at once"
    )]
    async fn remove_ops(&self, ops: &[u64]) -> std::io::Result<usize> {
        #[cfg(test)]
        if self.fail_next_truncate.replace(false) {
            return Err(std::io::Error::other("injected journal truncation failure"));
        }
        if ops.is_empty() {
            return Ok(0);
        }
        let mut sorted = ops.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted[0] == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "journal removal requires 1-based operations",
            ));
        }
        #[cfg(debug_assertions)]
        let _guard = JournalAccessGuard::new(&self.accessing);
        let headers = unsafe { &mut *self.headers.get() };
        let offsets = unsafe { &mut *self.offsets.get() };
        let doomed: Vec<u64> = headers
            .keys()
            .copied()
            .filter(|op| sorted.binary_search(op).is_ok())
            .collect();
        if doomed.is_empty() {
            return Ok(0);
        }
        #[cfg(test)]
        self.refuse_unreadable_kept(headers, offsets, |op| sorted.binary_search(&op).is_ok())?;
        self.rewrite_from_index();
        for op in &doomed {
            headers.remove(op);
            offsets.remove(op);
        }
        self.last_op.set(headers.keys().copied().max());
        Ok(doomed.len())
    }

    /// The snapshot watermark: entries at or below it are evictable.
    ///
    /// Load-bearing even though this journal retains every entry. The repair server
    /// floors what it serves at `snapshot_op + 1` and announces the skipped prefix
    /// as `RangeEvicted`, the only route into state transfer, so a constant 0 left
    /// every state-transfer frame unreachable however the harness was driven.
    fn snapshot_op(&self) -> u64 {
        self.snapshot_op.get()
    }

    /// Advance the watermark. Production only moves it forward, on a checkpoint or a
    /// transfer install; a retreating floor would re-offer ops the serving side has
    /// told a peer are gone.
    ///
    /// # Panics
    /// If `op` is below the current watermark, as `PrepareJournal` asserts. Maxing
    /// silently would leave the simulator the one place a retreat survives.
    fn set_snapshot_op(&self, op: u64) {
        let current = self.snapshot_op.get();
        assert!(
            op >= current,
            "snapshot_op must be monotonically increasing: {current} -> {op}"
        );
        self.snapshot_op.set(op);
    }

    // TODO(hubcio): validate that the caller's checksum matches the stored
    // header - currently this looks up by op only, ignoring the checksum.
    // A real journal implementation must reject mismatches.
    async fn entry(&self, header: &Self::Header) -> Option<Self::Entry> {
        // Parked before the guard and the borrows below, so a held read
        // spans no access to the maps.
        #[cfg(test)]
        std::future::poll_fn(|context| {
            if self.read_hold.get() {
                // One entry per task, however often a held read is polled.
                let mut waiters = self.read_waiters.borrow_mut();
                if !waiters
                    .iter()
                    .any(|waiter| waiter.will_wake(context.waker()))
                {
                    waiters.push(context.waker().clone());
                }
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        // Single-accessor invariant: the `UnsafeCell` shared borrows below are
        // sound only because journal access is single-task (the pump serializes
        // it; the off-pump poll path reads an owned PollPlan, never this cell)
        // and `MemStorage::read_at` never actually suspends, so no borrow spans
        // a real await. Do NOT extend a `headers` / `offsets` borrow past the
        // `.await` (e.g. to validate the checksum against the stored header per
        // the TODO above): once storage can suspend, a concurrent `append`
        // taking `&mut` makes that aliasing UB. The guard makes both
        // preconditions loud rather than silently miscompiling.
        #[cfg(debug_assertions)]
        let _access = JournalAccessGuard::new(&self.accessing);
        let headers = unsafe { &*self.headers.get() };
        let offsets = unsafe { &*self.offsets.get() };

        let header = headers.get(&header.op)?;
        let offset = *offsets.get(&header.op)?;

        let buffer = self
            .storage
            .read_at(offset, vec![0; header.size as usize])
            .await
            .ok()?;
        let message = Message::try_from(Owned::<4096>::copy_from_slice(&buffer))
            .expect("prepare buffer must contain a valid prepare message");
        Some(message)
    }

    #[expect(
        unsafe_code,
        reason = "the returned reference points into `headers`, so it is sound only while the \
                  caller changes no header before its last use; a search of the workspace finds \
                  that every caller is done with the header before it changes the journal"
    )]
    fn previous_header(&self, header: &Self::Header) -> Option<Self::HeaderRef<'_>> {
        if header.op == 0 {
            return None;
        }
        unsafe { &*self.headers.get() }.get(&(header.op - 1))
    }

    async fn append(&self, entry: Self::Entry) -> std::io::Result<()> {
        #[cfg(test)]
        std::future::poll_fn(|context| {
            if self.append_hold.get() {
                self.append_waiters
                    .borrow_mut()
                    .push(context.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        let header = *entry.header();
        #[cfg(test)]
        self.refuse_slot_collision(header.op)?;
        let offset = {
            // Held across the write `.await`; see `entry` for the single-accessor
            // invariant this tripwire guards.
            #[cfg(debug_assertions)]
            let _access = JournalAccessGuard::new(&self.accessing);
            let message_bytes = entry.into_frozen();
            let offset = self.write_offset.get();
            let bytes_written = self
                .storage
                .write_at(offset, message_bytes.as_slice().to_vec())
                .await?;
            self.write_offset.set(offset + bytes_written);
            offset
        };
        self.unsynced.borrow_mut().push(PendingAppend {
            header,
            offset,
            written_back: false,
            active: true,
        });
        let _sync = PendingSync {
            entries: &self.unsynced,
            offset,
        };
        #[cfg(test)]
        let delay = self.sync_delay.borrow().clone();
        #[cfg(test)]
        if let Some((timer, seed)) = delay {
            let millis = 1 + (header.op.wrapping_mul(37) ^ seed) % 5;
            timer.sleep(Duration::from_millis(millis)).await;
        }
        #[cfg(test)]
        std::future::poll_fn(|context| {
            if self.sync_hold.get() {
                self.sync_waiters.borrow_mut().push(context.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        {
            let mut pending = self.unsynced.borrow_mut();
            let Some(position) = pending.iter().position(|entry| entry.offset == offset) else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "simulated process stopped during sync",
                ));
            };
            pending.remove(position);
            for entry in &mut *pending {
                if entry.offset < offset {
                    entry.written_back = true;
                }
            }
        }
        #[cfg(debug_assertions)]
        let _access = JournalAccessGuard::new(&self.accessing);
        self.cached.borrow_mut().clear();
        self.index(header, offset);
        Ok(())
    }

    #[expect(
        unsafe_code,
        reason = "the returned reference points into `headers`, so it is sound only while the \
                  caller changes no header before its last use; a search of the workspace finds \
                  that every caller is done with the header before it changes the journal"
    )]
    fn header(&self, idx: usize) -> Option<Self::HeaderRef<'_>> {
        let headers = unsafe { &*self.headers.get() };
        headers.get(&(idx as u64))
    }

    /// Reclaim the prefix a checkpoint superseded, advancing the watermark to the
    /// end of the drained range.
    ///
    /// Required, not inherited: the trait's default drains nothing, so a simulated
    /// checkpoint left the whole WAL in place, a peer's repair found every op it
    /// asked for, and arming the coordinator alone still produced no `RangeEvicted`.
    ///
    /// The watermark moves last, as in `PrepareJournal::drain`: advancing it before
    /// the entries are gone would make live entries look evictable.
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the journal drops the entries from its in-memory maps at once"
    )]
    async fn drain(&self, ops: RangeInclusive<u64>) -> std::io::Result<usize> {
        #[cfg(debug_assertions)]
        let _guard = JournalAccessGuard::new(&self.accessing);
        let end_op = *ops.end();
        let headers = unsafe { &mut *self.headers.get() };
        let offsets = unsafe { &mut *self.offsets.get() };
        #[cfg(test)]
        if headers.keys().any(|op| ops.contains(op)) {
            self.refuse_unreadable_kept(headers, offsets, |op| ops.contains(&op))?;
        }
        self.rewrite_from_index();
        let held = headers.len();
        headers.retain(|op, _| !ops.contains(op));
        offsets.retain(|op, _| !ops.contains(op));
        if self.last_op.get().is_some_and(|op| ops.contains(&op)) {
            self.last_op.set(headers.keys().copied().max());
        }

        if end_op > self.snapshot_op.get() {
            self.snapshot_op.set(end_op);
        }
        Ok(held - headers.len())
    }
}

impl JournalHandle for SimJournal<MemStorage> {
    type Target = Self;

    fn handle(&self) -> &Self::Target {
        self
    }
}

#[expect(
    unsafe_code,
    reason = "the maps are `UnsafeCell`s, so the journal is not `Sync` and only the thread that \
              drives it reaches it; each method here is synchronous and ends its references into \
              the maps before it returns, and no task holds a reference from `header` or \
              `previous_header` across an `.await`, so the `&mut` of `forget_op` and \
              `forget_body` aliases none"
)]
impl SimJournal<MemStorage> {
    /// The stop of the process that drives this journal. Its unsynced entries
    /// stay in the page cache through a process crash, so the restart's scan
    /// indexes them, and are gone after a power loss. A torn tail entry is the
    /// same loss, as recovery truncates it.
    pub fn crash(&self, crash: Crash) {
        self.sync_hold.set(false);
        #[cfg(test)]
        {
            self.sync_waiters.borrow_mut().clear();
            *self.sync_delay.borrow_mut() = None;
        }
        if self.unsynced.borrow().is_empty() && self.cached.borrow().is_empty() {
            return;
        }
        let unsynced = std::mem::take(&mut *self.unsynced.borrow_mut());
        #[cfg(debug_assertions)]
        let _access = JournalAccessGuard::new(&self.accessing);
        // SAFETY: the simulator stops the only accessor before it crashes this journal.
        let (headers, offsets) = unsafe { (&mut *self.headers.get(), &mut *self.offsets.get()) };
        let mut cached = self.cached.borrow_mut();
        if crash == Crash::PowerLoss {
            self.lost_to_power
                .set(self.lost_to_power.get() + cached.len());
            for (op, previous) in cached.drain() {
                if let Some((header, offset)) = previous {
                    headers.insert(op, header);
                    offsets.insert(op, offset);
                } else {
                    headers.remove(&op);
                    offsets.remove(&op);
                }
            }
        }
        for entry in unsynced {
            let op = entry.header.op;
            if offsets
                .get(&op)
                .is_some_and(|existing| *existing > entry.offset)
            {
                continue;
            }
            if entry.written_back {
                cached.remove(&op);
            } else if crash == Crash::PowerLoss {
                self.lost_to_power.set(self.lost_to_power.get() + 1);
                continue;
            } else {
                cached
                    .entry(op)
                    .or_insert_with(|| headers.get(&op).copied().zip(offsets.get(&op).copied()));
            }
            headers.insert(op, entry.header);
            offsets.insert(op, entry.offset);
        }
        drop(cached);
        self.last_op.set(headers.keys().copied().max());
    }

    /// Simulate background writeback of a still-unacknowledged prepare.
    #[cfg(test)]
    pub(crate) fn writeback(&self) {
        self.cached.borrow_mut().clear();
        for entry in &mut *self.unsynced.borrow_mut() {
            entry.written_back = true;
        }
    }

    /// Entries power losses took before their sync completed.
    #[cfg(test)]
    #[must_use]
    pub const fn entries_lost_to_power(&self) -> usize {
        self.lost_to_power.get()
    }

    #[cfg(test)]
    pub(crate) fn delay_syncs(&self, timer: TimerHandle, seed: u64) {
        *self.sync_delay.borrow_mut() = Some((timer, seed));
    }

    /// Park every append from now on between its write and its sync, until
    /// [`Self::release_syncs`]: the entry is on its way to disk but not
    /// acknowledged.
    #[cfg(test)]
    pub fn hold_syncs(&self) {
        self.sync_hold.set(true);
    }

    #[cfg(test)]
    pub fn release_syncs(&self) {
        self.sync_hold.set(false);
        for waiter in self.sync_waiters.borrow_mut().drain(..) {
            waiter.wake();
        }
    }

    /// Whether appends park before their sync, which parks the pump that
    /// awaits them too.
    #[must_use]
    pub fn syncs_held(&self) -> bool {
        self.sync_hold.get() || self.unsynced.borrow().iter().any(|entry| entry.active)
    }

    /// Entries written whose sync has not completed.
    #[cfg(test)]
    #[must_use]
    pub fn unsynced_entries(&self) -> usize {
        self.unsynced
            .borrow()
            .iter()
            .filter(|entry| !entry.written_back)
            .count()
            + self.cached.borrow().len()
    }

    /// Highest op appended, `None` when empty. Survives a restart because the
    /// harness retains the whole journal behind an `Rc`.
    #[must_use]
    pub const fn last_op(&self) -> Option<u64> {
        self.last_op.get()
    }

    /// Refuse an append whose slot in a ring of `slot_count` still holds an op
    /// above the watermark, as `PrepareJournal::append` does, instead of
    /// keeping every op.
    #[cfg(test)]
    pub fn refuse_slot_collisions(&self) {
        self.slot_collisions_refused.set(true);
    }

    /// Bound this journal to `slots`, so running low forces a checkpoint. Unbounded
    /// by default (see `slot_count`), and then nothing produces the snapshot a state
    /// transfer serves.
    pub fn set_slot_count(&self, slots: usize) {
        self.slot_count.set(Some(slots));
    }

    /// Forget one op, leaving a hole exactly where a lost prepare would.
    ///
    /// Tests only. The alternative is choreographing `Prepare`, `Commit` and
    /// `RepairPrepare` drops on a directed link until a replica falls behind, which
    /// is fragile to tune; the scenarios are about what a replica does with a hole,
    /// not how it got one.
    ///
    /// `last_op` is deliberately left alone: a hole below the head must not look like
    /// a shorter log, since that is the state a view change has to survive.
    #[cfg(test)]
    pub fn forget_op(&self, op: u64) -> bool {
        #[cfg(debug_assertions)]
        let _guard = JournalAccessGuard::new(&self.accessing);
        let headers = unsafe { &mut *self.headers.get() };
        let offsets = unsafe { &mut *self.offsets.get() };
        offsets.remove(&op);
        headers.remove(&op).is_some()
    }

    /// Forget one op's BODY, leaving its header resident: what a commit walk
    /// reading `entry()` cannot get past on its own, since the header the
    /// gap check and the repair ingest both read is still there.
    ///
    /// Tests only, and the sibling of [`Self::forget_op`]: no drop pattern on
    /// a link produces this, because the header and the body land in the same
    /// append.
    #[cfg(test)]
    pub fn forget_body(&self, op: u64) -> bool {
        #[cfg(debug_assertions)]
        let _guard = JournalAccessGuard::new(&self.accessing);
        let offsets = unsafe { &mut *self.offsets.get() };
        offsets.remove(&op).is_some()
    }

    #[cfg(test)]
    pub fn fail_next_truncate(&self) {
        self.fail_next_truncate.set(true);
    }

    /// Refuse every later rewrite that keeps an entry whose body
    /// [`Self::forget_body`] took, with `InvalidData`, as a WAL rewrite does
    /// for an entry that does not read back.
    #[cfg(test)]
    pub fn verify_kept_bodies(&self) {
        self.kept_bodies_verified.set(true);
    }

    /// Park every append from now on until [`Self::release_appends`]: a write
    /// that is in flight when its process is stopped, and the submits queued
    /// behind it, finish only after the process continues.
    #[cfg(test)]
    pub fn hold_appends(&self) {
        self.append_hold.set(true);
    }

    /// Let the parked appends finish, in the order the executor polls them.
    #[cfg(test)]
    pub fn release_appends(&self) {
        self.append_hold.set(false);
        for waiter in self.append_waiters.borrow_mut().drain(..) {
            waiter.wake();
        }
    }

    /// Park every entry read from now on until [`Self::release_reads`]: a read
    /// that waits on the disk while other tasks of the process run.
    #[cfg(test)]
    pub fn hold_reads(&self) {
        self.read_hold.set(true);
    }

    /// Let the parked reads finish, in the order they parked.
    #[cfg(test)]
    pub fn release_reads(&self) {
        self.read_hold.set(false);
        for waiter in self.read_waiters.borrow_mut().drain(..) {
            waiter.wake();
        }
    }

    /// Tasks whose entry read [`Self::hold_reads`] parked.
    #[cfg(test)]
    #[must_use]
    pub fn parked_reads(&self) -> usize {
        self.read_waiters.borrow().len()
    }

    /// Whether entry reads park, which parks the pump that awaits one too.
    #[must_use]
    pub const fn reads_held(&self) -> bool {
        self.read_hold.get()
    }

    /// The committed frontier proved by the contiguous chain above the local checkpoint.
    #[cfg(test)]
    #[must_use]
    pub fn recovery_commit_watermark(&self, solo: bool, checkpoint_op: u64) -> u64 {
        self.recovery_frontier(solo, checkpoint_op).0
    }

    #[cfg(test)]
    #[must_use]
    pub fn recovery_chain_break(&self, solo: bool, checkpoint_op: u64) -> Option<u64> {
        self.recovery_frontier(solo, checkpoint_op).1
    }

    #[must_use]
    pub fn recovery_frontier(&self, solo: bool, checkpoint_op: u64) -> (u64, Option<u64>) {
        let floor = self.snapshot_op.get().max(checkpoint_op);
        let mut headers: Vec<_> = unsafe { &*self.headers.get() }.values().copied().collect();
        headers.sort_unstable_by_key(|header| header.op);
        let prefix = replay_prefix(&headers, floor, solo);
        (prefix.commit_watermark, prefix.chain_break_op)
    }

    /// The retained headers in op order, matching the disk journal's recovery scan.
    #[must_use]
    pub fn iter_headers_from(&self, from: u64) -> Vec<PrepareHeader> {
        #[cfg(debug_assertions)]
        let _guard = JournalAccessGuard::new(&self.accessing);
        let headers = unsafe { &*self.headers.get() };
        let mut retained: Vec<_> = headers
            .values()
            .filter(|header| header.op >= from)
            .copied()
            .collect();
        retained.sort_unstable_by_key(|header| header.op);
        retained
    }

    /// The head prepare's header, `None` when empty. Restores the last-prepare
    /// checksum (hash-chain continuity) and the prepare-timestamp floor at restart,
    /// mirroring `restore_metadata_consensus`.
    #[must_use]
    pub fn last_header(&self) -> Option<PrepareHeader> {
        let head = self.last_op.get()?;
        let headers = unsafe { &*self.headers.get() };
        headers.get(&head).copied()
    }

    /// Read the entry at `op` synchronously, for off-executor WAL replay at restart.
    /// Mirrors [`Journal::entry`] without the never-suspending `MemStorage` await, so
    /// it needs no `JournalAccessGuard`: a synchronous read offers no suspension
    /// point for another task to interleave on.
    ///
    /// # Panics
    /// If the bytes at `op` do not decode as a prepare message, meaning the retained
    /// WAL is corrupt, which is a harness bug since the sim has no torn writes.
    #[must_use]
    pub fn entry_sync(&self, op: u64) -> Option<Message<PrepareHeader>> {
        let headers = unsafe { &*self.headers.get() };
        let offsets = unsafe { &*self.offsets.get() };
        let header = headers.get(&op)?;
        let offset = *offsets.get(&op)?;
        let data = self.storage.data.borrow();
        let end = offset.checked_add(header.size as usize)?;
        let buffer = data.get(offset..end)?.to_vec();
        let message = Message::try_from(Owned::<4096>::copy_from_slice(&buffer))
            .expect("prepare buffer must contain a valid prepare message");
        Some(message)
    }
}

#[derive(Debug, Default)]
pub struct SimSnapshot {}

/// In-memory superblock for the simulator.
///
/// Held by the harness behind an `Rc` so its bytes survive a replica being dropped
/// and rebuilt across a restart. RAM has no torn writes, so it holds only the latest
/// payload, with none of the framing or checksum `PingPongSuperblock` adds.
#[derive(Debug, Default)]
pub struct SimSuperblock {
    latest: RefCell<Option<Vec<u8>>>,
    /// The partition initialization record survives loss of its WAL directory.
    /// A crash can leave an allocated store before the first build completes.
    pub(crate) partition_initialized: Cell<bool>,
    /// Fault injection: when set, every [`SuperblockStore::write`] errors and
    /// persists nothing, so `persist_superblock_if_needed` returns `false` and the
    /// shard withholds the view-scoped send. Proves the split-brain gate, that a
    /// replica never sends in a view it has not durably recorded.
    fail_writes: Cell<bool>,
    /// Fault injection: when set, every [`SuperblockStore::write`] suspends once
    /// before completing. A real superblock persist is an fsync-wide suspension
    /// point; the default in-memory write completes on first poll, so nothing can
    /// interleave with a persist and every schedule-sensitive bug behind one is
    /// invisible to the simulator. The yield restores the window.
    yield_writes: Cell<bool>,
    /// Fault injection: when set, every [`SuperblockStore::write`] completes
    /// that long after it starts, on the virtual clock. A store behind a busy
    /// disk answers late while its replica keeps ticking, and the default write
    /// hides every timeout that runs out in that wait.
    write_delay: RefCell<Option<(TimerHandle, Duration)>>,
}

impl SimSuperblock {
    /// Latest persisted payload, read synchronously. The harness reads this off the
    /// executor at restart, so no `block_on` is needed.
    #[must_use]
    pub fn read_latest_sync(&self) -> Option<Vec<u8>> {
        self.latest.borrow().clone()
    }

    /// Replace the latest payload off the executor, as the harness does for a write
    /// of the server's recovery.
    pub fn write_sync(&self, payload: Vec<u8>) {
        *self.latest.borrow_mut() = Some(payload);
    }

    /// Make every subsequent write fail, a persistent write fault, so the durability
    /// gate withholds view-scoped sends. See `Self::fail_writes`.
    #[cfg(test)]
    pub fn set_fail_writes(&self) {
        self.fail_writes.set(true);
    }

    /// End the fault of [`Self::set_fail_writes`].
    #[cfg(test)]
    pub fn clear_fail_writes(&self) {
        self.fail_writes.set(false);
    }

    /// Make every subsequent write suspend once before completing, so tasks that
    /// are ready at persist time interleave with it. See `Self::yield_writes`.
    #[cfg(test)]
    pub fn set_yield_writes(&self) {
        self.yield_writes.set(true);
    }

    /// Make every subsequent write take `delay` on the clock of `timer`. See
    /// `Self::write_delay`.
    #[cfg(test)]
    pub fn set_write_delay(&self, timer: TimerHandle, delay: Duration) {
        *self.write_delay.borrow_mut() = Some((timer, delay));
    }
}

impl SuperblockStore for SimSuperblock {
    async fn write(&self, payload: &[u8]) -> std::io::Result<()> {
        if self.fail_writes.get() {
            return Err(std::io::Error::other("sim superblock write fault"));
        }
        if self.yield_writes.get() {
            yield_once().await;
        }
        let delay = self.write_delay.borrow().clone();
        if let Some((timer, delay)) = delay {
            timer.sleep(delay).await;
        }
        *self.latest.borrow_mut() = Some(payload.to_vec());
        Ok(())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the superblock reads its latest record from memory at once"
    )]
    async fn read_latest(&self) -> std::io::Result<SuperblockContents> {
        // RAM has no torn writes and the sim never injects an unreadable record, so
        // the payload is either present or was never written.
        Ok(self
            .latest
            .borrow()
            .as_ref()
            .map_or(SuperblockContents::Empty, |payload| {
                SuperblockContents::Present(payload.clone())
            }))
    }
}

/// Type alias for simulator state machine
pub type SimMuxStateMachine = MuxStateMachine<variadic!(Users, Streams)>;

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use futures::FutureExt;
    use iggy_binary_protocol::{Command, Operation};

    fn prepare(op: u64, commit: u64, parent: u128) -> Message<PrepareHeader> {
        let mut message = Message::<PrepareHeader>::new(size_of::<PrepareHeader>());
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(message.as_mut_slice());
        *header = PrepareHeader {
            command: Command::Prepare,
            operation: Operation::CreateUser,
            size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
            op,
            commit,
            parent,
            ..Default::default()
        };
        header.checksum = header.identity_checksum();
        message
    }

    #[test]
    fn given_a_parked_append_when_written_back_should_wait_for_repoll_before_indexing() {
        let journal = SimJournal::<MemStorage>::default();
        journal.hold_syncs();
        let mut append = Box::pin(journal.append(prepare(2, 1, 0)));
        assert!(append.as_mut().now_or_never().is_none());
        for _ in 0..2 {
            journal.writeback();
            assert!(journal.header(2).is_none());
            assert!(journal.last_op().is_none());
            assert_eq!(journal.unsynced_entries(), 0);
        }
        journal.release_syncs();
        assert!(journal.syncs_held());
        assert!(journal.header(2).is_none());
        append.now_or_never().unwrap().unwrap();
        assert!(!journal.syncs_held());
        assert_eq!(journal.last_op(), Some(2));
        journal.crash(Crash::PowerLoss);
        assert!(journal.header(2).is_some());
    }

    #[test]
    fn given_a_cancelled_append_when_restarting_should_recover_only_surviving_bytes() {
        for crash in [Crash::Process, Crash::PowerLoss] {
            for written_back in [false, true] {
                for release in [false, true] {
                    let journal = SimJournal::<MemStorage>::default();
                    journal
                        .append(prepare(1, 0, 0))
                        .now_or_never()
                        .unwrap()
                        .unwrap();
                    journal.hold_syncs();
                    let mut append = Box::pin(journal.append(prepare(1, 0, 11)));
                    assert!(append.as_mut().now_or_never().is_none());
                    if written_back {
                        journal.writeback();
                    }
                    if release {
                        journal.release_syncs();
                    }
                    drop(append);
                    journal.release_syncs();
                    assert!(!journal.syncs_held());
                    assert_eq!(journal.header(1).unwrap().parent, 0);
                    journal.crash(crash);
                    assert_eq!(
                        journal.header(1).unwrap().parent,
                        if written_back || crash == Crash::Process {
                            11
                        } else {
                            0
                        }
                    );
                    journal.crash(Crash::PowerLoss);
                    assert_eq!(
                        journal.header(1).unwrap().parent,
                        if written_back { 11 } else { 0 }
                    );
                }
            }
        }
    }

    #[test]
    fn given_overlapping_appends_when_syncs_finish_out_of_order_should_keep_the_later_write() {
        let journal = SimJournal::<MemStorage>::default();
        journal.hold_syncs();
        let mut first = Box::pin(journal.append(prepare(2, 1, 11)));
        let mut second = Box::pin(journal.append(prepare(2, 1, 12)));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        journal.writeback();
        journal.release_syncs();
        second.now_or_never().unwrap().unwrap();
        assert!(journal.syncs_held());
        first.now_or_never().unwrap().unwrap();
        assert!(!journal.syncs_held());
        journal.crash(Crash::PowerLoss);
        assert_eq!(journal.header(2).unwrap().parent, 12);
    }

    #[test]
    fn given_an_unsynced_prepare_when_power_fails_after_restart_should_keep_only_written_back_data()
    {
        for writeback in [false, true] {
            let journal = SimJournal::<MemStorage>::default();
            journal
                .append(prepare(1, 0, 0))
                .now_or_never()
                .unwrap()
                .unwrap();
            journal.hold_syncs();
            assert!(journal.append(prepare(2, 1, 0)).now_or_never().is_none());
            journal.crash(Crash::Process);
            assert_eq!(journal.last_op(), Some(2));
            journal.crash(Crash::Process);
            if writeback {
                journal.writeback();
            }
            journal.crash(Crash::PowerLoss);
            assert_eq!(journal.last_op(), Some(if writeback { 2 } else { 1 }));
            assert_eq!(journal.header(2).is_some(), writeback);
        }
    }

    #[test]
    fn given_a_cancelled_append_when_rewriting_the_journal_should_copy_only_indexed_entries() {
        for crash in [Crash::Process, Crash::PowerLoss] {
            for (drain, remove, rewritten) in REWRITES {
                let journal = SimJournal::<MemStorage>::default();
                let first = prepare(1, 0, 0);
                let second = prepare(2, 1, first.header().checksum);
                journal.append(first).now_or_never().unwrap().unwrap();
                journal.hold_syncs();
                assert!(journal.append(second).now_or_never().is_none());
                journal.release_syncs();
                journal.writeback();
                assert!(journal.header(2).is_none());
                rewrite(&journal, drain, remove);
                journal.crash(crash);
                assert_eq!(journal.header(2).is_none(), rewritten);
                assert_eq!(journal.header(1).is_none(), remove == 1);
            }
        }
    }

    #[test]
    fn given_cached_prepares_when_rewriting_the_journal_should_persist_each_survivor() {
        for (drain, remove, durable) in REWRITES {
            let journal = SimJournal::<MemStorage>::default();
            let first = prepare(1, 0, 0);
            let second = prepare(2, 1, first.header().checksum);
            journal.append(first).now_or_never().unwrap().unwrap();
            journal.hold_syncs();
            assert!(journal.append(second.deep_copy()).now_or_never().is_none());
            journal.crash(Crash::Process);
            rewrite(&journal, drain, remove);
            journal.crash(Crash::PowerLoss);
            assert_eq!(journal.entries_lost_to_power(), usize::from(!durable));
            assert_eq!(
                journal.entry_sync(2).as_ref().map(Message::as_slice),
                durable.then_some(second.as_slice())
            );
        }
    }

    const REWRITES: [(bool, u64, bool); 4] = [
        (true, 0, true),
        (true, 1, true),
        (false, 1, true),
        (false, 3, false),
    ];

    fn rewrite(journal: &SimJournal<MemStorage>, drain: bool, remove: u64) {
        let removed = if drain {
            journal.drain(0..=remove).now_or_never().unwrap().unwrap()
        } else {
            journal
                .remove_range(remove..=remove)
                .now_or_never()
                .unwrap()
                .unwrap()
        };
        assert_eq!(removed, usize::from(remove == 1));
    }

    #[test]
    fn given_a_disconnected_tail_when_restoring_watermarks_should_ignore_its_commit_claims() {
        let journal = SimJournal::<MemStorage>::default();
        for op in [1, 179, 180, 181] {
            journal
                .append(prepare(op, op - 1, 0))
                .now_or_never()
                .unwrap()
                .unwrap();
        }
        assert_eq!(journal.recovery_commit_watermark(false, 0), 0);
        assert_eq!(journal.recovery_commit_watermark(true, 0), 1);
        assert_eq!(journal.recovery_chain_break(false, 0), Some(179));
    }

    #[test]
    fn given_a_broken_parent_when_restoring_watermarks_should_ignore_the_forks_commit_claims() {
        let journal = SimJournal::<MemStorage>::default();
        let first = prepare(1, 0, 0);
        let second = prepare(2, 0, first.header().checksum);
        for entry in [first, second, prepare(3, 2, 0)] {
            journal.append(entry).now_or_never().unwrap().unwrap();
        }
        assert_eq!(journal.recovery_commit_watermark(false, 0), 0);
        assert_eq!(journal.recovery_chain_break(false, 0), Some(3));
    }

    #[test]
    fn given_a_checkpoint_without_its_prepare_when_restoring_should_start_after_the_checkpoint() {
        let journal = SimJournal::<MemStorage>::default();
        journal.set_snapshot_op(99);
        let first = prepare(101, 100, 0);
        let second = prepare(102, 101, first.header().checksum);
        for entry in [first, second] {
            journal.append(entry).now_or_never().unwrap().unwrap();
        }
        assert_eq!(journal.recovery_commit_watermark(false, 100), 101);
        assert_eq!(journal.recovery_chain_break(false, 100), None);
    }
}
