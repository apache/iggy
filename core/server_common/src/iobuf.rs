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

//! Aligned, reference-counted IO buffers for compio.
//!
//! [`Owned`] is a uniquely owned, growable buffer that compio reads into.
//! Freezing it gives a [`Frozen`] view that clones and slices share through
//! an atomic reference count, and splitting it gives a writable [`Prefix`]
//! and a frozen tail in the same allocation, which can merge again.

#![expect(
    unsafe_code,
    reason = "this module is the unsafe buffer abstraction: a control block counts the views \
              of one aligned allocation, and the last view releases it"
)]

use aligned_vec::{AVec, ConstAlign};
use compio_buf::{IoBuf, IoBufMut, ReserveError, ReserveExactError, SetLen};
use crossbeam::queue::ArrayQueue;
use std::alloc::Layout;
use std::mem::{self, MaybeUninit};
use std::ops::{Bound, Deref, DerefMut, RangeBounds};
use std::ptr::NonNull;
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering, fence};
use std::sync::{Arc, Weak};

use crate::MESSAGE_ALIGN;
use crate::disk_io::{BLOCK_SIZE, BytePermit};

const _: () = assert!(MESSAGE_ALIGN == BLOCK_SIZE);

/// Linux `IOV_MAX`: the most iovecs one vectored IO syscall accepts.
///
/// Vectored writers must chunk their buffer lists at this many entries or
/// the syscall fails: `EINVAL` from `writev(2)`/`pwritev(2)` (segment file
/// writes), `EMSGSIZE` from `sendmsg(2)` (socket writes).
pub const IOV_MAX: usize = 1024;

type Idle<const ALIGN: usize> = ArrayQueue<Box<ControlBlock<ALIGN>>>;

/// Recycles full local direct read blocks of one size on one shard.
/// The read budget limits live blocks independently of the idle queue.
/// A lease can outlive the shard or return from a different thread.
#[derive(Debug)]
pub struct MessageAllocator {
    capacity: usize,
    idle: Arc<Idle<BLOCK_SIZE>>,
}

impl MessageAllocator {
    /// A zero capacity or idle limit disables recycling.
    #[must_use]
    pub fn new(capacity: usize, idle_limit: usize) -> Option<Self> {
        (capacity != 0 && idle_limit != 0).then(|| Self {
            capacity,
            idle: Arc::new(ArrayQueue::new(idle_limit)),
        })
    }

    /// Take an idle block without waiting or allocating.
    #[must_use]
    pub fn try_checkout(&self) -> Option<Owned> {
        let mut slot = self.idle.pop()?;
        slot.idle = Arc::downgrade(&self.idle);
        let mut inner = mem::replace(&mut slot.storage, AVec::new(BLOCK_SIZE));
        inner.clear();
        Some(Owned {
            inner,
            capacity: self.capacity,
            slot: Some(slot),
        })
    }

    /// Call only after admission. An empty queue needs a new independent block.
    #[must_use]
    pub fn checkout(&self) -> Owned {
        self.try_checkout().unwrap_or_else(|| {
            let mut buffer = Owned::with_capacity(self.capacity);
            buffer.slot = Some(Box::new(ControlBlock::new(Arc::downgrade(&self.idle))));
            buffer
        })
    }

    /// Sample live and idle payload bytes. Each live block owns one weak
    /// handle, regardless of the number of views or charged replies.
    /// A concurrent return can move between the two samples.
    #[must_use]
    pub fn payload_bytes(&self) -> (usize, usize) {
        let size = whole_units::<BLOCK_SIZE>(self.capacity);
        (Arc::weak_count(&self.idle) * size, self.idle.len() * size)
    }
}

/// Uniquely owned bytes aligned to `ALIGN`.
///
/// Every allocation that `Owned` makes spans whole alignment units, and
/// `From<AVec>` adopts a vector as it is. An allocator serves a
/// smaller aligned request from a bigger block: mimalloc takes
/// `size + ALIGN - 1` bytes, so a 600 B frame at 4 KiB holds a 5,120 B block.
/// Whole units get a naturally aligned block. By the size classes of
/// mimalloc v3 (`mi_bin`), that block is the buffer part of
/// [`Frozen::allocation_size`] up to 32 KiB, and above that it adds less
/// than a quarter.
///
/// `capacity` is what [`IoBufMut::buf_capacity`] reports: the requested size,
/// not the block. A compio read fills exactly that many bytes, so a framed
/// read never takes the next frame into the rest of the block.
///
/// Invariant: `inner.len() <= capacity <= inner.capacity()`.
#[derive(Debug)]
pub struct Owned<const ALIGN: usize = 4096> {
    inner: AVec<u8, ConstAlign<ALIGN>>,
    capacity: usize,
    slot: Option<Box<ControlBlock<ALIGN>>>,
}

impl<const ALIGN: usize> Drop for Owned<ALIGN> {
    fn drop(&mut self) {
        if let Some(mut slot) = self.slot.take() {
            slot.storage = self.take_inner();
            slot.release();
        }
    }
}

impl<const ALIGN: usize> From<AVec<u8, ConstAlign<ALIGN>>> for Owned<ALIGN> {
    fn from(vec: AVec<u8, ConstAlign<ALIGN>>) -> Self {
        Self {
            capacity: vec.capacity(),
            inner: vec,
            slot: None,
        }
    }
}

// Not derived: `AVec::clone` allocates `len` bytes, below a copied `capacity`.
impl<const ALIGN: usize> Clone for Owned<ALIGN> {
    fn clone(&self) -> Self {
        Self::copy_from_slice(self.as_slice())
    }
}

impl<const ALIGN: usize> From<Owned<ALIGN>> for AVec<u8, ConstAlign<ALIGN>> {
    fn from(mut value: Owned<ALIGN>) -> Self {
        if value.slot.is_some() {
            return Self::from_slice(ALIGN, value.as_slice());
        }
        value.take_inner()
    }
}

/// The front of a split buffer: uniquely owned and writable.
///
/// It may share the allocation of the [`Frozen`] tail it was split from, and
/// [`Self::try_coalesce_with`] merges the two into one buffer again.
pub struct Prefix<const ALIGN: usize> {
    inner: Extent<ALIGN>,
}

#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "the control block counts its views atomically, and the prefix is the only \
              view of its bytes"
)]
unsafe impl<const ALIGN: usize> Send for Prefix<ALIGN> {}

impl<const ALIGN: usize> Prefix<ALIGN> {
    /// Adopts an aligned vector as a prefix with an allocation of its own.
    #[must_use]
    pub fn from_aligned_vec(vec: AVec<u8, ConstAlign<ALIGN>>) -> Self {
        Self {
            inner: Owned::from(vec).into_extent(),
        }
    }

    /// The bytes of the prefix.
    #[must_use]
    pub const fn as_slice(&self) -> &[u8] {
        self.inner.as_slice()
    }

    /// The bytes of the prefix, writable. The window of the tail does not
    /// overlap it.
    pub const fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { self.inner.as_mut_slice() }
    }

    /// Turns the prefix into a read-only [`Frozen`] view of the same bytes.
    #[must_use]
    pub fn freeze(self) -> Frozen<ALIGN> {
        Frozen::from(self.inner)
    }

    /// Whether the prefix and `tail` share one allocation, as after
    /// [`Owned::split_at`].
    #[must_use]
    pub fn aliases(&self, tail: &Frozen<ALIGN>) -> bool {
        std::ptr::addr_eq(self.inner.ctrlb.as_ptr(), tail.inner.ctrlb.as_ptr())
    }

    /// Whether [`Self::try_coalesce_with`] merges with `tail`: no other view
    /// holds the allocation of `tail`, and `tail` starts right after where
    /// the prefix bytes go.
    #[must_use]
    pub fn can_coalesce_with(&self, tail: &Frozen<ALIGN>) -> bool {
        let required = if self.inner.ctrlb == tail.inner.ctrlb {
            2
        } else {
            1
        };
        // SAFETY: the tail holds a live reference. Its storage never moves.
        let storage = unsafe { &tail.inner.ctrlb.as_ref().storage };
        extent_ref_count(&tail.inner) == required
            && storage.as_ptr().wrapping_add(self.inner.len) == tail.inner.ptr.as_ptr()
    }

    /// Merges the prefix back in front of `tail` into one frozen buffer in the
    /// allocation of `tail`. A prefix with an allocation of its own is copied
    /// into the room in front of `tail`.
    ///
    /// # Errors
    ///
    /// Returns both parts unchanged when [`Self::can_coalesce_with`] is false.
    pub fn try_coalesce_with(
        self,
        mut tail: Frozen<ALIGN>,
    ) -> Result<Frozen<ALIGN>, (Self, Frozen<ALIGN>)> {
        if !self.can_coalesce_with(&tail) {
            return Err((self, tail));
        }
        let prefix = self.inner;
        // SAFETY: the unique tail starts exactly prefix.len bytes from the
        // base. A separate prefix owns disjoint storage. A shared prefix is
        // already in place. Keep the tail's control block, lease and permit.
        unsafe {
            let base = tail.inner.ptr.sub(prefix.len);
            if prefix.ctrlb != tail.inner.ctrlb {
                base.copy_from_nonoverlapping(prefix.ptr, prefix.len);
            }
            tail.inner.ptr = base;
        }
        tail.inner.len += prefix.len;
        Ok(tail)
    }
}

impl<const ALIGN: usize> Owned<ALIGN> {
    /// A buffer of `len` zero bytes.
    #[must_use]
    pub fn zeroed(len: usize) -> Self {
        let mut owned = Self::with_capacity(len);
        owned.inner.resize(len, 0);
        owned
    }

    /// Allocate a buffer with `capacity` reserved bytes and `len == 0`.
    /// Intended for use with compio's [`IoBufMut`] read path: the caller
    /// hands the `Owned` to `read_exact`, which fills it in-place and
    /// advances the length via [`SetLen::set_len`].
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: AVec::with_capacity(ALIGN, whole_units::<ALIGN>(capacity)),
            capacity,
            slot: None,
        }
    }

    /// A buffer that holds a copy of `data`.
    #[must_use]
    pub fn copy_from_slice(data: &[u8]) -> Self {
        let mut owned = Self::with_capacity(data.len());
        owned.inner.extend_from_slice(data);
        owned
    }

    /// The initialized bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.inner
    }

    /// Capacity of the allocation retained when this buffer is frozen.
    #[must_use]
    pub fn backing_capacity(&self) -> usize {
        self.inner.capacity()
    }

    /// The initialized bytes, writable.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.inner
    }

    /// Appends `bytes`. A full allocation grows to whole alignment units, at
    /// least twice its size.
    pub fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.grow_allocation(bytes.len(), Growth::Amortized);
        self.inner.extend_from_slice(bytes);
        self.capacity = self.capacity.max(self.inner.len());
    }

    /// Shortens the buffer to `len` bytes. The allocation and the reported
    /// capacity stay.
    pub fn truncate(&mut self, len: usize) {
        self.inner.truncate(len);
    }

    /// Splits the buffer, without a copy, into a writable prefix of the first
    /// `split_at` bytes and a frozen tail of the rest, in the one allocation.
    ///
    /// # Panics
    ///
    /// Panics if `split_at` is past the length.
    #[must_use]
    pub fn split_at(self, split_at: usize) -> (Prefix<ALIGN>, Frozen<ALIGN>) {
        assert!(split_at <= self.inner.len());

        let mut inner = self.into_extent();
        let tail = Frozen::from(inner.clone()).into_slice(split_at..);
        inner.len = split_at;
        (Prefix { inner }, tail)
    }

    fn take_inner(&mut self) -> AVec<u8, ConstAlign<ALIGN>> {
        mem::replace(&mut self.inner, AVec::new(ALIGN))
    }

    fn into_extent(mut self) -> Extent<ALIGN> {
        let mut slot = self
            .slot
            .take()
            .unwrap_or_else(|| Box::new(ControlBlock::new(Weak::new())));
        slot.storage = self.take_inner();
        slot.capacity = slot.storage.capacity();
        *slot.ref_count.get_mut() = 1;
        Extent {
            ptr: NonNull::from(slot.storage.as_mut_slice()).cast(),
            len: slot.storage.len(),
            ctrlb: Box::into_non_null(slot),
        }
    }

    /// Raise `capacity` to `len + additional` unless it already covers it.
    fn reserve_capacity(&mut self, additional: usize, growth: Growth) {
        if self.capacity - self.inner.len() >= additional {
            return;
        }
        self.grow_allocation(additional, growth);
        self.capacity = self.inner.len() + additional;
    }

    /// Make room for `additional` more bytes in an allocation of whole units.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "`Growth` is a fieldless enum that costs nothing to move, and `&Growth` \
                  would change the signature and add a borrow for no gain"
    )]
    fn grow_allocation(&mut self, additional: usize, growth: Growth) {
        let len = self.inner.len();
        // A saturated size makes `AVec` panic on the overflow, as it does
        // for any request above `isize::MAX`.
        let required = len.saturating_add(additional);
        if required <= self.inner.capacity() {
            return;
        }
        let target = match growth {
            Growth::Exact => required,
            Growth::Amortized => required.max(2 * self.inner.capacity()),
        };
        if self.slot.is_some() {
            let mut grown = Self::with_capacity(target);
            grown.inner.extend_from_slice(self.as_slice());
            grown.capacity = self.capacity;
            *self = grown;
        } else {
            self.inner.reserve_exact(whole_units::<ALIGN>(target) - len);
        }
    }
}

/// How an `Owned` grows past its allocation, as `AVec::reserve_exact` and
/// `AVec::reserve` do.
enum Growth {
    Exact,
    Amortized,
}

impl<const ALIGN: usize> AsRef<[u8]> for Owned<ALIGN> {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

// SAFETY contract for the compio IO buf impls below:
// * `as_init` returns the initialized prefix (len bytes).
// * `as_uninit` returns the first `capacity` bytes of the allocation, which
//   the invariant of `Owned` keeps inside it; compio writes bytes into it
//   during reads and THEN calls `SetLen::set_len` to advance the
//   initialized region, which is exactly what `AVec::set_len` expects.
// * `buf_capacity` is the requested `capacity`, not the allocation.
impl<const ALIGN: usize> IoBuf for Owned<ALIGN> {
    fn as_init(&self) -> &[u8] {
        self.inner.as_slice()
    }
}

impl<const ALIGN: usize> IoBufMut for Owned<ALIGN> {
    fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
        let ptr = self.inner.as_mut_ptr().cast::<MaybeUninit<u8>>();
        unsafe { slice::from_raw_parts_mut(ptr, self.capacity) }
    }

    fn buf_capacity(&mut self) -> usize {
        self.capacity
    }

    fn reserve(&mut self, len: usize) -> Result<(), ReserveError> {
        self.reserve_capacity(len, Growth::Amortized);
        Ok(())
    }

    fn reserve_exact(&mut self, len: usize) -> Result<(), ReserveExactError> {
        self.reserve_capacity(len, Growth::Exact);
        Ok(())
    }
}

impl<const ALIGN: usize> SetLen for Owned<ALIGN> {
    unsafe fn set_len(&mut self, len: usize) {
        debug_assert!(len <= self.capacity, "set_len past the reported capacity");
        unsafe { self.inner.set_len(len) };
    }
}

impl<const ALIGN: usize> Prefix<ALIGN> {
    /// A prefix that holds a copy of `src`, in an allocation of its own.
    #[must_use]
    pub fn copy_from_slice(src: &[u8]) -> Self {
        Self {
            inner: Extent::copy_from_slice(src),
        }
    }

    /// The number of bytes.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.inner.len
    }

    /// Whether the prefix holds no bytes.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.inner.len == 0
    }
}

impl<const ALIGN: usize> Clone for Prefix<ALIGN> {
    fn clone(&self) -> Self {
        Self {
            inner: Extent::copy_from_slice(self.inner.as_slice()),
        }
    }
}

impl<const ALIGN: usize> std::fmt::Debug for Prefix<ALIGN> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Prefix").field("len", &self.len()).finish()
    }
}

impl<const ALIGN: usize> Deref for Prefix<ALIGN> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.inner.as_slice()
    }
}

impl<const ALIGN: usize> DerefMut for Prefix<ALIGN> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

/// A read-only view of a window of an aligned allocation.
///
/// Clones and slices share the allocation through an atomic reference count,
/// and the last view releases it to the allocator or frees it.
#[derive(Clone)]
pub struct Frozen<const ALIGN: usize> {
    inner: Extent<ALIGN>,
    // A reply owns its charge independently of the journal view that it
    // borrowed. The transport can keep a single slice after dropping the frame.
    permit: Option<Arc<BytePermit>>,
}

const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<Arc<BytePermit>>();
};

// SAFETY: shared views only read the bytes and the reference count is atomic.
#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "the control block counts its views atomically, and no view writes the bytes"
)]
unsafe impl<const ALIGN: usize> Send for Frozen<ALIGN> {}

impl<const ALIGN: usize> From<Extent<ALIGN>> for Frozen<ALIGN> {
    fn from(inner: Extent<ALIGN>) -> Self {
        Self {
            inner,
            permit: None,
        }
    }
}

impl<const ALIGN: usize> From<Owned<ALIGN>> for Frozen<ALIGN> {
    fn from(value: Owned<ALIGN>) -> Self {
        Self::from(value.into_extent())
    }
}

impl<const ALIGN: usize> Frozen<ALIGN> {
    /// Keep a byte reservation until the last clone or slice of this view drops.
    pub fn hold_permit(&mut self, permit: Arc<BytePermit>) {
        debug_assert!(self.permit.is_none(), "view already has a byte permit");
        self.permit = Some(permit);
    }

    /// A rewritten frame must keep the original reservation alive too.
    #[must_use]
    pub const fn permit(&self) -> Option<&Arc<BytePermit>> {
        self.permit.as_ref()
    }

    /// A leased view keeps its original return handle even after shard shutdown.
    #[must_use]
    pub fn is_leased(&self) -> bool {
        // SAFETY: the handle only changes after the last view drops.
        let idle = unsafe { &self.inner.ctrlb.as_ref().idle };
        !Weak::ptr_eq(idle, &Weak::new())
    }

    /// Bytes pinned by this view, including its allocation's control block.
    #[must_use]
    pub const fn allocation_bytes(&self) -> usize {
        self.backing_capacity()
            .saturating_add(size_of::<ControlBlock<ALIGN>>())
    }

    /// Identity of the backing allocation, equal for every view that
    /// [`Self::shares_allocation`] with this one. A live view keeps the
    /// allocation, so the identity cannot be reused while one exists.
    #[must_use]
    pub fn allocation_id(&self) -> usize {
        self.inner.ctrlb.as_ptr().addr()
    }

    /// The bytes of the window.
    #[must_use]
    pub const fn as_slice(&self) -> &[u8] {
        self.inner.as_slice()
    }

    /// Whether `self` and `other` refcount the same backing allocation,
    /// regardless of their sliced windows. Any hit keeps the whole
    /// allocation alive, not just the window.
    #[must_use]
    pub fn shares_allocation(&self, other: &Self) -> bool {
        self.inner.ctrlb == other.inner.ctrlb
    }

    /// Capacity of the retained backing buffer, unaffected by slices or truncation.
    #[must_use]
    pub const fn backing_capacity(&self) -> usize {
        // This extent holds a reference to the control block; capacity is immutable.
        unsafe { self.inner.ctrlb.as_ref().capacity }
    }

    /// Aligned backing storage and its control block, including empty extents.
    /// Returns `None` when the requested allocation cannot be represented.
    #[must_use]
    pub fn allocation_size(capacity: usize) -> Option<usize> {
        Layout::from_size_align(capacity, ALIGN)
            .ok()?
            .pad_to_align()
            .size()
            .checked_add(size_of::<ControlBlock<ALIGN>>())
    }

    /// Splits the view into a prefix that copies the first `split_at` bytes
    /// and a frozen tail of the rest, which keeps the allocation.
    ///
    /// # Panics
    ///
    /// Panics if `split_at` is past the length.
    #[must_use]
    pub fn split_at(self, split_at: usize) -> (Prefix<ALIGN>, Self) {
        assert!(split_at <= self.inner.len);

        let prefix = Prefix::copy_from_slice(&self.inner.as_slice()[..split_at]);

        let mut tail = self.inner;
        tail.ptr = unsafe { NonNull::new_unchecked(tail.ptr.as_ptr().add(split_at)) };
        tail.len -= split_at;

        (
            prefix,
            Self {
                inner: tail,
                permit: self.permit,
            },
        )
    }

    /// A view of `range` within this window, in the same allocation.
    ///
    /// # Panics
    ///
    /// Panics if `range` is not within the window.
    #[must_use]
    pub fn slice(&self, range: impl RangeBounds<usize>) -> Self {
        self.clone().into_slice(range)
    }

    /// Narrow this view without taking another reference to its allocation.
    ///
    /// # Panics
    /// Panics if `range` is not within the window.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "an inclusive end of `usize::MAX` is past every window, so it panics as the \
                  bound checks below do"
    )]
    pub fn into_slice(mut self, range: impl RangeBounds<usize>) -> Self {
        let begin = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => n + 1,
            Bound::Unbounded => 0,
        };

        let end = match range.end_bound() {
            Bound::Included(&n) => n.checked_add(1).expect("out of range"),
            Bound::Excluded(&n) => n,
            Bound::Unbounded => self.len(),
        };

        assert!(begin <= self.len());
        assert!(begin <= end);
        assert!(end <= self.len());

        let ptr = unsafe { NonNull::new_unchecked(self.inner.ptr.as_ptr().add(begin)) };
        self.inner.ptr = ptr;
        self.inner.len = end - begin;
        self
    }

    /// The number of bytes in the window.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.inner.len
    }

    /// Whether the window holds no bytes.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.inner.len == 0
    }
}

impl<const ALIGN: usize> std::fmt::Debug for Frozen<ALIGN> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Frozen").field("len", &self.len()).finish()
    }
}

impl<const ALIGN: usize> Deref for Frozen<ALIGN> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<const ALIGN: usize> AsRef<[u8]> for Frozen<ALIGN> {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl<const ALIGN: usize> IoBuf for Frozen<ALIGN> {
    fn as_init(&self) -> &[u8] {
        self.as_slice()
    }
}

#[derive(Debug)]
#[repr(align(64))]
struct ControlBlock<const ALIGN: usize> {
    ref_count: AtomicUsize,
    storage: AVec<u8, ConstAlign<ALIGN>>,
    capacity: usize,
    idle: Weak<Idle<ALIGN>>,
}

impl<const ALIGN: usize> ControlBlock<ALIGN> {
    fn new(idle: Weak<Idle<ALIGN>>) -> Self {
        Self {
            ref_count: AtomicUsize::new(0),
            storage: AVec::new(ALIGN),
            capacity: 0,
            idle,
        }
    }

    fn release(mut self: Box<Self>) {
        if let Some(idle) = mem::take(&mut self.idle).upgrade() {
            // A full queue or a stopped shard frees both allocations.
            drop(idle.push(self));
        }
    }
}

struct Extent<const ALIGN: usize> {
    pub(crate) ptr: NonNull<u8>,
    pub(crate) len: usize,
    ctrlb: NonNull<ControlBlock<ALIGN>>,
}

impl<const ALIGN: usize> Drop for Extent<ALIGN> {
    fn drop(&mut self) {
        unsafe { release_control_block_w_allocation::<ALIGN>(self.ctrlb) }
    }
}

impl<const ALIGN: usize> Extent<ALIGN> {
    pub(crate) const fn as_slice(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    pub(crate) const unsafe fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }

    pub(crate) fn copy_from_slice(src: &[u8]) -> Self {
        Owned::<ALIGN>::copy_from_slice(src).into_extent()
    }
}

impl<const ALIGN: usize> Clone for Extent<ALIGN> {
    fn clone(&self) -> Self {
        let _: usize = unsafe {
            self.ctrlb
                .as_ref()
                .ref_count
                .fetch_add(1, Ordering::Relaxed)
        };
        Self {
            ptr: self.ptr,
            len: self.len,
            ctrlb: self.ctrlb,
        }
    }
}

/// `bytes` rounded up to whole alignment units. Past `usize::MAX` it
/// saturates, and `AVec` then panics on the size.
fn whole_units<const ALIGN: usize>(bytes: usize) -> usize {
    bytes.checked_next_multiple_of(ALIGN).unwrap_or(usize::MAX)
}

fn extent_ref_count<const ALIGN: usize>(extent: &Extent<ALIGN>) -> usize {
    unsafe { extent.ctrlb.as_ref().ref_count.load(Ordering::Acquire) }
}

/// # Safety
///
/// The caller gives up one live reference and must not use it again.
unsafe fn release_control_block_w_allocation<const ALIGN: usize>(
    ctrlb: NonNull<ControlBlock<ALIGN>>,
) {
    // SAFETY: this extent owns a reference until the decrement.
    let old = unsafe { ctrlb.as_ref() }
        .ref_count
        .fetch_sub(1, Ordering::Release);
    assert!(old > 0, "control block refcount underflow");
    if old == 1 {
        fence(Ordering::Acquire);
        // SAFETY: all earlier releases precede the fence. No other view
        // can access the box or its storage after the final decrement.
        unsafe { Box::from_raw(ctrlb.as_ptr()) }.release();
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;

    // Smaller alignment keeps the per-test Miri allocation footprint low while
    // exercising the same control-block + atomic-refcount + pointer-arithmetic
    // logic as the production `MESSAGE_ALIGN = 4096`.
    const A: usize = 64;

    fn owned(data: &[u8]) -> Owned<A> {
        Owned::<A>::copy_from_slice(data)
    }

    #[test]
    fn prefix_from_aligned_vec_roundtrip() {
        let mut v: AVec<u8, ConstAlign<A>> = AVec::new(A);
        v.extend_from_slice(b"abc");
        let prefix = Prefix::<A>::from_aligned_vec(v);
        assert_eq!(prefix.as_slice(), b"abc");
    }

    #[test]
    fn owned_extend_from_slice_fills_reserved_capacity_in_place() {
        let mut o: Owned<A> = Owned::with_capacity(6);
        let capacity = o.buf_capacity();
        o.extend_from_slice(b"abc");
        o.extend_from_slice(b"def");
        assert_eq!(o.as_slice(), b"abcdef");
        assert_eq!(o.buf_capacity(), capacity);
    }

    #[test]
    fn owned_allocates_whole_alignment_units() {
        let odd = [7u8; A + 1];
        let mut extended = Owned::<A>::with_capacity(1);
        extended.extend_from_slice(&odd);
        let mut reserved = Owned::<A>::with_capacity(1);
        IoBufMut::reserve(&mut reserved, odd.len()).unwrap();
        let original = owned(&odd);
        let allocations = [
            Owned::<A>::with_capacity(odd.len()).backing_capacity(),
            Owned::<A>::zeroed(odd.len()).backing_capacity(),
            original.clone().backing_capacity(),
            original.backing_capacity(),
            extended.backing_capacity(),
            reserved.backing_capacity(),
            Prefix::<A>::copy_from_slice(&odd)
                .freeze()
                .backing_capacity(),
        ];
        assert_eq!(allocations, [2 * A; 7]);
        assert_eq!(Owned::<A>::zeroed(0).backing_capacity(), 0);
    }

    #[test]
    fn owned_reports_the_requested_capacity_and_grows_it_inside_the_block() {
        const HEADER: usize = 16;
        const BODY: usize = 24;
        let mut o = Owned::<A>::with_capacity(HEADER);
        assert_eq!(o.as_uninit().len(), HEADER);
        o.extend_from_slice(&[1; HEADER]);
        let block = o.as_slice().as_ptr();

        IoBufMut::reserve_exact(&mut o, BODY).unwrap();
        assert_eq!(o.buf_capacity(), HEADER + BODY);
        assert_eq!(o.as_uninit().len(), HEADER + BODY);
        assert_eq!(
            o.as_slice().as_ptr(),
            block,
            "a body that fits must keep the block"
        );

        IoBufMut::reserve_exact(&mut o, A).unwrap();
        assert_eq!(o.buf_capacity(), HEADER + A);
        assert_eq!(o.backing_capacity(), 2 * A);
    }

    //  Owned::split_at: shared control block / disjoint views

    #[test]
    fn owned_split_at_shares_ctrlb() {
        let o = owned(b"abcdefgh");
        let (prefix, tail) = o.split_at(4);
        assert!(
            prefix.aliases(&tail),
            "Owned::split_at must produce halves sharing one control block",
        );
    }

    #[test]
    fn owned_split_drop_prefix_first_keeps_tail_valid() {
        let o = owned(b"hello world");
        let (prefix, tail) = o.split_at(5);
        drop(prefix);
        // refcount went 2 -> 1; tail's ctrlb / allocation must still be live.
        assert_eq!(tail.as_slice(), b" world");
    }

    #[test]
    fn owned_split_drop_tail_first_keeps_prefix_mutable() {
        let o = owned(b"hello world");
        let (mut prefix, tail) = o.split_at(5);
        drop(tail);
        assert_eq!(prefix.as_slice(), b"hello");
        prefix.as_mut_slice()[0] = b'H';
        assert_eq!(prefix.as_slice(), b"Hello");
    }

    #[test]
    fn owned_split_disjoint_mut_does_not_corrupt_alias() {
        // Mutate the prefix in-place while a frozen tail still aliases the
        // same allocation. Tree-borrows must accept disjoint child accesses.
        let o = owned(b"abcdefgh");
        let (mut prefix, tail) = o.split_at(4);
        prefix.as_mut_slice().copy_from_slice(b"WXYZ");
        assert_eq!(prefix.as_slice(), b"WXYZ");
        assert_eq!(tail.as_slice(), b"efgh");
    }

    //  Frozen::clone: refcount round-trip

    #[test]
    fn frozen_clone_independent_drop() {
        let f1: Frozen<A> = owned(b"hello").into();
        let f2 = f1.clone();
        let f3 = f1.clone();
        drop(f1);
        assert_eq!(f2.as_slice(), b"hello");
        drop(f2);
        assert_eq!(f3.as_slice(), b"hello");
    }

    //  Frozen::slice: aliased view, parent-independent lifetime

    fn fslice<R: std::ops::RangeBounds<usize>>(f: &Frozen<A>, range: R) -> Frozen<A> {
        f.slice(range)
    }

    #[test]
    fn frozen_slice_survives_parent_drop() {
        let f: Frozen<A> = owned(b"abcdefgh").into();
        let s = fslice(&f, 2..6);
        drop(f);
        assert_eq!(s.as_slice(), b"cdef");
    }

    #[test]
    fn frozen_slices_retain_the_full_backing_capacity() {
        const CAPACITY: usize = 8192;
        let mut backing = Owned::<A>::with_capacity(CAPACITY);
        backing.extend_from_slice(b"payload");
        let capacity = backing.inner.capacity();
        let frozen = Frozen::from(backing);
        let slice = Frozen::slice(&frozen, 1..2);
        let empty = Frozen::slice(&frozen, ..0);
        assert!(capacity >= CAPACITY);
        assert_eq!(frozen.backing_capacity(), capacity);
        assert_eq!(slice.backing_capacity(), capacity);
        assert_eq!(empty.backing_capacity(), capacity);
        drop(frozen);
        assert_eq!(slice.backing_capacity(), capacity);
        assert_eq!(slice.as_slice(), b"a");
    }

    #[test]
    fn frozen_slice_chain_outlives_intermediates() {
        let f: Frozen<A> = owned(b"abcdefgh").into();
        let s1 = fslice(&f, 2..7); // "cdefg"
        let s2 = fslice(&s1, 1..4); // "def"
        drop(f);
        drop(s1);
        assert_eq!(s2.as_slice(), b"def");
    }

    //  coalesce: shared-ctrlb path (refcount == 2)

    #[test]
    fn coalesce_shared_ctrlb_succeeds() {
        let o = owned(b"hello world");
        let (prefix, tail) = o.split_at(5);
        assert!(prefix.can_coalesce_with(&tail));
        let merged = prefix.try_coalesce_with(tail).expect("coalesce");
        assert_eq!(merged.as_slice(), b"hello world");
    }

    #[test]
    fn coalesce_shared_ctrlb_blocked_by_extra_clone() {
        let o = owned(b"hello world");
        let (prefix, tail) = o.split_at(5);
        let extra = tail.clone(); // refcount 2 -> 3 (prefix + tail + extra)
        let result = prefix.try_coalesce_with(tail);
        assert!(
            result.is_err(),
            "shared-ctrlb coalesce must require refcount == 2",
        );
        let _ = extra;
    }

    //  coalesce: separate-ctrlb path (refcount == 1, offset matches)

    #[test]
    fn coalesce_separate_ctrlb_succeeds_and_overwrites_prefix_region() {
        let f: Frozen<A> = owned(b"abcdefgh").into();
        let (mut prefix, tail) = f.split_at(3);
        // prefix lives in its own allocation; mutate it before coalescing.
        prefix.as_mut_slice().copy_from_slice(b"XYZ");
        assert!(prefix.can_coalesce_with(&tail));
        let merged = prefix.try_coalesce_with(tail).expect("coalesce");
        assert_eq!(merged.as_slice(), b"XYZdefgh");
    }

    #[test]
    fn coalesce_separate_ctrlb_blocked_by_extra_tail_clone() {
        let f: Frozen<A> = owned(b"abcdefgh").into();
        let (prefix, tail) = f.split_at(3);
        let extra = tail.clone(); // tail refcount 1 -> 2; separate-ctrlb path requires 1
        let result = prefix.try_coalesce_with(tail);
        assert!(result.is_err());
        let _ = extra;
    }

    #[test]
    fn coalesce_separate_ctrlb_blocked_by_offset_mismatch() {
        // Re-slice the tail forward so its offset_from_base no longer matches
        // the prefix length. The separate-ctrlb path must reject this.
        let f: Frozen<A> = owned(b"abcdefgh").into();
        let (prefix, tail) = f.split_at(3);
        let resliced = fslice(&tail, 2..); // offset_from_base = 5, prefix.len = 3
        drop(tail); // bring resliced refcount back to 1
        let result = prefix.try_coalesce_with(resliced);
        assert!(result.is_err());
    }

    //  IoBufMut / SetLen plumbing through MaybeUninit

    #[test]
    fn owned_set_len_after_uninit_writes() {
        let mut o: Owned<A> = Owned::with_capacity(64);
        let cap = o.buf_capacity();
        assert!(cap >= 64);
        {
            let uninit = o.as_uninit();
            for (i, slot) in uninit.iter_mut().take(8).enumerate() {
                slot.write(u8::try_from(i).unwrap());
            }
        }
        // SAFETY: 8 bytes were just initialized via the uninit slice above.
        unsafe { o.set_len(8) };
        assert_eq!(o.as_slice(), &[0, 1, 2, 3, 4, 5, 6, 7]);
    }

    //  Concurrent clone/drop: validates atomic ordering on refcount

    #[test]
    fn frozen_clone_drop_concurrently() {
        let f: Frozen<A> = owned(b"shared payload").into();
        let mut handles = Vec::new();
        for _ in 0..4 {
            let f_thread = f.clone();
            handles.push(std::thread::spawn(move || {
                let a = f_thread.clone();
                let b = f_thread.clone();
                assert_eq!(a.as_slice(), b"shared payload");
                assert_eq!(b.as_slice(), b"shared payload");
                drop(a);
                drop(b);
                drop(f_thread);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(f.as_slice(), b"shared payload");
    }

    //  Concurrent atomics on a shared control block
    //
    // Three handles share one control block: `prefix` and `tail` (returned
    // by `Owned::split_at`) plus a clone `extra` held by another thread.
    // Refcount starts at 3. The other thread drops `extra` (Release
    // fetch_sub: 3 -> 2); the calling thread races a `try_coalesce_with`
    // (Acquire load of the same refcount).
    //
    // `prefix` and `tail` are passed to `try_coalesce_with` by value, so
    // the only refcount transition the calling thread does NOT cause is
    // `extra`'s drop. The two values the calling thread can observe in
    // `can_coalesce_with` are:
    //   - refcount = 3 → shared-ctrlb gate fails → Err((prefix, tail))
    //   - refcount = 2 → gate passes → merge fires → Ok(merged)
    // Both outcomes must be sound and produce the correct bytes; Miri's
    // tree-borrows + race detector validates the Release/Acquire pairing.
    #[test]
    fn concurrent_coalesce_with_dropping_clone() {
        use std::sync::{Arc, Barrier};

        // Few iterations: Miri scales poorly with thread count and loop
        // depth, but its scheduler explores some interleavings each run.
        for _ in 0..4 {
            let o = owned(b"hello world");
            let (prefix, tail) = o.split_at(5);
            let extra = tail.clone(); // refcount: 2 -> 3

            let barrier = Arc::new(Barrier::new(2));
            let b_thread = Arc::clone(&barrier);

            let handle = std::thread::spawn(move || {
                b_thread.wait();
                drop(extra); // refcount: 3 -> 2 (interleaving varies)
            });

            barrier.wait();
            let result = prefix.try_coalesce_with(tail);
            handle.join().unwrap();
            match result {
                Ok(merged) => {
                    // `extra` dropped before our `can_coalesce` load
                    // (observed refcount = 2): shared-ctrlb merge fired
                    // and recovered the original 11-byte buffer.
                    assert_eq!(merged.as_slice(), b"hello world");
                }
                Err((prefix, tail)) => {
                    // `extra` still alive at our `can_coalesce` load
                    // (observed refcount = 3): merge declined, both
                    // halves returned with their original contents.
                    assert_eq!(prefix.as_slice(), b"hello");
                    assert_eq!(tail.as_slice(), b" world");
                    // The racing drop has completed by now (we joined
                    // above), so refcount is 2 and a retry from the
                    // same caller must succeed.
                    let merged = prefix
                        .try_coalesce_with(tail)
                        .expect("retry after racing drop must succeed");
                    assert_eq!(merged.as_slice(), b"hello world");
                }
            }
        }
    }

    //  Drop-on-panic: destructors must clean up under unwinding
    //
    // Miri's leak detector checks the allocations on unwind.
    #[test]
    fn drop_on_panic_with_active_iobuf_does_not_leak() {
        let result = std::panic::catch_unwind(|| {
            let o = owned(b"abcd");
            let (prefix, tail) = o.split_at(2);
            let frozen: Frozen<A> = owned(b"xyz").into();
            let clone = frozen.clone();
            // Anchor each binding with a positive content check so the
            // test would not pass for the wrong reason if a future
            // refactor silently elided one of the four values: the
            // corresponding `assert_eq!` would fail to compile (the
            // identifier disappears) and surface the regression. Without
            // these anchors, an elided value also elides its allocation
            // and Miri's leak detector stays satisfied.
            assert_eq!(prefix.as_slice(), b"ab");
            assert_eq!(tail.as_slice(), b"cd");
            assert_eq!(frozen.as_slice(), b"xyz");
            assert_eq!(clone.as_slice(), b"xyz");
            // Bind everything in a tuple so all four destructors run
            // during unwinding; each decrements one of two control
            // blocks and Miri verifies the buffers are released.
            let _keep = (prefix, tail, frozen, clone);
            panic!("simulated user-code panic");
        });
        assert!(result.is_err());
    }

    //  Boundary splits: Owned::split_at(0) and Owned::split_at(len)
    //
    // At split_at(0): prefix.len == 0, tail.ptr aliases base.
    // At split_at(len): prefix.len == len, tail.ptr is one-past-end with len 0.
    // Both must round-trip through try_coalesce_with cleanly.

    #[test]
    fn coalesce_after_owned_split_at_zero_round_trips() {
        let o = owned(b"hello");
        let (prefix, tail) = o.split_at(0);
        assert!(prefix.is_empty());
        assert_eq!(tail.as_slice(), b"hello");
        let merged = prefix.try_coalesce_with(tail).expect("coalesce");
        assert_eq!(merged.as_slice(), b"hello");
    }

    #[test]
    fn coalesce_after_owned_split_at_full_len_round_trips() {
        let o = owned(b"hello");
        let (prefix, tail) = o.split_at(5);
        assert_eq!(prefix.as_slice(), b"hello");
        assert!(tail.is_empty());
        let merged = prefix.try_coalesce_with(tail).expect("coalesce");
        assert_eq!(merged.as_slice(), b"hello");
    }

    #[test]
    fn given_a_lease_when_the_last_view_drops_abroad_should_return_one_empty_slot() {
        const REQUEST: usize = BLOCK_SIZE + 1;
        let allocator = MessageAllocator::new(REQUEST, 2).unwrap();
        let mut block = allocator.checkout();
        let base = block.as_slice().as_ptr();
        assert!(base.addr().is_multiple_of(BLOCK_SIZE));
        assert_eq!(block.buf_capacity(), REQUEST);
        block.extend_from_slice(b"payload");
        let frozen = Frozen::from(block);
        let id = frozen.allocation_id();
        let view = Frozen::slice(&frozen, 1..);
        assert!(view.is_leased());
        assert_eq!(allocator.payload_bytes(), (2 * BLOCK_SIZE, 0));
        drop(frozen);
        assert!(allocator.try_checkout().is_none());
        let other = allocator.checkout();
        assert_ne!(other.as_slice().as_ptr(), base);
        std::thread::spawn(move || {
            assert_eq!(view.as_slice(), b"ayload");
            drop(view);
        })
        .join()
        .unwrap();

        assert_eq!(allocator.payload_bytes(), (2 * BLOCK_SIZE, 2 * BLOCK_SIZE));
        let mut recycled = allocator.try_checkout().unwrap();
        assert!(allocator.try_checkout().is_none());
        assert_eq!(recycled.as_slice().as_ptr(), base);
        assert_eq!(recycled.as_slice(), b"");
        assert_eq!(recycled.as_uninit().len(), REQUEST);
        assert_eq!(Frozen::from(recycled).allocation_id(), id);
        drop(allocator);
        assert!(Frozen::from(other).is_leased());
    }

    #[test]
    fn given_a_leased_tail_when_coalesced_should_keep_its_permit_and_window() {
        let allocator = MessageAllocator::new(BLOCK_SIZE, 1).unwrap();
        let mut block = allocator.checkout();
        block.extend_from_slice(b"abcdefgh");
        let budget = crate::disk_io::ByteBudget::new(1);
        let mut frozen = Frozen::from(block);
        frozen.hold_permit(Arc::new(budget.try_acquire(1).unwrap()));
        let id = frozen.allocation_id();
        let (mut prefix, tail) = frozen.into_slice(..6).split_at(3);
        prefix.copy_from_slice(b"xyz");
        let extra = tail.clone();
        let (prefix, tail) = prefix.try_coalesce_with(tail).unwrap_err();
        assert_eq!(tail.as_slice(), b"def");
        drop(extra);
        let merged = prefix.try_coalesce_with(tail).unwrap();
        assert_eq!(merged.as_slice(), b"xyzdef");
        assert_eq!(merged.allocation_id(), id);
        assert_eq!(budget.used(), 1);
        assert!(allocator.try_checkout().is_none());
        drop(allocator);
        drop(merged);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn given_a_leased_block_when_grown_or_extracted_should_detach_the_payload() {
        let allocator = MessageAllocator::new(BLOCK_SIZE, 1).unwrap();
        let mut leased = allocator.checkout();
        leased.extend_from_slice(b"abc");
        let base = leased.as_slice().as_ptr();
        let copy = leased.clone();
        assert_ne!(copy.as_slice().as_ptr(), base);
        drop(copy);
        assert!(allocator.try_checkout().is_none());
        IoBufMut::reserve_exact(&mut leased, BLOCK_SIZE).unwrap();
        assert_eq!(leased.as_slice(), b"abc");
        assert_ne!(leased.as_slice().as_ptr(), base);
        assert!(!Frozen::from(leased).is_leased());
        let mut recycled = allocator.try_checkout().unwrap();
        assert_eq!(recycled.as_slice().as_ptr(), base);
        recycled.extend_from_slice(b"def");
        let extracted: AVec<_, ConstAlign<BLOCK_SIZE>> = recycled.into();
        assert_eq!(extracted.as_slice(), b"def");
        assert_ne!(extracted.as_ptr(), base);
        assert_eq!(allocator.try_checkout().unwrap().as_slice().as_ptr(), base);
    }

    #[test]
    fn given_more_leases_than_idle_capacity_when_dropped_should_keep_only_the_limit() {
        assert!(MessageAllocator::new(0, 1).is_none());
        assert!(MessageAllocator::new(BLOCK_SIZE, 0).is_none());
        let allocator = MessageAllocator::new(BLOCK_SIZE, 1).unwrap();
        let first = allocator.checkout();
        let second = Frozen::from(allocator.checkout());
        let base = first.as_slice().as_ptr();
        drop(first);
        drop(second);
        let recycled = allocator.try_checkout().unwrap();
        assert_eq!(recycled.as_slice().as_ptr(), base);
        assert!(allocator.try_checkout().is_none());
    }
}
