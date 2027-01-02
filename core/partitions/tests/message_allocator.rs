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

//! Count calls on this thread. An allocation followed by a free still fails.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use server_common::disk_io::BLOCK_SIZE;
use server_common::iobuf::{Frozen, MessageAllocator};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Calls {
    alloc: usize,
    zeroed: usize,
    realloc: usize,
    dealloc: usize,
}

thread_local! {
    static CALLS: Cell<Option<Calls>> = const { Cell::new(None) };
}

#[global_allocator]
static ALLOCATOR: Counter = Counter;

struct Counter;

fn count(update: impl FnOnce(&mut Calls)) {
    // Deallocation can also run after thread-local teardown.
    let _: Option<()> = CALLS
        .try_with(|cell| {
            if let Some(mut calls) = cell.get() {
                update(&mut calls);
                cell.set(Some(calls));
            }
        })
        .ok();
}

// SAFETY: all four operations forward the original arguments to System.
// The thread-local counter never allocates.
#[expect(unsafe_code, reason = "GlobalAlloc delegates to System")]
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(|calls| calls.alloc += 1);
        // SAFETY: the caller supplies the layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(|calls| calls.zeroed += 1);
        // SAFETY: the caller supplies the layout.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(|calls| calls.realloc += 1);
        // SAFETY: System owns the original allocation with this layout.
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(|calls| calls.dealloc += 1);
        // SAFETY: System owns this allocation with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn measure(work: impl FnOnce()) -> Option<Calls> {
    CALLS.set(Some(Calls::default()));
    work();
    CALLS.take()
}

#[test]
fn given_a_warm_slot_when_cloning_slicing_or_splitting_should_make_no_heap_calls() {
    let control = measure(|| {
        let mut bytes = black_box(Vec::<u8>::with_capacity(BLOCK_SIZE));
        bytes.reserve_exact(2 * BLOCK_SIZE);
        drop(black_box(bytes));
        drop(black_box(vec![0_u8; BLOCK_SIZE]));
    })
    .unwrap();
    assert!(
        control.alloc > 0 && control.zeroed > 0 && control.realloc > 0 && control.dealloc > 0,
        "counter missed a heap operation: {control:?}"
    );

    let allocator = MessageAllocator::new(BLOCK_SIZE, 1).unwrap();
    let warm = Frozen::from(allocator.checkout());
    let id = warm.allocation_id();
    let base = warm.as_slice().as_ptr();
    drop(warm);

    let calls = measure(|| {
        for byte in 0..=u8::MAX {
            let mut slot = allocator.try_checkout().expect("lost slot");
            assert_eq!(slot.as_slice(), b"");
            assert_eq!(slot.as_slice().as_ptr(), base);
            slot.extend_from_slice(&[byte; BLOCK_SIZE]);
            let frozen = Frozen::from(slot);
            assert_eq!(frozen.allocation_id(), id);
            let clone = frozen.clone();
            let slice = clone.slice(1..);
            if byte.is_multiple_of(2) {
                drop((frozen, clone));
            } else {
                drop((clone, frozen));
            }
            assert!(allocator.try_checkout().is_none());
            assert_eq!(slice.as_slice(), &[byte; BLOCK_SIZE - 1]);
            drop(slice);

            let mut recycled = allocator
                .try_checkout()
                .expect("slice did not release its slot");
            recycled.extend_from_slice(b"record");
            let (prefix, tail) = recycled.split_at(2);
            let merged = prefix.try_coalesce_with(tail).unwrap();
            assert_eq!(merged.allocation_id(), id);
            assert_eq!(merged.as_slice(), b"record");
            drop(merged);
            drop(allocator.try_checkout().expect("merge lost its slot"));
        }
    });
    assert_eq!(calls, Some(Calls::default()));
    let recovered = allocator.try_checkout().unwrap();
    assert_eq!(recovered.as_slice().as_ptr(), base);
    assert!(allocator.try_checkout().is_none());
}
