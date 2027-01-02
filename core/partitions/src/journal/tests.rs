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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]

use super::*;
use crate::RepairMemoryBudget;
use crate::placed_read::REWRITE_YIELD_BYTES;
use bytes::Bytes;
use iggy_binary_protocol::batch::{BatchIntegrity, decode_batch_slice_with};
use iggy_binary_protocol::{Command, HEADER_SIZE};
use journal::Journal;
use server_common::Message;
use server_common::send_messages::{
    BatchHeader, IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    decode_batch_slice,
};
use server_common::sharding::IggyNamespace;
use std::sync::Arc;

#[compio::test]
async fn given_a_small_snapshot_tail_with_a_large_backing_buffer_when_retained_should_charge_and_release_the_allocation()
 {
    const BACKING_CAPACITY: usize = 64 * 1024;
    let mut backing = Owned::<4096>::with_capacity(BACKING_CAPACITY);
    backing.extend_from_slice(build_prepare(1, HEADER_SIZE).as_slice());
    let prepare = Frozen::from(backing);
    let charge = Frozen::<4096>::allocation_size(prepare.backing_capacity()).unwrap()
        + size_of::<(u64, JournalBuffer)>();
    let budget = Arc::new(RepairMemoryBudget::new(charge));
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_ring_caps(1, u64::MAX);
    let lease = journal.retain_repair_from(1, budget.reservation());
    journal.append(prepare).await.unwrap();
    journal.evict_prefix(1);
    journal
        .append(build_prepare(2, HEADER_SIZE).into_frozen())
        .await
        .unwrap();
    journal.evict_prefix(1);

    assert!(lease.is_valid());
    assert!(journal.repair_entry(1).is_some());
    assert!(
        !budget.reservation().try_add(1),
        "the retained frame must charge its complete backing allocation"
    );
    lease.advance(2);
    assert!(journal.repair_entry(1).is_none());
    assert!(
        budget.reservation().try_add(charge),
        "advancing the lease must refund the complete allocation charge"
    );
}

#[compio::test]
async fn given_snapshot_leases_when_the_ring_evicts_should_retain_until_every_receiver_advances() {
    const OPS: u64 = 8;
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_ring_caps(1, u64::MAX);
    let budget = Arc::new(RepairMemoryBudget::new(64 * 1024));
    let first = journal.retain_repair_from(2, budget.reservation());
    let second = journal.retain_repair_from(4, budget.reservation());
    for op in 1..=OPS {
        journal
            .append(build_prepare(op, HEADER_SIZE).into_frozen())
            .await
            .unwrap();
        journal.evict_prefix(1);
    }
    assert!(journal.repair_entry(1).is_none());
    for op in 2..=OPS {
        assert_eq!(
            journal.repair_entry(op).unwrap().as_slice(),
            build_prepare(op, HEADER_SIZE).as_slice()
        );
    }
    assert_eq!(journal.repair_retained_from(), Some(2));
    assert_eq!(journal.repair_headers_in(2..=OPS).len(), 7);
    first.advance(6);
    assert_eq!(journal.repair_retained_from(), Some(4));
    drop(second);
    assert_eq!(journal.repair_retained_from(), Some(6));
    drop(first);
    assert_eq!(journal.repair_retained_from(), Some(OPS));
    assert!(
        budget.reservation().try_add(64 * 1024),
        "all extra retention must release its budget"
    );
}

#[compio::test]
async fn given_disk_backed_snapshot_tail_when_headers_leave_the_ring_should_keep_locations_without_bodies()
 {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_ring_caps(1, 1);
    let budget = Arc::new(RepairMemoryBudget::new(64 * 1024));
    let lease = journal.retain_repair_from(1, budget.reservation());
    let ops = u64::try_from(EVICTED_HEADERS_MAX + 2).unwrap();
    for op in 1..=ops {
        journal
            .append(build_message_prepare(op, op - 1, 1, 1))
            .await
            .unwrap();
    }
    journal.evict_prefix_located(usize::try_from(ops).unwrap(), |op| {
        Some(BodyPosition {
            segment_start: 0,
            position: op,
        })
    });
    assert!(lease.is_valid());
    assert!(journal.repair_entry(1).is_none());
    assert_eq!(journal.evicted_header(1).unwrap().body.position, 1);
    assert_eq!(journal.repair_retained_from(), Some(1));
    assert_eq!(journal.memory_retained_from(), Some(ops));
    journal.forget_segment(0);
    assert!(
        !lease.is_valid(),
        "GC must invalidate the promise before its disk bodies disappear"
    );
    assert!(journal.evicted_header(1).is_none());
    assert!(budget.reservation().try_add(64 * 1024));
}

#[compio::test]
async fn given_snapshot_tail_and_unproven_walk_when_the_shared_cap_is_full_should_invalidate_without_blocking_writes()
 {
    let charge = build_prepare(1, HEADER_SIZE)
        .retained_allocation_size()
        .unwrap()
        + size_of::<(u64, JournalBuffer)>();
    let budget = Arc::new(RepairMemoryBudget::new(2 * charge));
    let mut walk = budget.reservation();
    assert!(walk.try_add(charge));
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_ring_caps(1, u64::MAX);
    let lease = journal.retain_repair_from(1, budget.reservation());
    for op in 1..=2 {
        journal
            .append(build_prepare(op, HEADER_SIZE).into_frozen())
            .await
            .unwrap();
        journal.evict_prefix(1);
    }
    assert!(lease.is_valid());
    journal
        .append(build_prepare(3, HEADER_SIZE).into_frozen())
        .await
        .unwrap();
    journal.evict_prefix(1);
    assert!(!lease.is_valid());
    assert_eq!(journal.repair_retained_from(), Some(3));
    assert_eq!(journal.evicted_ring_occupancy(), (1, HEADER_SIZE as u64));
    assert!(budget.reservation().try_add(charge));
    drop(walk);
    let replacement = journal.retain_repair_from(3, budget.reservation());
    journal.clear_all();
    assert!(!replacement.is_valid());
    assert_eq!(journal.evicted_ring_occupancy(), (0, 0));
    assert!(budget.reservation().try_add(2 * charge));
}

fn build_prepare(op: u64, size: usize) -> Message<PrepareHeader> {
    Message::<PrepareHeader>::new(size).transmute_header(|_, h: &mut PrepareHeader| {
        h.command = Command::Prepare;
        h.op = op;
        h.size = u32::try_from(size).expect("size fits in u32");
    })
}

#[compio::test]
async fn entry_round_trips_bytes_for_retransmit() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();

    let payload_size = HEADER_SIZE + 64;
    let prepare = build_prepare(3, payload_size);
    let expected_bytes = prepare.as_slice().to_vec();
    let frozen = prepare.into_frozen();

    journal.append(frozen).await.expect("append");

    let header = journal.header_by_op(3).expect("header for op 3");
    let entry = journal
        .entry(&header)
        .await
        .expect("entry for op 3 must exist");

    assert_eq!(
        entry.as_slice(),
        expected_bytes.as_slice(),
        "retransmit path must read back the exact bytes that were appended; \
         cloning the returned Frozen is the sole payload copy"
    );

    let cloned = entry.clone();
    assert_eq!(
        cloned.as_slice(),
        entry.as_slice(),
        "cloning a journal entry must yield identical bytes (refcount bump, not deep copy)"
    );
}

#[compio::test]
async fn truncate_from_drops_the_suffix_and_keeps_the_prefix_readable() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in 1..=5 {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .expect("append");
    }

    let removed = journal.truncate_from(4).await.expect("truncate");
    assert_eq!(removed, 2, "ops 4 and 5 must go");
    assert_eq!(journal.last_op(), Some(3));
    for op in 1..=3u64 {
        let header = journal
            .header_by_op(op)
            .expect("a retained op must survive");
        assert!(
            journal.entry(&header).await.is_some(),
            "a retained entry must still read back after the rewrite"
        );
    }
    for op in 4..=5u64 {
        assert!(journal.header_by_op(op).is_none(), "op {op} must be gone");
    }

    // The point of dropping them: the primary's retransmission refills the range.
    journal
        .append(build_prepare(4, HEADER_SIZE + 16).into_frozen())
        .await
        .expect("a truncated op must be appendable again");
    assert_eq!(journal.last_op(), Some(4));
}

#[compio::test]
async fn given_reordered_duplicates_when_truncating_should_index_retained_headers() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for (op, checksum) in [(3, 30), (1, 10), (4, 40), (2, 20), (1, 11), (2, 21)] {
        let entry = build_prepare(op, HEADER_SIZE).transmute_header(
            |mut old, header: &mut PrepareHeader| {
                old.checksum = checksum;
                *header = old;
            },
        );
        journal.append(entry.into_frozen()).await.unwrap();
    }

    assert_eq!(journal.truncate_from(3).await.unwrap(), 2);
    for (op, checksum) in [(1, 10), (2, 20)] {
        let header = journal.header_by_op(op).expect("retained header");
        assert_eq!(header.op, op);
        assert_eq!(header.checksum, checksum, "the first duplicate must win");
        assert!(journal.entry(&header).await.is_some());
    }
    for op in [3, 4] {
        assert!(journal.header_by_op(op).is_none(), "op {op} was removed");
    }
}

#[compio::test]
async fn given_truncated_journal_when_repairing_out_of_order_should_keep_frontier_checksum() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [1, 2, 3] {
        journal
            .append(build_prepare(op, HEADER_SIZE).into_frozen())
            .await
            .unwrap();
    }
    journal.truncate_from(2).await.unwrap();
    for op in [3, 2] {
        let entry = build_prepare(op, HEADER_SIZE).transmute_header(
            |mut old, header: &mut PrepareHeader| {
                old.checksum = u128::from(op);
                *header = old;
            },
        );
        journal.append(entry.into_frozen()).await.unwrap();
    }

    assert_eq!(
        consensus::repaired_frontier_update(3, |op| journal.header_by_op(op)),
        Some((3, 3)),
        "repair must pair the frontier op with its own checksum"
    );
}

#[compio::test]
async fn given_backfill_below_the_tail_when_reading_last_op_should_report_the_highest_op() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [1, 3, 2] {
        journal
            .append(build_prepare(op, HEADER_SIZE).into_frozen())
            .await
            .unwrap();
    }

    assert_eq!(journal.last_op(), Some(3));
}

#[compio::test]
async fn given_a_run_past_the_top_when_capping_held_through_should_stop_at_the_top() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [1, 2, 3, 4, 6] {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .expect("append");
    }

    assert_eq!(journal.held_through(0), 4);
    assert_eq!(journal.held_through_until(0, 2), 2);
    assert_eq!(journal.held_through_until(0, 6), 4);
    assert_eq!(journal.held_through_until(3, 3), 3);
    assert_eq!(journal.held_through_until(5, 3), 5);
}

#[compio::test]
async fn repaired_window_shape_rejects_unbounded_sparse_window_before_allocation() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal
        .append(build_prepare(7, HEADER_SIZE + 16).into_frozen())
        .await
        .expect("append");

    let shape = journal.repaired_window_shape(0, u64::MAX);

    assert!(!shape.complete);
}

#[compio::test]
async fn repair_retention_keeps_the_newest_ops_after_out_of_order_backfill() {
    const CAPACITY: usize = 4;
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_ring_caps(CAPACITY, u64::MAX);
    for op in [4, 2, 8, 6, 3, 1, 7, 5] {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .unwrap();
    }
    journal.evict_prefix(8);
    assert_eq!(journal.evicted_ring_occupancy().0, CAPACITY);
    assert_eq!(journal.repair_retained_from(), Some(5));
    for op in 1..=4 {
        assert!(journal.repair_entry(op).is_none());
        assert!(journal.repair_header(op).is_none());
    }
    for op in 5..=8 {
        assert_eq!(journal.repair_header(op).unwrap().op, op);
        assert_eq!(
            journal.repair_entry(op).unwrap().as_slice(),
            build_prepare(op, HEADER_SIZE + 16).as_slice()
        );
    }
    assert_eq!(
        journal
            .repair_headers_in(6..=7)
            .into_keys()
            .collect::<Vec<_>>(),
        vec![6, 7]
    );
    let empty_start = 7;
    assert!(journal.repair_headers_in(empty_start..=6).is_empty());
    for op in [3, 1] {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .unwrap();
    }
    assert_eq!(journal.repair_retained_from(), Some(1));
    journal.evict_prefix(8);
    assert_eq!(journal.repair_retained_from(), Some(5));
    assert_eq!(journal.evicted_ring_occupancy().0, CAPACITY);
    journal.clear_all();
    assert_eq!(journal.evicted_ring_occupancy(), (0, 0));
    assert!(journal.repair_entry(8).is_none());
}

/// A body that no segment holds stays in memory while a newer body leaves
/// it, so the window that memory holds up to the head starts above the
/// newest released op.
#[compio::test]
async fn given_an_unlocated_body_below_a_released_one_when_asked_for_the_memory_window_should_start_above_the_release()
 {
    const PAYLOAD_LEN: usize = 64;
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let body_len = build_message_prepare(1, 0, 1, PAYLOAD_LEN).len() as u64;
    journal.set_ring_caps(EVICTED_RING_CAPACITY, 2 * body_len);
    for op in 1..=3 {
        journal
            .append(build_message_prepare(op, op - 1, 1, PAYLOAD_LEN))
            .await
            .unwrap();
    }
    journal.evict_prefix_located(3, |op| {
        (op == 2).then_some(BodyPosition {
            segment_start: 0,
            position: 0,
        })
    });
    assert!(journal.repair_entry(1).is_some());
    assert!(journal.evicted_header(2).is_some());
    assert_eq!(journal.repair_retained_from(), Some(1));
    assert_eq!(journal.memory_retained_from(), Some(3));
}

/// Released headers take no room from the bodies the byte cap keeps in
/// memory, and a newest body past the cap takes no header away.
#[compio::test]
async fn given_released_headers_when_bodies_pass_the_byte_cap_should_keep_both_windows() {
    const OPS: u64 = 20;
    const BODIES_KEPT: u64 = 3;
    const PAYLOAD_LEN: usize = 64;
    let located = |op| {
        Some(BodyPosition {
            segment_start: 0,
            position: op,
        })
    };
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let body_len = build_message_prepare(1, 0, 1, PAYLOAD_LEN).len() as u64;
    journal.set_ring_caps(EVICTED_RING_CAPACITY, BODIES_KEPT * body_len);
    for op in 1..=OPS {
        journal
            .append(build_message_prepare(op, op - 1, 1, PAYLOAD_LEN))
            .await
            .unwrap();
    }
    journal.evict_prefix_located(usize::try_from(OPS).unwrap(), located);
    for op in 1..=OPS - BODIES_KEPT {
        assert!(
            journal.evicted_header(op).is_some(),
            "op {op} lost its header"
        );
    }
    for op in OPS - BODIES_KEPT + 1..=OPS {
        assert!(journal.repair_entry(op).is_some(), "op {op} lost its body");
    }

    let large = build_message_prepare(OPS + 1, OPS, 1, PAYLOAD_LEN * 64);
    assert!(large.len() as u64 > BODIES_KEPT * body_len);
    journal.append(large).await.unwrap();
    journal.evict_prefix_located(1, located);
    assert_eq!(journal.repair_retained_from(), Some(1));
    for op in 1..=OPS {
        assert!(
            journal.evicted_header(op).is_some(),
            "op {op} lost its header"
        );
    }
    assert!(journal.repair_entry(OPS + 1).is_some());
}

/// Each release makes room in the header window first, so a full window
/// never grows its allocation past its cap.
#[compio::test]
#[expect(
    unsafe_code,
    reason = "the test reads a private cell of the journal after the journal calls that change it, \
              and makes no such call while the reference lives"
)]
async fn given_more_releases_than_the_header_cap_when_trimming_should_keep_the_deque_within_it() {
    const BATCH: u64 = 1024;
    let headers_max = EVICTED_HEADERS_MAX;
    let ops = u64::try_from(headers_max).unwrap() + 2;
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_ring_caps(EVICTED_RING_CAPACITY, 1);
    let template = build_message_prepare(1, 0, 1, 1);
    for first in (1..=ops).step_by(usize::try_from(BATCH).unwrap()) {
        let last = (first + BATCH - 1).min(ops);
        for op in first..=last {
            let mut prepare = Message::<PrepareHeader>::new(template.len());
            prepare.as_mut_slice().copy_from_slice(template.as_slice());
            let prepare = prepare.transmute_header(|header, stamped: &mut PrepareHeader| {
                *stamped = header;
                stamped.op = op;
            });
            journal.append(prepare.into_frozen()).await.unwrap();
        }
        journal.evict_prefix_located(usize::try_from(last - first + 1).unwrap(), |op| {
            Some(BodyPosition {
                segment_start: 0,
                position: op,
            })
        });
    }
    let headers = unsafe { &*journal.evicted_headers.get() };
    assert!(
        headers.capacity() <= headers_max,
        "the header deque grew to {} slots",
        headers.capacity()
    );
    assert_eq!(headers.len(), headers_max);
    assert_eq!(
        journal.repair_retained_from(),
        Some(ops - u64::try_from(headers_max).unwrap())
    );
}

const RING_PAYLOAD_LEN: usize = 64;

/// A journal that charges its ring to a budget, holding `ops` evicted
/// one-message prepares, each in a segment of its own.
async fn charged_ring(
    ops: u64,
) -> (
    PartitionJournal<PartitionJournalMemStorage>,
    Rc<RepairRingBudget>,
) {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let budget = Rc::new(RepairRingBudget::new(usize::MAX));
    journal
        .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
        .unwrap();
    for op in 1..=ops {
        journal
            .append(build_message_prepare(op, op - 1, 1, RING_PAYLOAD_LEN))
            .await
            .unwrap();
    }
    journal.evict_prefix_located(usize::try_from(ops).unwrap(), |op| {
        Some(BodyPosition {
            segment_start: op,
            position: 0,
        })
    });
    (journal, budget)
}

/// What one body of [`charged_ring`] charges: its padded allocation and
/// its map entry, not its length.
fn ring_body_bytes() -> usize {
    let prepare = build_message_prepare(1, 0, 1, RING_PAYLOAD_LEN);
    let bytes = JournalBuffer::allocation_size(prepare.backing_capacity()).unwrap()
        + size_of::<(u64, RingEntry)>();
    assert!(bytes > prepare.len());
    bytes
}

/// The budget counts the heap a ring holds. A body counts for its whole
/// allocation, and a released body for one header slot.
#[compio::test]
#[expect(
    unsafe_code,
    reason = "the test reads a private cell of the journal after the journal calls that change it, \
              and makes no such call while the reference lives"
)]
async fn given_a_ring_when_charged_should_count_allocations_and_header_slots() {
    const OPS: u64 = 4;
    let (journal, budget) = charged_ring(OPS).await;
    let body = ring_body_bytes();
    assert_eq!(budget.usage().charged_bytes, 4 * body);
    assert_eq!(budget.usage().floor_bytes, body);

    let shed = journal.release_ring_bodies(usize::MAX, None);
    assert_eq!((shed.released, shed.dropped, shed.left), (3, 0, false));
    let headers = unsafe { &*journal.evicted_headers.get() };
    assert_eq!(
        budget.usage().charged_bytes,
        body + headers.capacity() * size_of::<EvictedHeader>()
    );
}

/// A ring that drops its headers returns their slots, so the heap it
/// holds falls with its charge.
#[compio::test]
#[expect(
    unsafe_code,
    reason = "the test reads a private cell of the journal after the journal calls that change it, \
              and makes no such call while the reference lives"
)]
async fn given_released_headers_when_dropped_should_return_their_slots() {
    const OPS: u64 = 64;
    let (journal, budget) = charged_ring(OPS).await;
    journal.release_ring_bodies(usize::MAX, None);

    let shed = journal.drop_ring_entries(usize::MAX, None);

    assert_eq!((shed.dropped, shed.left), (63, false));
    let headers = unsafe { &*journal.evicted_headers.get() };
    assert_eq!(headers.capacity(), 0);
    assert_eq!(budget.usage().charged_bytes, ring_body_bytes());
    assert!(journal.repair_entry(OPS).is_some());
}

/// The budget counts every holder of a journal: resident entries with
/// their index keys, held commands, and the ring. An entry moves its
/// charge from resident to ring when it leaves the journal.
#[compio::test]
async fn given_resident_entries_and_commands_when_charged_should_count_each_holder() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let budget = Rc::new(RepairRingBudget::new(usize::MAX));
    journal
        .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
        .unwrap();
    let message = build_message_prepare(1, 0, 1, RING_PAYLOAD_LEN);
    let resident = JournalBuffer::allocation_size(message.backing_capacity()).unwrap()
        + RESIDENT_ENTRY_INDEX_BYTES;
    let command = build_command_prepare(2);
    let command_bytes = JournalBuffer::allocation_size(command.backing_capacity()).unwrap()
        + size_of::<(u64, JournalBuffer)>();
    journal.append(message).await.unwrap();
    journal.append(command).await.unwrap();
    journal
        .append(build_message_prepare(3, 1, 1, RING_PAYLOAD_LEN))
        .await
        .unwrap();
    let charged = budget.usage();
    assert_eq!(
        (
            charged.resident_bytes,
            charged.command_bytes,
            charged.charged_bytes
        ),
        (2 * resident, command_bytes, 0)
    );

    journal.evict_prefix_located(1, |op| {
        Some(BodyPosition {
            segment_start: op,
            position: 0,
        })
    });
    let charged = budget.usage();
    assert_eq!(
        (charged.resident_bytes, charged.charged_bytes),
        (resident, ring_body_bytes())
    );

    journal.clear_all();
    let charged = budget.usage();
    assert_eq!(
        (
            charged.resident_bytes,
            charged.command_bytes,
            charged.charged_bytes
        ),
        (0, 0, 0)
    );
}

/// What the budget holds for `journal` equals what the journal holds.
fn assert_charge_synced(journal: &PartitionJournal<PartitionJournalMemStorage>) -> JournalBytes {
    let held = journal.journal_bytes();
    let charged = journal
        .ring_charge
        .borrow()
        .as_ref()
        .map(|charge| charge.charged().0);
    assert_eq!(charged, Some(held));
    held
}

/// Every mutator brings the charge in line before it returns. A skipped
/// sync heals on the next append, so no step appends after its mutator:
/// an idle partition would keep the stale charge.
#[compio::test]
async fn given_each_journal_mutator_when_it_returns_should_leave_the_charge_synced() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let budget = Rc::new(RepairRingBudget::new(usize::MAX));
    journal
        .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
        .unwrap();
    let message = |op| build_message_prepare(op, op, 1, RING_PAYLOAD_LEN);

    journal
        .restore_checkpoint_prepare(1, build_command_prepare(1), None)
        .unwrap();
    assert!(assert_charge_synced(&journal).commands > 0);

    journal.append(message(3)).await.unwrap();
    journal.append(message(2)).await.unwrap();
    assert!(journal.sort_by_op());
    assert!(assert_charge_synced(&journal).resident > 0);

    assert_eq!(journal.remove_range(1..=3).await.unwrap(), 3);
    assert_eq!(assert_charge_synced(&journal), JournalBytes::default());

    journal.append(message(4)).await.unwrap();
    assert_eq!(journal.commit().len(), 1);
    assert_eq!(assert_charge_synced(&journal).resident, 0);

    journal.set_repair_retention(false);
    journal.append(build_command_prepare(5)).await.unwrap();
    journal.append(message(6)).await.unwrap();
    journal.release_checkpointed_commands(5);
    assert_eq!(assert_charge_synced(&journal).commands, 0);

    journal.evict_prefix(1);
    assert_eq!(assert_charge_synced(&journal).resident, 0);

    journal.append(message(7)).await.unwrap();
    journal.append(build_command_prepare(8)).await.unwrap();
    journal.clear_all();
    assert_eq!(assert_charge_synced(&journal), JournalBytes::default());
}

/// The relief counts the resident messages at or below the last mark that
/// the op index names. A mark adds the messages it passes, a later copy
/// of an op replaces the earlier one, a control op adds nothing, and an
/// eviction or a rebuild takes out what leaves.
#[compio::test]
async fn given_marks_appends_and_copies_when_counting_relief_should_match_the_committed_resident_messages()
 {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let message = |op| build_message_prepare(op, op, 1, RING_PAYLOAD_LEN);
    let one = resident_memory_bytes(&message(1));
    for op in 1..=3 {
        journal.append(message(op)).await.unwrap();
    }
    journal.append(build_control_prepare(4)).await.unwrap();
    assert_eq!(journal.relief.get(), 0);

    journal.mark_committed(2);
    assert_eq!(journal.relief.get(), 2 * one);
    journal.mark_committed(4);
    assert_eq!(journal.relief.get(), 3 * one);

    journal.append(message(2)).await.unwrap();
    journal.append(message(5)).await.unwrap();
    assert_eq!(journal.relief.get(), 3 * one);
    assert!(journal.sort_by_op());
    journal.debug_assert_relief();
    assert_eq!(journal.relief.get(), 3 * one);

    journal.evict_prefix(1);
    assert_eq!(journal.relief.get(), 2 * one);
    journal.clear_all();
    assert_eq!((journal.relief.get(), journal.relief_through.get()), (0, 0));
}

/// A drop takes exactly the entries its target needs, because the deque
/// returns the slots of the headers that leave.
#[compio::test]
#[expect(
    unsafe_code,
    reason = "the test reads a private cell of the journal after the journal calls that change it, \
              and makes no such call while the reference lives"
)]
async fn given_a_drop_target_when_dropping_headers_should_take_no_more_than_it_needs() {
    const OPS: u64 = 64;
    const HEADERS_TO_DROP: usize = 3;
    let (journal, budget) = charged_ring(OPS).await;
    journal.release_ring_bodies(usize::MAX, None);
    let headers = unsafe { &*journal.evicted_headers.get() };
    let slack = headers.capacity() - headers.len();

    let excess = (slack + HEADERS_TO_DROP) * size_of::<EvictedHeader>();
    let before = budget.usage().charged_bytes;
    let shed = journal.drop_ring_entries(excess, None);

    assert_eq!((shed.dropped, shed.left), (HEADERS_TO_DROP, true));
    assert_eq!(budget.usage().charged_bytes, before - excess);
}

/// A release into a full header window drops the oldest entry to make
/// room. The shed reports that entry as dropped, because repair no
/// longer serves it.
#[compio::test]
async fn given_a_full_header_window_when_releasing_for_the_budget_should_report_the_dropped_entries()
 {
    const PAST_THE_WINDOW: usize = 2;
    // The newest entry keeps its body.
    let ops = u64::try_from(EVICTED_HEADERS_MAX + PAST_THE_WINDOW + 1).unwrap();
    let (journal, _budget) = charged_ring(ops).await;

    let shed = journal.release_ring_bodies(usize::MAX, None);

    assert_eq!(
        (shed.released, shed.dropped, shed.left),
        (
            EVICTED_HEADERS_MAX + PAST_THE_WINDOW,
            PAST_THE_WINDOW,
            false
        )
    );
    assert_eq!(
        journal.repair_retained_from(),
        Some(u64::try_from(PAST_THE_WINDOW).unwrap() + 1)
    );
}

/// Without repair retention the ring is gone, and so is its charge.
#[compio::test]
async fn given_a_charged_ring_when_repair_retention_ends_should_return_its_charge() {
    let (journal, budget) = charged_ring(4).await;
    journal.release_ring_bodies(usize::MAX, None);

    journal.set_repair_retention(false);

    assert_eq!(budget.usage().charged_bytes, 0);
    assert_eq!(budget.usage().floor_bytes, 0);
}

/// The commit point a restart restores is the newest entry of its ring.
#[compio::test]
async fn given_a_restored_checkpoint_prepare_when_charged_should_count_it_as_the_floor() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let budget = Rc::new(RepairRingBudget::new(usize::MAX));
    journal
        .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
        .unwrap();

    journal
        .restore_checkpoint_prepare(1, build_message_prepare(1, 0, 1, RING_PAYLOAD_LEN), None)
        .unwrap();

    let body = ring_body_bytes();
    assert_eq!(budget.usage().charged_bytes, body);
    assert_eq!(budget.usage().floor_bytes, body);
}

/// A view change and a transfer donor read the command at the commit
/// point from memory. It counts in the floor from its restore or its
/// commit until a later op commits, also one that brings no relief.
#[compio::test]
async fn given_a_command_at_the_commit_point_when_the_commit_point_moves_should_move_the_floor() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    let budget = Rc::new(RepairRingBudget::new(usize::MAX));
    journal
        .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
        .unwrap();

    journal
        .restore_checkpoint_prepare(1, build_command_prepare(1), None)
        .unwrap();
    let command = budget.usage().command_bytes;
    assert_eq!(budget.usage().floor_bytes, command);

    journal.append(build_control_prepare(2)).await.unwrap();
    journal.mark_committed(2);
    assert_eq!(budget.usage().floor_bytes, 0);

    journal.append(build_command_prepare(3)).await.unwrap();
    assert_eq!(budget.usage().floor_bytes, 0);
    journal.mark_committed(3);
    assert_eq!(budget.usage().floor_bytes, command);
}

/// A restart restores the commit point with the segment record of its
/// body. Once a newer op enters the ring, the shed can release that body.
/// Without the record, the body stays until the entry drops.
#[compio::test]
#[expect(
    unsafe_code,
    reason = "the test reads a private cell of the journal after the journal calls that change it, \
              and makes no such call while the reference lives"
)]
async fn given_a_restored_checkpoint_prepare_when_a_newer_op_arrives_should_release_its_body_only_with_its_record()
 {
    for (body, released) in [
        (None, false),
        (
            Some(BodyPosition {
                segment_start: 0,
                position: 0,
            }),
            true,
        ),
    ] {
        let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
        let budget = Rc::new(RepairRingBudget::new(usize::MAX));
        journal
            .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
            .unwrap();
        journal
            .restore_checkpoint_prepare(1, build_message_prepare(1, 0, 1, RING_PAYLOAD_LEN), body)
            .unwrap();
        journal.release_ring_bodies(usize::MAX, None);
        assert_eq!(
            budget.usage().charged_bytes,
            ring_body_bytes(),
            "the newest entry keeps its body"
        );

        journal
            .append(build_message_prepare(2, 1, 1, RING_PAYLOAD_LEN))
            .await
            .unwrap();
        journal.evict_prefix_located(1, |op| {
            Some(BodyPosition {
                segment_start: op,
                position: 0,
            })
        });
        journal.release_ring_bodies(usize::MAX, None);

        let headers = unsafe { &*journal.evicted_headers.get() };
        let charged = if released {
            ring_body_bytes() + headers.capacity() * size_of::<EvictedHeader>()
        } else {
            2 * ring_body_bytes()
        };
        assert_eq!(budget.usage().charged_bytes, charged, "body {body:?}");
    }
}

/// Retention deletes a segment, and the ring forgets the entries in it.
#[compio::test]
#[expect(
    unsafe_code,
    reason = "the test reads a private cell of the journal after the journal calls that change it, \
              and makes no such call while the reference lives"
)]
async fn given_released_entries_when_their_segment_goes_should_return_their_charge() {
    const OPS: u64 = 64;
    const DELETED_THROUGH: u64 = 60;
    let (journal, budget) = charged_ring(OPS).await;
    journal.release_ring_bodies(usize::MAX, None);
    let before = budget.usage().charged_bytes;

    journal.forget_segment(DELETED_THROUGH);

    assert_eq!(journal.repair_retained_from(), Some(DELETED_THROUGH + 1));
    let headers = unsafe { &*journal.evicted_headers.get() };
    assert_eq!(
        budget.usage().charged_bytes,
        ring_body_bytes() + headers.capacity() * size_of::<EvictedHeader>()
    );
    assert!(
        budget.usage().charged_bytes < before,
        "the deque kept the slots of the forgotten headers"
    );
}

/// A pinned transfer plan needs every body from the op after its commit
/// point in memory. The shed stops below that op, and reports nothing
/// left, so the shard does not visit the ring again for it.
#[compio::test]
async fn given_a_pinned_plan_tail_when_shedding_should_keep_the_entries_from_it() {
    const OPS: u64 = 6;
    const PLAN_FROM: u64 = 4;
    let (journal, _budget) = charged_ring(OPS).await;

    let released = journal.release_ring_bodies(usize::MAX, Some(PLAN_FROM));
    assert_eq!((released.released, released.left), (3, false));
    assert_eq!(journal.memory_retained_from(), Some(PLAN_FROM));

    let dropped = journal.drop_ring_entries(usize::MAX, Some(PLAN_FROM));
    assert_eq!((dropped.dropped, dropped.left), (3, false));
    assert_eq!(journal.repair_retained_from(), Some(PLAN_FROM));
    for op in PLAN_FROM..=OPS {
        assert!(journal.repair_entry(op).is_some(), "op {op} lost its body");
    }

    let unpinned = journal.release_ring_bodies(usize::MAX, None);
    assert_eq!((unpinned.released, unpinned.left), (2, false));
}

/// Retention that deletes a segment of a snapshot tail ends its lease.
/// The bodies the lease pinned are then free to shed, so the ring goes
/// back in the shed's queue.
#[compio::test]
async fn given_a_pinned_ring_when_retention_ends_its_lease_should_queue_it_for_the_shed() {
    const OPS: u64 = 4;
    const RING_CAPACITY: u64 = 2;
    const TAIL_THROUGH: u64 = OPS - RING_CAPACITY;
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_ring_caps(usize::try_from(RING_CAPACITY).unwrap(), u64::MAX);
    let budget = Rc::new(RepairRingBudget::new(usize::MAX));
    journal
        .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
        .unwrap();
    let memory = Arc::new(RepairMemoryBudget::new(usize::MAX));
    let lease = journal.retain_repair_from(1, memory.reservation());
    for op in 1..=OPS {
        journal
            .append(build_message_prepare(op, op - 1, 1, RING_PAYLOAD_LEN))
            .await
            .unwrap();
    }
    journal.evict_prefix_located(usize::try_from(OPS).unwrap(), |op| {
        Some(BodyPosition {
            segment_start: op,
            position: 0,
        })
    });
    assert_eq!(journal.repair_retained_from(), Some(1));
    let ticket = budget.oldest_grown();
    assert!(ticket.is_some());
    let pinned = journal.release_ring_bodies(usize::MAX, None);
    assert_eq!((pinned.released, pinned.left), (0, false));
    budget.pop_grown();
    assert_eq!(budget.oldest_grown(), None);

    journal.forget_segment(TAIL_THROUGH);

    assert!(!lease.is_valid());
    assert_eq!(
        budget.oldest_grown(),
        ticket,
        "the ring lost its lease but stays out of the shed's queue"
    );
    let unpinned = journal.release_ring_bodies(usize::MAX, None);
    assert_eq!((unpinned.released, unpinned.left), (1, false));
}

#[compio::test]
async fn repair_headers_in_serves_the_commit_point_from_the_evicted_ring() {
    // Blank AT the commit point is the one slot a merge can neither adopt nor
    // discard, so a quorum that all flushed there deadlocks. A flushed replica has
    // no resident header there, so the ring must answer.
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in 1..=4 {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .expect("append");
    }
    // `commit_messages` evicts the committed prefix inclusively, so the commit
    // point's own resident header goes with it.
    journal.evict_prefix(2);
    assert!(
        journal.header_by_op(2).is_none(),
        "the resident header at the commit point is gone after the flush"
    );

    let window = journal.repair_headers_in(2..=4);
    assert!(
        window.contains_key(&2),
        "the commit point must still be describable, or the view change deadlocks"
    );
    for op in 3..=4u64 {
        assert!(window.contains_key(&op), "op {op} is resident and in range");
    }
    assert!(
        !window.contains_key(&1),
        "ops outside the window must not be reported"
    );
}

#[compio::test]
async fn commit_header_snapshot_handles_repair_order_gaps_and_replacements() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [3, 1, 4] {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .unwrap();
    }
    let selected = journal.headers_for_commit(1, 4);
    assert_eq!(
        selected
            .iter()
            .map(|header| header.map(|header| header.op))
            .collect::<Vec<_>>(),
        vec![Some(1), None, Some(3), Some(4)]
    );
    assert!(journal.commit_headers_match(1, &selected));
    journal
        .append(build_prepare(2, HEADER_SIZE + 16).into_frozen())
        .await
        .unwrap();
    assert!(
        !journal.commit_headers_match(1, &selected),
        "repair filled a previously missing header"
    );
    let selected = journal.headers_for_commit(1, 4);
    assert!(journal.commit_headers_match(1, &selected));
    let duplicate = build_prepare(1, HEADER_SIZE + 16).transmute_header(
        |mut old, header: &mut PrepareHeader| {
            old.checksum ^= 1;
            *header = old;
        },
    );
    journal.append(duplicate.into_frozen()).await.unwrap();
    assert_eq!(
        journal.headers_for_commit(1, 4),
        selected,
        "the snapshot must agree with header_by_op's first resident match"
    );
    assert!(journal.commit_headers_match(1, &selected));
    journal.truncate_from(3).await.unwrap();
    assert!(
        !journal.commit_headers_match(1, &selected),
        "a truncated selection must not publish"
    );
}

#[compio::test]
async fn committed_prefix_reads_then_evict_retains_uncommitted_tail() {
    // A backup journals ops ahead of the commit frontier. Reading the
    // committed prefix (op <= commit_max) must return only those without
    // evicting; evicting it must keep the uncommitted tail resident +
    // readable, with its headers intact, so a later commit of that tail
    // still finds it (no commit_min wedge).
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in 1..=4 {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .expect("append");
    }

    let committed = journal.committed_prefix(2);
    assert_eq!(
        committed.len(),
        2,
        "ops 1 and 2 are the committed prefix and must be returned"
    );
    // Reading does not evict: the prefix stays resident until persisted.
    assert!(
        journal.header_by_op(1).is_some(),
        "read must not evict op 1"
    );

    journal.evict_prefix(committed.len());
    assert_eq!(
        journal.resident_entries().len(),
        2,
        "ops 3 and 4 stay resident after eviction"
    );

    // Committed ops are evicted from the index; uncommitted ops remain.
    assert!(journal.header_by_op(1).is_none(), "op 1 must be evicted");
    assert!(journal.header_by_op(2).is_none(), "op 2 must be evicted");
    let header3 = journal.header_by_op(3).expect("op 3 must be retained");
    let header4 = journal.header_by_op(4).expect("op 4 must be retained");

    // Retained entries are still byte-readable after the eviction.
    for header in [header3, header4] {
        let entry = journal
            .entry(&header)
            .await
            .expect("retained entry must read back");
        let stored = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &entry[..std::mem::size_of::<PrepareHeader>()],
        )
        .expect("retained entry must hold a valid prepare header");
        assert_eq!(stored.op, header.op);
    }

    // Advancing the frontier flushes the rest with no gap.
    let committed = journal.committed_prefix(4);
    journal.evict_prefix(committed.len());
    assert!(journal.is_empty(), "journal is empty once all ops flushed");
}

#[compio::test]
async fn committed_prefix_stops_at_gap() {
    // Ops {1,2,4} resident, commit_max = 4. The contiguous committed prefix
    // is {1,2}; op 4 must stay retained because op 3 is missing - flushing
    // it would put op-4 bytes on the segment ahead of the op-3 hole and
    // skew the durable offset past a gap advance_commit_min cannot cross.
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [1u64, 2, 4] {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .expect("append");
    }

    let committed = journal.committed_prefix(4);
    let ops: Vec<u64> = committed
        .iter()
        .map(|entry| {
            bytemuck::checked::try_from_bytes::<PrepareHeader>(
                &entry[..std::mem::size_of::<PrepareHeader>()],
            )
            .expect("entry holds a valid prepare header")
            .op
        })
        .collect();
    assert_eq!(ops, vec![1, 2], "prefix stops before the op 3 gap");

    journal.evict_prefix(committed.len());
    assert_eq!(
        journal.resident_entries().len(),
        1,
        "op 4 stays retained past the gap"
    );
    assert!(journal.header_by_op(4).is_some(), "op 4 still resident");
}

#[compio::test]
async fn given_backfill_below_the_front_when_reading_the_prefix_should_wait_for_op_order() {
    // Once ops 1 and 2 leave, op 4 sits above the op 3 hole and must not
    // start a prefix. Op 3 then lands behind op 4, where only a sort can
    // bring it to the front.
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [1u64, 2, 4] {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .expect("append");
    }
    journal.evict_prefix(journal.committed_prefix_len(0, 4));
    assert_eq!(journal.committed_prefix_len(0, 4), 0, "op 3 is missing");

    journal
        .append(build_prepare(3, HEADER_SIZE + 16).into_frozen())
        .await
        .expect("append");
    // Applying op 3 puts the bound at op 4, so only the order check stops
    // op 4 from going first.
    assert_eq!(
        journal.committed_prefix_len(3, 4),
        0,
        "op 3 is resident but behind op 4"
    );
    assert!(journal.sort_by_op());
    assert!(!journal.sort_by_op(), "a sorted journal stays put");
    assert_eq!(journal.committed_prefix_len(3, 4), 2);

    // An install supersedes evicted ops, so only its commit point bounds
    // the start afterwards.
    journal.evict_prefix(2);
    journal.clear_all();
    journal
        .append(build_prepare(4, HEADER_SIZE + 16).into_frozen())
        .await
        .expect("append");
    assert_eq!(journal.committed_prefix_len(2, 4), 0, "op 3 is missing");
    assert_eq!(journal.committed_prefix_len(3, 4), 1);
}

#[compio::test]
async fn given_duplicated_op_when_sorting_should_keep_the_first_copy_first() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for (op, checksum) in [(2, 20), (1, 10), (2, 21)] {
        let entry = build_prepare(op, HEADER_SIZE).transmute_header(
            |mut old, header: &mut PrepareHeader| {
                old.checksum = checksum;
                *header = old;
            },
        );
        journal.append(entry.into_frozen()).await.unwrap();
    }
    assert!(journal.sort_by_op());
    assert_eq!(journal.header_by_op(2).unwrap().checksum, 20);
}

#[compio::test]
async fn committed_headers_from_stops_at_gap() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [1u64, 2, 4] {
        journal
            .append(build_prepare(op, HEADER_SIZE + 16).into_frozen())
            .await
            .expect("append");
    }

    // Contiguous run from op 1 stops before the missing op 3 even though
    // op 4 is resident and within commit_max.
    let run = journal.committed_headers_from(1, 4, usize::MAX);
    let ops: Vec<u64> = run.iter().map(|header| header.op).collect();
    assert_eq!(
        ops,
        vec![1, 2],
        "must stop at the op 3 gap, not skip to op 4"
    );

    assert!(
        journal.committed_headers_from(5, 4, usize::MAX).is_empty(),
        "from_op past commit_max yields nothing"
    );

    // The limit truncates the run rather than skipping ahead in it, so the
    // caller resumes at the op it stopped on.
    let bounded = journal.committed_headers_from(1, 4, 1);
    let ops: Vec<u64> = bounded.iter().map(|header| header.op).collect();
    assert_eq!(ops, vec![1], "the limit must cut the run at its front");
    assert!(
        journal.committed_headers_from(1, 4, 0).is_empty(),
        "a zero limit commits nothing"
    );
}

#[compio::test]
async fn given_reordered_duplicates_when_walking_should_follow_op_order_and_first_copy() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for (op, checksum) in [(3, 30), (1, 10), (4, 40), (2, 20), (1, 11), (2, 21)] {
        let entry = build_prepare(op, HEADER_SIZE).transmute_header(
            |mut old, header: &mut PrepareHeader| {
                old.checksum = checksum;
                *header = old;
            },
        );
        journal.append(entry.into_frozen()).await.unwrap();
    }

    let run: Vec<_> = journal
        .committed_headers_from(1, u64::MAX, usize::MAX)
        .iter()
        .map(|header| (header.op, header.checksum))
        .collect();
    assert_eq!(run, vec![(1, 10), (2, 20), (3, 30), (4, 40)]);
}

/// Three-message batch with the broker append time (`base_timestamp`)
/// deliberately AFTER every producer stamp (`origin_timestamp` + deltas),
/// the layout every real batch has (the broker stamps later than the
/// producer). Timestamp polls filter on the broker time because that is
/// the timestamp replies surface per message.
fn build_timestamped_batch(base_timestamp: u64, origin_timestamp: u64) -> Vec<u8> {
    let mut messages = IggyMessages::with_capacity(3);
    for index in 0..3u64 {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                origin_timestamp: origin_timestamp + index,
                payload_length: 8,
                ..Default::default()
            },
            payload: Bytes::from_static(b"abcdefgh"),
            user_headers: None,
        });
    }
    let mut owned = SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages)
        .expect("build send_messages batch");
    owned.header.base_timestamp = base_timestamp;
    stamped_batch_record(owned)
}

/// Stamp `owned`'s checksum and lay it out as the `[256B batch header][blob]`
/// record a batch occupies in storage.
fn stamped_batch_record(mut owned: SendMessagesOwned) -> Vec<u8> {
    owned.header.batch_checksum = owned.header.checksum_for_blob(&owned.blob);
    let mut record = vec![0u8; COMMAND_HEADER_SIZE + owned.blob.len()];
    owned.header.encode_into(&mut record[..COMMAND_HEADER_SIZE]);
    record[COMMAND_HEADER_SIZE..].copy_from_slice(&owned.blob);
    record
}

/// A resident `SendMessages` prepare entry holding one batch of
/// `message_count` records with distinct `payload_len`-byte payloads, in
/// the `[PrepareHeader][256B batch header][blob]` layout
/// `try_push_resident_entry` decodes.
fn build_resident_prepare(message_count: usize, payload_len: usize) -> Frozen<4096> {
    build_message_prepare(1, 0, message_count, payload_len)
}

/// [`build_resident_prepare`] at a chosen op and stamped base offset, so a
/// journal can hold several batches in offset order.
fn build_message_prepare(
    op: u64,
    base_offset: u64,
    message_count: usize,
    payload_len: usize,
) -> Frozen<4096> {
    let mut messages = IggyMessages::with_capacity(message_count);
    for index in 0..message_count {
        let fill = u8::try_from(index % usize::from(u8::MAX)).expect("bounded by u8::MAX");
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: u32::try_from(payload_len).expect("payload_len fits u32"),
                ..Default::default()
            },
            payload: Bytes::from(vec![fill; payload_len]),
            user_headers: None,
        });
    }
    let mut owned = SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages)
        .expect("build send_messages batch");
    owned.header.base_offset = base_offset;
    let record = stamped_batch_record(owned);

    let mut prepare = build_prepare(op, PREPARE_HEADER_SIZE + record.len()).transmute_header(
        |header: PrepareHeader, send_messages: &mut PrepareHeader| {
            *send_messages = header;
            send_messages.operation = Operation::SendMessages;
        },
    );
    prepare.as_mut_slice()[PREPARE_HEADER_SIZE..].copy_from_slice(&record);
    prepare.into_frozen()
}

#[compio::test]
async fn given_a_large_direct_repair_when_copying_and_verifying_should_yield_and_reject_corruption()
{
    let entry = RingEntry {
        prepare: build_resident_prepare(1, 2 * REWRITE_YIELD_BYTES),
        body: Some(BodyPosition {
            segment_start: 0,
            position: 0,
        }),
    };
    let evicted = entry.evicted_header().unwrap();
    let mut share = RewriteShare::unpaced();
    let bytes = entry.prepare.as_slice();
    let mut copied = Owned::with_capacity(bytes.len());
    let mut copy = Box::pin(share.copy_in_strides(bytes, |piece| copied.extend_from_slice(piece)));
    assert!(futures::poll!(copy.as_mut()).is_pending());
    copy.await;
    let mut repair = Box::pin(evicted.verified(copied, Some(&mut share)));
    assert!(futures::poll!(repair.as_mut()).is_pending());
    assert_eq!(repair.await.unwrap().as_slice(), entry.prepare.as_slice());

    let mut corrupt = Owned::with_capacity(bytes.len());
    corrupt.extend_from_slice(bytes);
    *corrupt.as_mut_slice().last_mut().unwrap() ^= 1;
    let error = evicted
        .verified(corrupt, Some(&mut share))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

/// A header-only consumer offset prepare: the shape every auto-commit
/// journals, carrying no batch.
fn build_control_prepare(op: u64) -> Frozen<4096> {
    build_prepare(op, HEADER_SIZE + 16)
        .transmute_header(|header: PrepareHeader, control: &mut PrepareHeader| {
            *control = header;
            control.operation = Operation::StoreConsumerOffset;
        })
        .into_frozen()
}

fn build_command_prepare(op: u64) -> Frozen<4096> {
    build_prepare(op, HEADER_SIZE + 16)
        .transmute_header(|header: PrepareHeader, command: &mut PrepareHeader| {
            *command = header;
            command.operation = Operation::StateMachineCommand;
            command.commit = op - 1;
        })
        .into_frozen()
}

/// Ops 1 and 4 carry messages, 2 and 5 are commands, 3 is a consumer
/// offset op.
async fn interleaved_journal() -> PartitionJournal<PartitionJournalMemStorage> {
    journal_with(&[
        build_message_prepare(1, 0, 1, 8),
        build_command_prepare(2),
        build_control_prepare(3),
        build_message_prepare(4, 1, 1, 8),
        build_command_prepare(5),
    ])
    .await
}

#[compio::test]
async fn given_ops_past_a_gap_in_both_logs_when_looking_up_the_next_held_op_should_find_the_lowest()
{
    let journal = journal_with(&[
        build_message_prepare(1, 0, 1, 8),
        build_command_prepare(4),
        build_message_prepare(6, 1, 1, 8),
        build_command_prepare(7),
    ])
    .await;

    assert_eq!(journal.held_from(1), Some(1));
    assert_eq!(journal.held_from(2), Some(4), "a command past the gap");
    assert_eq!(journal.held_from(5), Some(6), "an entry past the gap");
    assert_eq!(journal.held_from(7), Some(7));
    assert_eq!(journal.held_from(8), None);
}

#[compio::test]
async fn given_commands_between_entries_when_looking_up_by_op_should_answer_from_both_logs() {
    let journal = interleaved_journal().await;

    assert_eq!(journal.held_through(0), 5);
    assert_eq!(journal.last_op(), Some(5));
    assert_eq!(journal.held_below(5), Some(4));
    assert_eq!(journal.held_below(4), Some(3));
    for op in 1..=5 {
        assert!(journal.holds_op(op), "op {op}");
        assert_eq!(journal.header_by_op(op).map(|header| header.op), Some(op));
        assert!(journal.repair_entry(op).is_some(), "op {op}");
    }
    assert_eq!(
        journal
            .repair_headers_in(1..=5)
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
    assert!(journal.repaired_window_shape(0, 5).complete);
    assert_eq!(
        journal
            .committed_headers_from(1, 5, usize::MAX)
            .iter()
            .map(|header| header.op)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
    // Polls, flushes and the control-op bound see the data log only.
    assert_eq!(entry_ops(&journal.resident_entries()), vec![1, 3, 4]);
    assert_eq!(journal.resident_control_ops(), 1);
    assert_eq!(journal.resident_messages(), 2);
    assert_eq!(journal.command_ops(), vec![2, 5]);
}

#[compio::test]
async fn given_commands_between_entries_when_flushing_should_step_over_them() {
    let journal = interleaved_journal().await;
    // Ops 1 to 4 are contiguous once the command at 2 fills its gap.
    assert_eq!(journal.committed_prefix_len(0, 4), 3);
    assert_eq!(journal.committed_prefix_len(0, 1), 1);
    // A command at the front starts the prefix right above the flushed ops.
    let leading =
        journal_with(&[build_command_prepare(1), build_message_prepare(2, 0, 1, 8)]).await;
    assert_eq!(leading.committed_prefix_len(0, 2), 1);
    // A missing op is a hole either way.
    let holed = journal_with(&[
        build_message_prepare(1, 0, 1, 8),
        build_message_prepare(4, 1, 1, 8),
        build_command_prepare(2),
    ])
    .await;
    assert_eq!(holed.held_through(0), 2);
}

#[compio::test]
async fn given_commands_when_removing_a_suffix_should_drop_both_logs_and_refill() {
    let journal = interleaved_journal().await;
    assert_eq!(journal.remove_range(4..=u64::MAX).await.unwrap(), 2);
    assert_eq!(journal.last_op(), Some(3));
    assert_eq!(journal.held_through(0), 3);
    journal.append(build_command_prepare(4)).await.unwrap();
    assert_eq!(journal.held_through(0), 4);
    assert_eq!(journal.commands_in(4..=4), 1);
    journal.clear_all();
    assert!(journal.holds_no_ops());
}

#[compio::test]
async fn given_committed_commands_when_releasing_should_raise_the_repair_floor() {
    let journal = journal_with(&[build_command_prepare(1), build_command_prepare(2)]).await;
    assert_eq!(journal.repair_retained_from(), Some(1));
    journal.retain_commands_from(2);
    assert_eq!(journal.repair_retained_from(), Some(2));
    journal
        .restore_checkpoint_prepare(3, build_command_prepare(3), None)
        .unwrap();
    assert_eq!(journal.commands_in(3..=3), 1);
    assert_eq!(journal.repair_retained_from(), Some(3));
}

/// Nothing serves a released command without repair retention, so every
/// checkpointed command goes and only the ones above the checkpoint stay.
#[compio::test]
async fn given_no_repair_retention_when_releasing_should_drop_every_checkpointed_command() {
    let commands: Vec<_> = (1..=4).map(build_command_prepare).collect();
    let retained = journal_with(&commands).await;
    assert!(!retained.release_checkpointed_commands(3));
    assert_eq!(
        retained.commands_in(..),
        4,
        "within the caps, repair keeps them"
    );

    let unretained = journal_with(&commands).await;
    unretained.set_repair_retention(false);
    assert!(!unretained.release_checkpointed_commands(3));
    assert_eq!(unretained.commands_in(..), 1);
    assert_eq!(unretained.commands_in(4..=4), 1);
    assert_eq!(unretained.repair_retained_from(), Some(4));
}

/// A completed suffix repair asks about the window above its target,
/// which is empty, while commands are still held.
#[compio::test]
#[expect(
    clippy::reversed_empty_ranges,
    reason = "the test passes a reversed range on purpose: it must find no op"
)]
async fn given_held_commands_when_the_repair_window_is_empty_should_report_it_complete() {
    let journal =
        journal_with(&[build_message_prepare(1, 0, 1, 8), build_command_prepare(2)]).await;
    assert!(journal.repaired_window_shape(2, 2).complete);
    assert!(journal.repaired_window_shape(5, 2).complete);
    assert!(journal.repaired_window_shape(0, 2).complete);
    assert!(!journal.repaired_window_shape(0, 3).complete);
    assert!(!journal.holds_op_in(3..=2));
}

fn entry_ops(entries: &[Frozen<4096>]) -> Vec<u64> {
    entries
        .iter()
        .map(|entry| {
            bytemuck::checked::try_from_bytes::<PrepareHeader>(&entry[..PREPARE_HEADER_SIZE])
                .expect("entry holds a valid prepare header")
                .op
        })
        .collect()
}

#[compio::test]
async fn resident_message_entries_skip_control_ops() {
    // Batches at ops 1, 3, 5 (three offsets each) interleaved with the
    // offset ops a polling group journals between them.
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in 1..=6u64 {
        let entry = if op % 2 == 1 {
            build_message_prepare(op, (op - 1) / 2 * 3, 3, 8)
        } else {
            build_control_prepare(op)
        };
        journal.append(entry).await.expect("append");
    }
    assert_eq!(
        entry_ops(&journal.resident_message_entries()),
        vec![1, 3, 5]
    );
    assert_eq!(journal.resident_control_ops(), 3);

    // Eviction drops the evicted batches from the poll view.
    journal.evict_prefix(2);
    assert_eq!(entry_ops(&journal.resident_message_entries()), vec![3, 5]);
    assert_eq!(journal.resident_control_ops(), 2);
}

#[compio::test]
async fn resident_control_ops_follow_every_rebuild() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in 1..=4u64 {
        journal
            .append(build_control_prepare(op))
            .await
            .expect("append");
    }
    journal
        .append(build_message_prepare(5, 0, 3, 8))
        .await
        .expect("append");
    assert_eq!(journal.resident_control_ops(), 4);

    journal.evict_prefix(2);
    assert_eq!(journal.resident_control_ops(), 2, "ops 3 and 4 stay");

    journal.truncate_from(4).await.expect("truncate");
    assert_eq!(journal.resident_control_ops(), 1, "only op 3 survives");

    journal.commit();
    assert_eq!(journal.resident_control_ops(), 0);

    journal
        .append(build_control_prepare(6))
        .await
        .expect("append");
    journal.clear_all();
    assert_eq!(journal.resident_control_ops(), 0);
}

/// What readers see of the resident journal. The storage offsets of an
/// eviction and of a rebuild differ, so entries are read back through them
/// instead of compared. Probing `held_through` also seeds its cached run.
#[derive(Debug, PartialEq)]
struct ResidentView {
    entry_ops: Vec<u64>,
    headers: Vec<Option<PrepareHeader>>,
    reads: Vec<(u64, Option<u64>)>,
    offsets: BTreeMap<u64, u64>,
    timestamps: BTreeMap<(u64, u64), u64>,
    held_through: Vec<u64>,
    control_ops: usize,
    totals: (u64, u64),
    out_of_order: bool,
}

#[expect(
    unsafe_code,
    reason = "the view reads private cells of the journal and calls only journal methods that read \
              them while the references live"
)]
fn resident_view(
    journal: &PartitionJournal<PartitionJournalMemStorage>,
    top_op: u64,
) -> ResidentView {
    let inner = unsafe { &*journal.inner.get() };
    let entries = journal.resident_entries();
    let folded = entries.iter().fold((0, 0), |(messages, size), entry| {
        let header =
            bytemuck::checked::try_from_bytes::<PrepareHeader>(&entry[..PREPARE_HEADER_SIZE])
                .expect("entry holds a valid prepare header");
        RetainedBatchMeta::of(header, entry).map_or((messages, size), |meta| {
            (
                messages + u64::from(meta.message_count),
                size + meta.total_size,
            )
        })
    });
    let totals = (journal.resident_messages(), journal.resident_message_size());
    assert_eq!(totals, folded, "the totals must count the resident batches");
    ResidentView {
        entry_ops: entry_ops(&entries),
        headers: (0..=top_op).map(|op| journal.header_by_op(op)).collect(),
        reads: unsafe { &*journal.op_to_storage_offset.get() }
            .iter()
            .map(|(&op, &storage_offset)| {
                let entry = inner.storage.read_at_sync(storage_offset);
                (op, entry.map(|entry| entry_ops(&[entry])[0]))
            })
            .collect(),
        offsets: unsafe { &*journal.offset_to_op.get() }.clone(),
        timestamps: unsafe { &*journal.timestamp_to_op.get() }.clone(),
        held_through: (0..=top_op)
            .map(|floor| journal.held_through(floor))
            .collect(),
        control_ops: journal.resident_control_ops(),
        totals,
        out_of_order: journal.out_of_order.get(),
    }
}

async fn journal_with(entries: &[Frozen<4096>]) -> PartitionJournal<PartitionJournalMemStorage> {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for entry in entries {
        journal.append(entry.clone()).await.expect("append");
    }
    journal
}

#[compio::test]
async fn given_journal_shapes_when_evicting_a_prefix_should_leave_what_a_rebuild_leaves() {
    // `(op, base offset)` per entry, `None` for an offset op. The shapes:
    // batches between offset ops, two batches at one base offset, and a
    // duplicated op that a prefix either takes whole or splits.
    let shapes: [&[(u64, Option<u64>)]; 3] = [
        &[
            (1, Some(0)),
            (2, None),
            (3, Some(3)),
            (4, None),
            (5, Some(6)),
            (6, Some(9)),
            (7, None),
        ],
        &[(1, Some(0)), (2, Some(3)), (3, Some(3)), (4, Some(6))],
        &[(1, Some(0)), (2, None), (2, None), (3, Some(3)), (4, None)],
    ];
    for shape in shapes {
        let entries: Vec<_> = shape
            .iter()
            .zip(0u128..)
            .map(|(&(op, base_offset), checksum)| {
                base_offset.map_or_else(
                    || {
                        build_prepare(op, HEADER_SIZE + 16)
                            .transmute_header(|mut old, header: &mut PrepareHeader| {
                                old.checksum = checksum;
                                *header = old;
                            })
                            .into_frozen()
                    },
                    |base_offset| build_message_prepare(op, base_offset, 3, 8),
                )
            })
            .collect();
        let next_op = shape.iter().map(|(op, _)| op).max().unwrap() + 1;
        let next = build_message_prepare(next_op, 100, 3, 8);
        for count in 0..=entries.len() + 1 {
            let popped = journal_with(&entries).await;
            let rebuilt = journal_with(&entries).await;
            resident_view(&popped, next_op);
            resident_view(&rebuilt, next_op);

            popped.evict_prefix(count);
            rebuilt.rebuild_without_prefix(count);
            assert_eq!(
                resident_view(&popped, next_op),
                resident_view(&rebuilt, next_op),
                "shape {shape:?}, evicting {count}"
            );

            // Positions taken after the eviction must stay right too.
            for journal in [&popped, &rebuilt] {
                journal.append(next.clone()).await.expect("append");
            }
            popped.evict_prefix(1);
            rebuilt.rebuild_without_prefix(1);
            assert_eq!(
                resident_view(&popped, next_op),
                resident_view(&rebuilt, next_op),
                "shape {shape:?}, evicting {count} and then 1"
            );
        }
    }
}

#[compio::test]
async fn given_a_backfill_inside_the_prefix_when_evicting_should_flush_the_tail_in_order() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for op in [1u64, 2, 5, 3, 4] {
        journal
            .append(build_control_prepare(op))
            .await
            .expect("append");
    }
    assert_eq!(journal.committed_prefix_len(0, u64::MAX), 0);

    journal.evict_prefix(3);

    assert_eq!(entry_ops(&journal.resident_entries()), vec![3, 4]);
    assert_eq!(
        journal.committed_prefix_len(0, u64::MAX),
        2,
        "the out-of-order pair left with the prefix"
    );
}

#[compio::test]
async fn given_every_rebuild_when_counting_resident_messages_should_count_the_batches() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    for (op, base_offset) in [(1u64, 0u64), (3, 6), (4, 9), (2, 3)] {
        journal
            .append(build_message_prepare(op, base_offset, 3, 8))
            .await
            .expect("append");
    }
    let batch_size = journal.resident_message_size() / 4;
    assert_eq!(journal.resident_messages(), 12);

    assert!(journal.sort_by_op());
    assert_eq!(journal.resident_messages(), 12, "sorting keeps every batch");

    journal.evict_prefix(1);
    assert_eq!(journal.resident_messages(), 9);
    assert_eq!(journal.resident_message_size(), 3 * batch_size);

    journal.truncate_from(4).await.expect("truncate");
    assert_eq!(journal.resident_messages(), 6, "ops 2 and 3 stay");

    journal.commit();
    assert_eq!(journal.resident_messages(), 0);

    journal
        .append(build_message_prepare(5, 12, 3, 8))
        .await
        .expect("append");
    journal.clear_all();
    assert_eq!(
        (journal.resident_messages(), journal.resident_message_size()),
        (0, 0)
    );
}

fn offset_lookup(offset: u64, count: u32) -> MessageLookup {
    MessageLookup::Offset {
        offset,
        count,
        ceiling: u64::MAX,
    }
}

#[test]
fn timestamp_poll_at_exact_broker_timestamp_includes_the_batch() {
    // A client polls with a timestamp read from a previous reply, which is
    // the batch `base_timestamp`. Filtering on the producer origin clock
    // (always a little earlier) made `origin >= base` false and silently
    // skipped the message stamped exactly at the queried time.
    let record = build_timestamped_batch(1_000, 900);
    let batch = decode_batch_slice(&record).expect("batch decodes");

    let at_exact = select_batch_slice(
        &batch,
        MessageLookup::Timestamp {
            timestamp: 1_000,
            first_offset: 0,
            count: 10,
            ceiling: u64::MAX,
        },
        0,
    )
    .expect("selection at the exact broker timestamp");
    assert_eq!(
        at_exact.matched_messages, 3,
        "poll at the reported timestamp must include the whole batch"
    );

    assert!(
        select_batch_slice(
            &batch,
            MessageLookup::Timestamp {
                timestamp: 1_001,
                first_offset: 0,
                count: 10,
                ceiling: u64::MAX,
            },
            0,
        )
        .is_none(),
        "poll past the broker timestamp must match nothing"
    );
}

/// A short poll into a large resident batch ships a rewritten header plus
/// a body slice. Left as a slice of the prepare, that body would keep the
/// whole entry alive after `evict_prefix` drained it from the journal.
#[test]
fn resident_partial_selection_copies_out_of_a_large_prepare() {
    let prepare = build_resident_prepare(1_000, 300);
    let query = offset_lookup(500, 1);
    let batch = decode_prepare_slice_trusted(prepare.as_slice()).expect("prepare decodes");
    let selection = select_batch_slice(&batch, query, 0).expect("record 500 is selected");
    let expected_body = &batch.blob()[selection.start..selection.end];
    assert!(
        expected_body.len() < prepare.len() / SPARSE_CHUNK_PIN_DIVISOR,
        "fixture must select a sparse fraction of the prepare"
    );

    let (fragments, last_matching_offset, matched) =
        select_resident(std::slice::from_ref(&prepare), query).expect("one record matches");
    assert_eq!(matched, 1);
    assert_eq!(last_matching_offset, Some(500));
    assert_eq!(fragments.len(), 2, "rewritten header plus body slice");
    let (header, body) = (&fragments[0], &fragments[1]);
    assert!(
        !body.borrows_from(&prepare),
        "sparse body must be copied out of the prepare"
    );
    assert_eq!(body.as_slice(), expected_body);
    assert_eq!(header.len(), COMMAND_HEADER_SIZE);
    assert!(
        !header.borrows_from(&body.clone().into_frozen()),
        "the owned header must stay out of the compact copy"
    );
    let rewritten = BatchHeader::decode(header.as_slice()).expect("rewritten header decodes");
    assert_eq!(rewritten.message_count, 1);
}

/// The fragments that serve all of `record`, a linked batch, as one batch.
fn served_linked(record: &[u8]) -> Vec<u8> {
    let mut owned = Owned::<4096>::with_capacity(record.len());
    owned.extend_from_slice(record);
    let source = Frozen::from(owned);
    let batch = decode_batch_slice_with(&source, BatchIntegrity::LayoutOnly).unwrap();
    let selection = select_batch_slice(&batch, offset_lookup(0, u32::MAX), 0).unwrap();
    let mut fragments = PollFragments::<4096>::new();
    let (mut last, mut matched) = (None, 0);
    push_selected_batch_fragments(
        &mut fragments,
        &mut last,
        &mut matched,
        &source,
        0,
        &batch,
        selection,
    );
    fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().to_vec())
        .collect()
}

fn linked_record() -> Vec<u8> {
    let mut messages = IggyMessages::with_capacity(3);
    for _ in 0..3 {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: 4,
                ..Default::default()
            },
            payload: Bytes::from_static(b"data"),
            user_headers: None,
        });
    }
    let owned = SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
    let mut record = stamped_batch_record(owned);
    linked::mark_linked(&mut record, LinkedStart::Next).unwrap();
    record
}

#[test]
fn given_a_whole_linked_batch_when_served_should_send_it_unlinked_and_signed() {
    let served = served_linked(&linked_record());

    let batch = decode_batch_slice(&served).unwrap();
    assert_eq!(batch.header.linked, None);
    assert!(!linked::carries_linked_flags(&served));
}

#[test]
fn given_a_whole_linked_batch_with_a_damaged_header_when_served_should_fail_its_checksum() {
    let mut record = linked_record();
    record[24] ^= 0xff;

    let served = served_linked(&record);

    assert!(!linked::carries_linked_flags(&served));
    assert!(decode_batch_slice(&served).is_err());
}

#[test]
fn resident_whole_batch_selection_keeps_the_zero_copy_slice() {
    let prepare = build_resident_prepare(1_000, 300);

    let (fragments, last_matching_offset, matched) =
        select_resident(std::slice::from_ref(&prepare), offset_lookup(0, 1_000))
            .expect("whole batch matches");
    assert_eq!(matched, 1_000);
    assert_eq!(last_matching_offset, Some(999));
    assert_eq!(fragments.len(), 1, "a whole batch ships its original bytes");
    assert!(
        fragments[0].borrows_from(&prepare),
        "dense selection keeps the zero-copy path"
    );
    assert_eq!(fragments[0].len(), prepare.len() - PREPARE_HEADER_SIZE);
}

/// The resident copy runs inline on the shard pump, so past the byte cap
/// a sparse selection stays a zero-copy slice even though it pins the
/// prepare.
#[test]
fn resident_sparse_copy_stops_at_the_byte_cap() {
    let prepare = build_resident_prepare(2_000, 300);
    let query = offset_lookup(0, 200);
    let batch = decode_prepare_slice_trusted(prepare.as_slice()).expect("prepare decodes");
    let selection = select_batch_slice(&batch, query, 0).expect("200 records are selected");
    let selected = selection.end - selection.start;
    assert!(
        selected > RESIDENT_SPARSE_COPY_MAX_BYTES
            && selected < prepare.len() / SPARSE_CHUNK_PIN_DIVISOR,
        "fixture must select a sparse fraction that is over the copy cap"
    );

    let (fragments, _, _) =
        select_resident(std::slice::from_ref(&prepare), query).expect("records match");
    assert_eq!(fragments.len(), 2, "rewritten header plus body slice");
    assert!(
        fragments[1].borrows_from(&prepare),
        "over the cap the body must stay a slice of the prepare"
    );
}

/// A sparse match must not pin the whole disk chunk: the matched bytes
/// are copied out byte-for-byte and the fragments stop borrowing the
/// chunk allocation. A dense match keeps the zero-copy slices, and
/// fragments that already own their bytes (rewritten batch headers) are
/// never touched.
#[test]
fn unpin_sparse_source_bounds_chunk_retention() {
    let chunk_len = 1 << 20;
    let mut backing = Owned::<4096>::zeroed(chunk_len);
    for (position, byte) in backing.as_mut_slice().iter_mut().enumerate() {
        *byte = u8::try_from(position % 251).unwrap();
    }
    let chunk = Frozen::from(backing);

    let mut fragments = PollFragments::<4096>::new();
    fragments.push(Fragment::whole(Owned::<4096>::zeroed(256).into()));
    fragments.push(Fragment::slice(chunk.clone(), 512, 512 + 600));
    fragments.push(Fragment::slice(chunk.clone(), 4096, 4096 + 300));
    let first = fragments[1].as_slice().to_vec();
    let second = fragments[2].as_slice().to_vec();
    unpin_sparse_source(&mut fragments, 0, &chunk, chunk.len(), usize::MAX);
    assert!(
        !fragments[1].borrows_from(&chunk) && !fragments[2].borrows_from(&chunk),
        "sparse slices must be copied out of the chunk"
    );
    assert_eq!(fragments[1].as_slice(), &first[..]);
    assert_eq!(fragments[2].as_slice(), &second[..]);
    assert!(
        fragments[1].borrows_from(&fragments[2].clone().into_frozen()),
        "copies pack into one compact allocation"
    );
    assert_eq!(fragments[0].len(), 256);

    let mut fragments = PollFragments::<4096>::new();
    fragments.push(Fragment::slice(
        chunk.clone(),
        0,
        chunk_len / SPARSE_CHUNK_PIN_DIVISOR,
    ));
    unpin_sparse_source(&mut fragments, 0, &chunk, chunk.len(), usize::MAX);
    assert!(
        fragments[0].borrows_from(&chunk),
        "dense slice keeps the zero-copy path"
    );
}
#[test]
fn selected_message_count_does_not_include_offset_holes() {
    let entries = vec![
        build_message_prepare(1, 0, 1, 8),
        build_message_prepare(2, 100, 1, 8),
    ];
    let (fragments, last, count) = select_resident(
        &entries,
        MessageLookup::Offset {
            offset: 0,
            count: 3,
            ceiling: 100,
        },
    )
    .unwrap();
    assert!(!fragments.is_empty());
    assert_eq!(last, Some(100));
    assert_eq!(count, 2);
}

fn body_position(op: u64) -> BodyPosition {
    BodyPosition {
        segment_start: 0,
        position: op * 4096,
    }
}

#[compio::test]
async fn direct_window_spans_flush_and_resident_batches_up_to_the_commit_frontier() {
    let entries = [
        build_message_prepare(1, 0, 3, RING_PAYLOAD_LEN),
        build_control_prepare(2),
        build_message_prepare(3, 3, 3, RING_PAYLOAD_LEN),
        build_message_prepare(4, 6, 3, RING_PAYLOAD_LEN),
    ];
    let journal = journal_with(&entries).await;
    journal.set_disk_io(DiskIo::Direct);
    journal.evict_prefix_located(3, |op| Some(body_position(op)));
    assert_eq!(journal.window_floor(), Some(0));
    assert_eq!(journal.oldest_resident_offset(), Some(6));
    for ceiling in [1, 3, 5, 6, 8] {
        let query = MessageLookup::Offset {
            offset: 1,
            count: 10,
            ceiling,
        };
        let ((actual, last, count), limited) = journal.get_sync(&query, usize::MAX).unwrap();
        let (expected, _, _) = select_resident(&entries, query).unwrap();
        assert_eq!(last, Some(ceiling));
        assert_eq!(u64::from(count), ceiling);
        assert!(!limited);
        let bytes = |fragments: &PollFragments<4096>| {
            fragments
                .iter()
                .flat_map(|fragment| fragment.as_slice().iter().copied())
                .collect::<Vec<_>>()
        };
        assert_eq!(bytes(&actual), bytes(&expected));
    }
    let ((_, last, count), limited) = journal.get_sync(&offset_lookup(1, 10), 1).unwrap();
    assert_eq!((last, count, limited), (Some(2), 2, true));
    let metrics = journal.take_window_metrics().unwrap();
    let (offsets, window_bytes) = journal.window_occupancy();
    assert_eq!(offsets, 9);
    assert_eq!(
        window_bytes,
        3 * (entries[0].len() - PREPARE_HEADER_SIZE) as u64
    );
    assert!(metrics.served_bytes > 0);
    assert_eq!(journal.take_window_metrics().unwrap().served_bytes, 0);
    journal.clear_all();
    assert_eq!(journal.window_floor(), None);
    assert_eq!(
        journal.take_window_metrics().unwrap(),
        PollWindowMetrics::default()
    );
}

#[compio::test]
async fn direct_window_ignores_bodies_below_a_released_op_and_limits_off_pump_pins() {
    let entries = (1..=6)
        .map(|op| build_message_prepare(op, op - 1, 1, RING_PAYLOAD_LEN))
        .collect::<Vec<_>>();
    let journal = journal_with(&entries).await;
    journal.set_disk_io(DiskIo::Direct);
    journal.set_ring_caps(EVICTED_RING_CAPACITY, 4 * entries[0].len() as u64);
    journal.evict_prefix_located(5, |op| (op > 1).then_some(body_position(op)));
    assert!(journal.repair_entry(1).is_some());
    assert!(journal.evicted_header(2).is_some());
    assert_eq!(journal.window_floor(), Some(2));
    assert_eq!(journal.window_position(), Some(body_position(3)));
    let snapshot = journal.window_snapshot(
        offset_lookup(0, 6),
        journal.window_position(),
        4,
        entries[2].allocation_bytes() + size_of::<JournalBuffer>(),
    );
    assert_eq!(snapshot.entries.len(), 1);
    assert_eq!(snapshot.entries.capacity(), 1);
    assert!(snapshot.entries[0].shares_allocation(&entries[2]));
    assert!(snapshot.limited);
    assert_eq!(
        journal
            .window_snapshot(
                offset_lookup(0, 4),
                journal.window_position(),
                2,
                usize::MAX
            )
            .entries
            .len(),
        2
    );
    journal.forget_released_through(2);
    assert_eq!(journal.window_floor(), Some(2));
    journal.release_ring_bodies(usize::MAX, None);
    assert_eq!(journal.window_floor(), Some(4));
    assert_eq!(
        select_resident(&snapshot.entries, offset_lookup(2, 1))
            .unwrap()
            .1,
        Some(2)
    );
}

#[compio::test]
async fn direct_window_on_one_copy_never_changes_the_donor_repair_view() {
    let buffered = PartitionJournal::<PartitionJournalMemStorage>::default();
    let direct = PartitionJournal::<PartitionJournalMemStorage>::default();
    direct.set_disk_io(DiskIo::Direct);
    let budget = Rc::new(RepairRingBudget::new(usize::MAX));
    direct
        .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, 0))
        .unwrap();
    let checkpoint = build_message_prepare(1, 0, 1, RING_PAYLOAD_LEN);
    let tail = [
        build_message_prepare(2, 1, 1, RING_PAYLOAD_LEN),
        build_control_prepare(3),
        build_command_prepare(4),
        build_message_prepare(5, 2, 1, RING_PAYLOAD_LEN),
        build_message_prepare(6, 3, 1, RING_PAYLOAD_LEN),
    ];
    for journal in [&buffered, &direct] {
        journal.set_repair_retention(false);
        journal.set_ring_caps(2, u64::MAX);
        journal
            .restore_checkpoint_prepare(1, checkpoint.clone(), Some(body_position(1)))
            .unwrap();
        for prepare in &tail {
            journal.append(prepare.clone()).await.unwrap();
            journal.evict_prefix_located(1, |op| Some(body_position(op)));
        }
        assert!(!journal.release_checkpointed_commands(6));
    }
    assert_eq!(direct.window_floor(), Some(2));
    assert_eq!(buffered.window_floor(), None);
    assert_eq!(
        direct.repair_retained_from(),
        buffered.repair_retained_from()
    );
    assert_eq!(
        direct.memory_retained_from(),
        buffered.memory_retained_from()
    );
    for op in 1..=6 {
        assert_eq!(
            direct.repair_entry(op).as_deref(),
            buffered.repair_entry(op).as_deref()
        );
        assert_eq!(direct.repair_header(op), buffered.repair_header(op));
        assert!(direct.evicted_header(op).is_none());
    }
    assert_eq!(direct.release_ring_bodies(usize::MAX, Some(1)).dropped, 2);
    assert_eq!(direct.window_floor(), None);
    assert!(direct.repair_entry(1).is_some());
    assert_eq!(budget.usage().charged_bytes, budget.usage().floor_bytes);
}

#[compio::test]
async fn direct_window_one_copy_discards_a_discontinuous_prefix_and_even_the_newest_over_cap() {
    let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
    journal.set_disk_io(DiskIo::Direct);
    journal.set_repair_retention(false);
    for (op, offset) in [(1, 0), (2, 1), (3, 4)] {
        journal
            .append(build_message_prepare(op, offset, 1, RING_PAYLOAD_LEN))
            .await
            .unwrap();
    }
    journal.evict_prefix_located(3, |op| Some(body_position(op)));
    assert_eq!(journal.window_floor(), Some(4));
    journal.set_ring_caps(1, 1);
    journal
        .append(build_message_prepare(4, 5, 1, RING_PAYLOAD_LEN))
        .await
        .unwrap();
    journal.evict_prefix_located(1, |op| Some(body_position(op)));
    assert_eq!(journal.window_floor(), None);
    assert_eq!(journal.evicted_ring_occupancy(), (0, 0));
}

#[compio::test]
async fn direct_floor_reserves_before_append_recovery_and_transfer_and_returns_room_on_clear() {
    let capacity = ring_body_bytes() + window::INDEX_BYTES;
    let budget = Rc::new(RepairRingBudget::new(capacity));
    let build = |partition| {
        let journal = PartitionJournal::<PartitionJournalMemStorage>::default();
        journal.set_disk_io(DiskIo::Direct);
        journal
            .attach_ring_budget(Rc::clone(&budget), IggyNamespace::new(1, 1, partition))
            .unwrap();
        journal
    };
    let first = build(0);
    let second = build(1);
    let message = build_message_prepare(1, 0, 1, RING_PAYLOAD_LEN);
    let command = build_command_prepare(2);
    let installing = first
        .reserve_install_floor(Operation::SendMessages, message.len(), None)
        .unwrap();
    assert!(second.append(message.clone()).await.is_err());
    drop(installing);
    first.append(message.clone()).await.unwrap();
    assert!(second.append(message.clone()).await.is_err());
    assert!(
        second
            .reserve_install_floor(Operation::SendMessages, message.len(), None)
            .is_err()
    );
    assert!(
        second
            .restore_checkpoint_prepare(1, message.clone(), None)
            .is_err()
    );
    assert_eq!(second.resident_count(), 0);
    assert!(second.repair_entry(1).is_none());
    first.evict_prefix_located(1, |op| Some(body_position(op)));
    assert_eq!(budget.usage().floor_bytes, capacity);
    assert!(first.append(command.clone()).await.is_err());
    assert!(first.repair_entry(1).is_some());
    let recovered = PartitionJournal::<PartitionJournalMemStorage>::default();
    recovered.set_disk_io(DiskIo::Direct);
    recovered
        .restore_checkpoint_prepare(1, message, None)
        .unwrap();
    let namespace = IggyNamespace::new(1, 1, 2);
    assert!(
        recovered
            .attach_ring_budget(Rc::clone(&budget), namespace)
            .is_err()
    );
    first.clear_all();
    recovered
        .attach_ring_budget(Rc::clone(&budget), namespace)
        .unwrap();
    assert_eq!(budget.usage().floor_bytes, capacity);
    drop(recovered);
    second.append(command).await.unwrap();
    second.mark_committed(2);
    assert!(budget.usage().floor_bytes > 0);
    assert!(budget.usage().floor_bytes <= capacity);
    second.mark_committed(3);
    assert_eq!(budget.usage().floor_bytes, 0);
    first.append(build_control_prepare(1)).await.unwrap();
}
