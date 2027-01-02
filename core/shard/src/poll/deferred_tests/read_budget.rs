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

use super::*;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE};
use server_common::disk_io::DiskIo;
use server_common::poll::{IMMEDIATE_REPLY_BYTES, metrics as poll_metrics};

#[compio::test]
async fn given_two_resident_batches_when_both_fit_the_wire_limit_should_return_both_in_either_mode()
{
    for mode in [DiskIo::Buffered, DiskIo::Direct] {
        let owner = owner(&["first"]).await;
        commit(&owner, &["second"], 2).await;
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .set_disk_io(mode);
        let mut poll = request(&owner, 2, false, false);
        poll.options.max_bytes = 1024;
        let replies = submit(&owner, poll).await;
        assert_eq!(offsets(&replies), [0, 1], "{mode:?}");
    }
}

#[compio::test]
async fn given_a_deferred_http_poll_when_max_bytes_cuts_a_batch_should_count_only_admitted_prefixes()
 {
    const FIRST: &str = "first";
    let mut owner = owner(&[FIRST, "second"]).await;
    owner.poll_completions = PollCompletionLane::new(1, &owner.metrics, DiskIo::Direct);
    let one_message =
        POLL_RESPONSE_HEADER_SIZE + BATCH_HEADER_SIZE + BATCH_MESSAGE_HEADER_SIZE + FIRST.len();
    let poll = |count| {
        let mut poll = request(&owner, count, false, false);
        poll.context.quota = PollQuotaIdentity::User(0);
        poll.options.max_bytes = u32::try_from(one_message).unwrap();
        poll
    };
    poll_metrics::REPLY_TRUNCATIONS.set(0);
    assert_eq!(offsets(&submit(&owner, poll(1)).await), [0]);
    assert_eq!(poll_metrics::REPLY_TRUNCATIONS.get(), 0);

    let budget = owner.poll_completions.reply_budget().unwrap();
    let occupied = budget.try_acquire(IMMEDIATE_REPLY_BYTES).unwrap();
    assert!(matches!(
        submit(&owner, poll(2)).await.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_eq!(poll_metrics::REPLY_TRUNCATIONS.get(), 0);
    drop(occupied);

    assert_eq!(offsets(&submit(&owner, poll(2)).await), [0]);
    assert_eq!(poll_metrics::REPLY_TRUNCATIONS.get(), 1);
}

#[compio::test]
async fn given_a_deferred_http_poll_when_reply_memory_is_full_should_refuse_before_auto_commit() {
    let mut owner = owner(&["first"]).await;
    owner.poll_completions = PollCompletionLane::new(1, &owner.metrics, DiskIo::Direct);
    let budget = owner.poll_completions.reply_budget().unwrap();
    let occupied = budget.try_acquire(IMMEDIATE_REPLY_BYTES).unwrap();
    let poll = || {
        let mut poll = request(&owner, 1, false, true);
        poll.context.quota = PollQuotaIdentity::User(0);
        poll.deadline = 0;
        poll
    };
    let rejected = submit(&owner, poll()).await;
    assert!(matches!(
        rejected.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_eq!(stored_offset(&owner, poll().consumer), None);
    drop(occupied);
    let replies = submit(&owner, poll()).await;
    let PartitionReadReply::Poll { fragments, .. } = replies.try_recv().unwrap() else {
        panic!("expected an admitted poll");
    };
    let permit = fragments[0].permit().unwrap().clone();
    drop(fragments);
    assert!(budget.used() > 0);
    drop(permit);
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn given_a_large_http_selection_when_packing_should_recheck_cancellation_before_auto_commit()
{
    let payload = "a".repeat(IMMEDIATE_REPLY_BYTES / 4);
    let mut owner = owner(&[&payload, &payload]).await;
    owner.set_deferred_poll_config(DeferredPollConfig {
        max_read_bytes: IMMEDIATE_REPLY_BYTES,
        ..Default::default()
    });
    owner.poll_completions = PollCompletionLane::new(1, &owner.metrics, DiskIo::Direct);
    let mut poll = request(&owner, 1, false, true);
    poll.context.quota = PollQuotaIdentity::User(0);
    poll.deadline = 0;
    let consumer = poll.consumer;
    let replies = submit(&owner, poll).await;
    pending(&replies);
    assert_eq!(stored_offset(&owner, consumer), None);
    let pack = owner
        .bus
        .spawned_tasks
        .borrow_mut()
        .pop()
        .expect("off-pump reply copy");
    drop(replies);
    pack.await;
    let completion = owner.poll_completions.try_recv().unwrap();
    owner.on_poll_completed(*completion).await;
    assert_eq!(stored_offset(&owner, consumer), None);
    assert_eq!(owner.poll_completions.reply_budget().unwrap().used(), 0);
    assert_released(&owner);
}

/// Fills the read budget with reservations the size of a fixture read, so
/// that dropping one makes room for exactly one such read.
fn hold_read_budget(owner: &TestShard) -> Vec<ReadReservation> {
    let bytes = read_bytes(owner);
    std::iter::from_fn(|| owner.deferred_polls.reserve_read(bytes).ok()).collect()
}

#[compio::test]
async fn resident_poll_completes_while_disk_reads_hold_the_whole_read_budget() {
    let owner = owner(&["first", "second"]).await;
    let held = hold_read_budget(&owner);
    assert!(!held.is_empty());
    assert!(matches!(
        owner.deferred_polls.reserve_read(read_bytes(&owner)),
        Err(IggyError::DeferredPollCapacityExceeded)
    ));
    let replies = submit(&owner, request(&owner, 2, false, false)).await;
    assert_eq!(offsets(&replies), [0, 1]);
}

#[compio::test]
async fn freed_read_budget_starts_refused_disk_reads_in_refusal_order() {
    let owner = owner(&["first"]).await;
    // One message is below `min_count`, so the older waiter parks after a
    // resident read and needs a disk read once the journal drops the batch.
    let older = submit(&owner, request(&owner, 2, false, false)).await;
    pending(&older);
    evict_messages_for_disk_dispatch(&owner, namespace());
    let mut held = hold_read_budget(&owner);
    let refused = submit(&owner, request(&owner, 2, false, false)).await;
    pending(&refused);
    assert_eq!(
        owner.deferred_polls.state.borrow().read_queue,
        BTreeSet::from([(0, 2)])
    );

    drop(held.pop());
    owner.bus.now.set(DEADLINE);
    owner.service_deferred_polls().await;
    {
        let state = owner.deferred_polls.state.borrow();
        assert!(state.waiters[&2].running, "the read refused first starts");
        assert!(
            !state.waiters[&1].running,
            "an older waiter queues behind a refused read"
        );
        assert_eq!(state.read_queue, BTreeSet::from([(DEADLINE, 1)]));
        assert!(state.ready.is_empty(), "a full budget wakes nobody");
    }

    // Dropping the captured read frees its completion slot and its
    // reservation, as a finished read does.
    owner.bus.spawned_tasks.borrow_mut().clear();
    assert!(
        owner
            .deferred_polls
            .poll_ready(&Context::from_waker(Waker::noop()))
            .is_ready(),
        "freed room wakes the pump"
    );
    owner.service_deferred_polls().await;
    let state = owner.deferred_polls.state.borrow();
    assert!(state.waiters[&1].running, "freed room wakes the next read");
    assert!(state.read_queue.is_empty());
}

#[compio::test]
async fn freed_read_budget_starts_a_refused_read_ahead_of_other_wakes() {
    let owner = owner(&["first"]).await;
    evict_messages_for_disk_dispatch(&owner, namespace());
    let mut held = hold_read_budget(&owner);
    // Admitted first, these waits take the lower ids, so a maintenance wake
    // queues them ahead of the refused read and fills a whole service turn.
    let waits: Vec<_> = (0..SERVICE_BUDGET)
        .map(|_| {
            wait(
                &owner,
                vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
            )
        })
        .collect();
    let refused = submit(&owner, request(&owner, 2, false, false)).await;
    let refused_id = u64::try_from(SERVICE_BUDGET).unwrap() + 1;
    assert_eq!(
        owner.deferred_polls.state.borrow().read_queue,
        BTreeSet::from([(0, refused_id)])
    );

    drop(held.pop());
    owner.deferred_polls.maintenance();
    owner.service_deferred_polls().await;
    pending(&refused);
    let state = owner.deferred_polls.state.borrow();
    assert!(
        state.waiters[&refused_id].running,
        "freed room goes to the refused read first"
    );
    assert!(state.read_queue.is_empty());
    assert_eq!(state.readiness.len(), waits.len());
}

#[compio::test]
async fn cancelled_refused_read_does_not_hold_back_later_reads() {
    let owner = owner(&["first"]).await;
    evict_messages_for_disk_dispatch(&owner, namespace());
    let mut held = hold_read_budget(&owner);
    let cancelled = submit(&owner, request(&owner, 2, false, false)).await;
    let later = submit(&owner, request(&owner, 2, false, false)).await;
    assert_eq!(owner.deferred_polls.state.borrow().read_queue.len(), 2);

    drop(cancelled);
    drop(held.pop());
    owner.service_deferred_polls().await;
    pending(&later);
    let state = owner.deferred_polls.state.borrow();
    assert!(!state.waiters.contains_key(&1));
    assert!(state.waiters[&2].running);
    assert!(state.read_queue.is_empty());
}

#[compio::test]
async fn disk_reads_reserve_three_parts_of_their_max_bytes_or_one_chunk() {
    // A small max_bytes must not let more reads start than chunk-sized parts fit.
    for (max_bytes, part) in [
        (DEFAULT_POLL_MAX_BYTES, DEFAULT_POLL_MAX_BYTES as usize),
        (4 << 10, READ_PART_MIN_BYTES),
    ] {
        let mut owner = owner(&["first"]).await;
        let per_read = READ_BUDGET_PARTS * part;
        let reads = owner.deferred_polls.config.borrow().max_inflight_bytes / per_read;
        owner.poll_completions =
            PollCompletionLane::new(reads + 1, &owner.metrics, DiskIo::Buffered);
        evict_messages_for_disk_dispatch(&owner, namespace());
        let mut replies = Vec::with_capacity(reads + 1);
        for _ in 0..=reads {
            let mut request = request(&owner, 2, false, false);
            request.options.max_bytes = max_bytes;
            replies.push(submit(&owner, request).await);
        }
        replies.iter().for_each(pending);
        let state = owner.deferred_polls.state.borrow();
        assert_eq!(
            state
                .waiters
                .values()
                .filter(|waiter| waiter.running)
                .count(),
            reads,
            "every read that fits the budget starts, max_bytes {max_bytes}"
        );
        assert_eq!(
            state.read_queue.len(),
            1,
            "the read past the budget waits, max_bytes {max_bytes}"
        );
        assert_eq!(
            owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
            reads * per_read,
            "max_bytes {max_bytes}"
        );
    }
}

#[compio::test]
async fn disk_read_of_a_small_count_reserves_the_bytes_that_its_count_selects() {
    const MAX_BYTES: u32 = 4 << 20;
    let whole = READ_BUDGET_PARTS * MAX_BYTES as usize;
    for (count, min_count, reserved) in [
        (1, 1, READ_BUDGET_PARTS * READ_PART_MIN_BYTES),
        (u32::MAX, 1, whole),
        // A short reply would leave it waiting for the rest.
        (2, 2, whole),
    ] {
        let owner = owner(&["first"]).await;
        evict_messages_for_disk_dispatch(&owner, namespace());
        let mut request = request(&owner, count, false, false);
        request.options.min_count = min_count;
        request.options.max_bytes = MAX_BYTES;
        pending(&submit(&owner, request).await);
        assert_eq!(
            owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
            reserved,
            "count {count}, min_count {min_count}"
        );
    }
}

#[compio::test]
async fn refused_read_of_a_small_count_starts_once_its_own_bytes_fit() {
    const MAX_BYTES: u32 = 4 << 20;
    let small = READ_BUDGET_PARTS * READ_PART_MIN_BYTES;
    let owner = owner(&["first"]).await;
    evict_messages_for_disk_dispatch(&owner, namespace());
    let room = owner.deferred_polls.config.borrow().max_inflight_bytes;
    let _held = owner.deferred_polls.reserve_read(room - small).unwrap();
    let last = owner.deferred_polls.reserve_read(small).unwrap();
    let mut request = request(&owner, 1, false, false);
    request.options.max_bytes = MAX_BYTES;
    let refused = submit(&owner, request).await;
    owner.service_deferred_polls().await;
    pending(&refused);
    assert_eq!(owner.deferred_polls.state.borrow().read_queue.len(), 1);
    assert_eq!(owner.deferred_polls.metrics.read_waits.get(), 1);

    drop(last);
    owner.service_deferred_polls().await;
    pending(&refused);
    let state = owner.deferred_polls.state.borrow();
    assert!(state.waiters[&1].running);
    assert!(state.read_queue.is_empty());
    assert_eq!(owner.deferred_polls.metrics.read_waits.get(), 1);
}

#[test]
fn disk_walk_holds_the_reservation_but_one_minimum_part_each_for_index_and_snapshot() {
    // A walk held a third of the reservation, so a 16 MiB reply could never
    // carry more than about 5 MiB from disk.
    let max_read_bytes = DeferredPollConfig::default().max_read_bytes;
    for (reservation, walk) in [
        (max_read_bytes, max_read_bytes - 2 * READ_PART_MIN_BYTES),
        (3 * READ_PART_MIN_BYTES, READ_PART_MIN_BYTES),
        (
            2 * READ_PART_MIN_BYTES,
            2 * READ_PART_MIN_BYTES / READ_BUDGET_PARTS,
        ),
    ] {
        assert_eq!(walk_bytes(reservation), walk, "reservation {reservation}");
    }
}

#[compio::test]
async fn disk_read_reserves_at_most_max_read_bytes() {
    let mut owner = owner(&["first"]).await;
    let max_read_bytes = owner.deferred_polls.config.borrow().max_read_bytes;
    let ceiling = u32::try_from(max_read_bytes.div_ceil(READ_BUDGET_PARTS)).unwrap();
    let cases = [
        (ceiling - 1, READ_BUDGET_PARTS * (ceiling - 1) as usize),
        (ceiling, max_read_bytes),
        (u32::MAX, max_read_bytes),
    ];
    owner.poll_completions = PollCompletionLane::new(cases.len(), &owner.metrics, DiskIo::Buffered);
    evict_messages_for_disk_dispatch(&owner, namespace());
    let mut replies = Vec::with_capacity(cases.len());
    for (max_bytes, reserved) in cases {
        let before = owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed);
        let mut request = request(&owner, 2, false, false);
        request.options.max_bytes = max_bytes;
        replies.push(submit(&owner, request).await);
        assert_eq!(
            owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed) - before,
            reserved,
            "max_bytes {max_bytes}"
        );
    }
    replies.iter().for_each(pending);
    let held = owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed);
    assert_eq!(
        owner.deferred_polls.metrics.inflight_bytes.get(),
        i64::try_from(held).unwrap()
    );

    // Dropping the captured reads releases each reservation by its own size.
    owner.bus.spawned_tasks.borrow_mut().clear();
    assert_eq!(
        owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
        0
    );
    assert_eq!(owner.deferred_polls.metrics.inflight_bytes.get(), 0);
}

#[compio::test]
async fn refused_large_read_keeps_smaller_reads_behind_it_waiting() {
    let mut owner = owner(&["first"]).await;
    owner.poll_completions = PollCompletionLane::new(2, &owner.metrics, DiskIo::Buffered);
    evict_messages_for_disk_dispatch(&owner, namespace());
    let config = *owner.deferred_polls.config.borrow();
    // Room for a fixture read, but not for one at `max_read_bytes`.
    let held = owner
        .deferred_polls
        .reserve_read(config.max_inflight_bytes - read_bytes(&owner))
        .unwrap();
    let mut large = request(&owner, 2, false, false);
    large.options.max_bytes = u32::try_from(config.max_read_bytes).unwrap();
    let large = submit(&owner, large).await;
    let small = submit(&owner, request(&owner, 2, false, false)).await;
    {
        let state = owner.deferred_polls.state.borrow();
        assert_eq!(state.read_queue, BTreeSet::from([(0, 1), (0, 2)]));
        assert!(
            !state.waiters[&2].running,
            "a smaller read that fits does not overtake the refused one"
        );
    }
    let context = Context::from_waker(Waker::noop());
    assert!(
        owner.deferred_polls.poll_ready(&context).is_pending(),
        "room for a smaller read wakes nobody"
    );

    drop(held);
    assert!(
        owner.deferred_polls.poll_ready(&context).is_ready(),
        "room for the head read wakes the pump"
    );
    owner.service_deferred_polls().await;
    pending(&large);
    pending(&small);
    let state = owner.deferred_polls.state.borrow();
    assert!(state.waiters[&1].running);
    assert!(state.waiters[&2].running);
    assert!(state.read_queue.is_empty());
}

/// A batch from the store and its copy are in memory at once.
#[compio::test]
async fn given_less_than_the_whole_reservation_when_limiting_a_read_should_leave_room_for_both_copies()
 {
    const MAX_BYTES: u32 = 4 << 20;
    let owner = owner(&["first"]).await;
    let mut request = request(&owner, 2, false, false);
    request.options.max_bytes = MAX_BYTES;
    pending(&submit(&owner, request).await);
    let state = owner.deferred_polls.state.borrow();
    let limits = |reserved| {
        owner
            .deferred_polls
            .batch_limits(&state.waiters[&1], reserved)
    };

    for reserved in [3 << 20, 6 << 20, 11 << 20] {
        let (held, first_batch) = limits(reserved);
        assert_eq!(first_batch, Some(held), "{reserved}");
        assert!(2 * held <= reserved, "{reserved}");
        assert!(
            held >= reserved / READ_BUDGET_PARTS,
            "{reserved} covers what the count selects"
        );
    }
    let whole = READ_BUDGET_PARTS * MAX_BYTES as usize;
    assert_eq!(limits(whole), (walk_bytes(whole), None));
}
