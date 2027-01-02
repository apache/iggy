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
use crate::poll_plan::{REPLY_COPY_STRIDE, REPLY_TARGET};
use crate::{PartitionReadSettings, ReadCache, ReadCacheSettings};
use iggy_binary_protocol::batch::BATCH_MESSAGE_HEADER_SIZE;
use server_common::disk_io::{BLOCK_SIZE, direct_test_supported};

const CACHE: ReadCacheSettings = ReadCacheSettings {
    cache_bytes: 16 * BLOCK_SIZE,
    block_bytes: BLOCK_SIZE as u64,
    read_ahead: 0,
    read_ahead_fetches: 1,
    read_ahead_fetch_bytes: BLOCK_SIZE as u64,
};

#[compio::test]
async fn recovered_active_poll_seeks_then_resumes_inside_a_sparse_index_span() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let first = disk_batch(4096, 0);
    let second = disk_batch_of(2, 4096, 1);
    let third = disk_batch(4096, 3);
    let records = [first.as_slice(), &second, &third].concat();
    std::fs::write(path.join("00000000000000000000.log"), &records).unwrap();
    std::fs::write(
        path.join("00000000000000000000.index"),
        IggyIndexCache::serialize(&IggyIndex::new(1, 0, first.len() as u64)),
    )
    .unwrap();
    let state = SealedSegmentHandle::default();
    let plan = || {
        let PollTier::Disk { mut disk, .. } = deferred_disk_poll(path, records.len(), 1).tier
        else {
            unreachable!()
        };
        disk.segments[0].read_state = Rc::clone(&state);
        disk
    };
    let disk = plan();
    let dir = path.to_str().unwrap();
    let start = disk
        .start_walk(&disk.segments[0], offset_query(1), dir, usize::MAX)
        .await
        .unwrap();
    assert_eq!(start.position, first.len() as u64);
    assert!(matches!(
        disk.read_disk(offset_query(1)).await,
        DiskReadOutcome::Matched {
            last_matching_offset: Some(1),
            ..
        }
    ));
    assert!(
        state.index.borrow().is_none(),
        "a growing index must stay file-backed"
    );
    let disk = plan();
    let suffix = disk
        .start_walk(&disk.segments[0], offset_query(2), dir, usize::MAX)
        .await
        .unwrap();
    assert_eq!(suffix.position, first.len() as u64);
    let earlier = disk
        .start_walk(&disk.segments[0], offset_query(0), dir, usize::MAX)
        .await
        .unwrap();
    assert_eq!(earlier.position, 0);
    assert!(matches!(
        disk.read_disk(offset_query(2)).await,
        DiskReadOutcome::Matched {
            last_matching_offset: Some(2),
            ..
        }
    ));
    let disk = plan();
    let next = disk
        .start_walk(&disk.segments[0], offset_query(3), dir, usize::MAX)
        .await
        .unwrap();
    assert_eq!(next.position, (first.len() + second.len()) as u64);
    assert!(matches!(
        disk.read_disk(offset_query(3)).await,
        DiskReadOutcome::Matched {
            last_matching_offset: Some(3),
            ..
        }
    ));
}

#[cfg(feature = "poll-diagnostics")]
#[compio::test]
async fn given_a_chunk_past_the_committed_end_when_polling_should_fail_without_retrying() {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let path = directory.path().join("segment.log");
    std::fs::write(&path, [0; BLOCK_SIZE]).unwrap();
    let file = LocalFile::new(
        DataFile::open(path, DiskIo::Direct).await.unwrap(),
        Some(ReadCache::new(CACHE)),
        crate::object_prefix(IggyNamespace::new(1, 1, 0), 0),
        LocalSegment::new(LocalSegmentId::next(), BLOCK_SIZE as u64, true),
        ReadPolicy::default(),
        &LocalReads::direct(),
    );
    let mut walk = DiskWalk::starting_at(0, 0);
    assert!(matches!(
        sizing_plan(None, 0)
            .read_chunk_with_retry(&file, BLOCK_SIZE + 1, &mut walk, None, None)
            .await,
        Err(DiskFault::Unreadable)
    ));
    assert_eq!(walk.chunk_reads, 1);
}

#[compio::test]
async fn direct_poll_forgets_bad_blocks_and_applies_a_changed_topic_limit() {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let cache = ReadCache::new(CACHE);
    let state = SealedSegmentHandle::default();
    let path = directory.path().join(format!("{:0>20}.log", 0));
    let record = disk_batch(u32::try_from(BLOCK_SIZE).unwrap(), 0);
    let policy = ReadPolicy::default();
    let poll = |limit| {
        let mut plan = deferred_disk_poll(directory.path(), record.len(), 1);
        let PollTier::Disk { disk, .. } = &mut plan.tier else {
            unreachable!()
        };
        disk.local = LocalReads::direct();
        disk.cache = Some(Rc::clone(&cache));
        disk.object_prefix = Some(crate::object_prefix(IggyNamespace::new(1, 1, 0), 0));
        disk.read_settings = policy.clone();
        disk.segments[0].read_state = Rc::clone(&state);
        plan.read_store_with(|| PartitionReadSettings::new(limit, None));
        plan
    };
    let mut damaged = record.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, damaged).unwrap();
    assert!(poll(None).execute().await.checked().is_err());
    assert_eq!(cache.take_metrics().cached_bytes, 0);
    std::fs::write(&path, &record).unwrap();
    assert_eq!(poll(None).execute().await.message_count(), 1);
    assert_eq!(cache.take_metrics().cached_bytes, BLOCK_SIZE as u64);
    assert_eq!(poll(None).execute().await.message_count(), 1);
    assert_eq!(cache.take_metrics().local_block_hits, 1);
    assert_eq!(poll(Some(0)).execute().await.message_count(), 1);
    let bypass = cache.take_metrics();
    assert_eq!(bypass.local_bypass_bytes, record.len() as u64);
    assert_eq!(bypass.cached_bytes, 0);
}

fn sealed_polls<'a>(
    directory: &'a std::path::Path,
    records: &[u8],
    cache: &'a Rc<ReadCache>,
    state: &'a SealedSegmentHandle,
) -> impl Fn(u32) -> PollPlan + 'a {
    let persisted = records.len();
    std::fs::write(directory.join("00000000000000000000.log"), records).unwrap();
    std::fs::write(
        directory.join("00000000000000000000.index"),
        IggyIndexCache::serialize(&IggyIndex::new(0, 0, 0)),
    )
    .unwrap();
    state.tracked.set(true);
    move |count| {
        let mut plan = deferred_disk_poll(directory, persisted, count);
        let PollTier::Disk { disk, .. } = &mut plan.tier else {
            unreachable!();
        };
        disk.local = LocalReads::direct();
        disk.cache = Some(Rc::clone(cache));
        disk.object_prefix = Some(crate::object_prefix(IggyNamespace::new(1, 1, 0), 0));
        disk.segments[0].sealed = true;
        disk.segments[0].read_state = Rc::clone(state);
        plan
    }
}

const CACHE_BLOCK: usize = 256 * 1024;
const QUARTER: usize = CACHE_BLOCK / SPARSE_CHUNK_PIN_DIVISOR;

fn block_cache() -> Rc<ReadCache> {
    ReadCache::new(ReadCacheSettings {
        cache_bytes: CACHE_BLOCK,
        block_bytes: CACHE_BLOCK as u64,
        ..CACHE
    })
}

fn sized_batch(bytes: usize, offset: u64) -> Vec<u8> {
    disk_batch(
        u32::try_from(bytes - COMMAND_HEADER_SIZE - BATCH_MESSAGE_HEADER_SIZE).unwrap(),
        offset,
    )
}

async fn admitted(plan: PollPlan, budget: &ByteBudget) -> PollReadResult {
    let mut permit = plan.reserve_snapshot(budget).unwrap();
    let result = Box::pin(plan.execute_immediate(&mut permit))
        .await
        .checked()
        .unwrap();
    result.reserve_reply(permit).unwrap().finish().await
}

#[compio::test]
async fn given_a_corrupt_hit_when_a_valid_prefix_exceeds_credit_should_evict_the_block() {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let mut records: Vec<_> = (0..4)
        .flat_map(|offset| sized_batch(QUARTER, offset))
        .collect();
    records[2 * QUARTER - 1] ^= 1;
    let cache = block_cache();
    let state = SealedSegmentHandle::default();
    let poll = sealed_polls(directory.path(), &records, &cache, &state);
    assert_eq!(poll(1).execute().await.message_count(), 1);
    assert_eq!(cache.take_metrics().cached_bytes, CACHE_BLOCK as u64);

    let mut plan = poll(2);
    let PollTier::Disk { disk, .. } = &mut plan.tier else {
        unreachable!()
    };
    disk.bytes_per_message = Some(u32::try_from(QUARTER).unwrap());
    let budget = ByteBudget::new((3 * QUARTER) as u64);
    let mut permit = plan.reserve_snapshot(&budget).unwrap();
    let result = plan.execute_immediate(&mut permit).await;
    assert_eq!(result.last_matching_offset(), Some(0));
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_block_hits, 1);
    assert_eq!(metrics.cached_bytes, 0);
}

#[compio::test]
async fn given_two_clients_when_a_block_is_evicted_should_keep_independent_reply_charges() {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let records: Vec<_> = (0..4)
        .flat_map(|offset| sized_batch(QUARTER, offset))
        .collect();
    let cache = block_cache();
    let state = SealedSegmentHandle::default();
    let sealed = sealed_polls(directory.path(), &records, &cache, &state);
    let poll = |count| {
        let mut plan = sealed(count);
        let PollTier::Disk { disk, .. } = &mut plan.tier else {
            unreachable!()
        };
        disk.bytes_per_message = Some(1);
        plan
    };
    let budget = ByteBudget::new((2 * CACHE_BLOCK) as u64);
    let miss = admitted(poll(1), &budget).await;
    let first = admitted(poll(1), &budget).await;
    let id = first.fragments[0].allocation_id();
    assert_ne!(miss.fragments[0].allocation_id(), id);
    drop(miss);
    let charge = first.retained_bytes() + reply::header_charge().unwrap();
    assert_eq!(budget.used(), charge as u64);
    assert_eq!(first.fragments[0].as_slice(), &records[..QUARTER]);
    assert_eq!(
        first.fragments[0].clone().into_frozen().backing_capacity(),
        CACHE_BLOCK
    );
    let second_budget = ByteBudget::new((CACHE_BLOCK + QUARTER + 3 * BLOCK_SIZE) as u64);
    let second = admitted(poll(2), &second_budget).await;
    assert_eq!(second.message_count(), 2);
    assert_eq!(second.last_matching_offset(), Some(1));
    assert!(!second.truncated());
    assert_eq!(second.fragments[0].allocation_id(), id);
    assert_ne!(second.fragments[1].allocation_id(), id);
    assert_eq!(
        second.fragments[1].as_slice(),
        &records[QUARTER..2 * QUARTER]
    );
    assert_eq!(
        second_budget.used(),
        (second.retained_bytes() + reply::header_charge().unwrap()) as u64
    );
    assert_eq!(cache.take_metrics().local_block_hits, 3);

    let full_budget = ByteBudget::new((2 * CACHE_BLOCK) as u64);
    let full = admitted(sealed(4), &full_budget).await;
    assert_eq!(full.fragments.len(), 4);
    assert!(
        full.fragments
            .iter()
            .all(|fragment| fragment.allocation_id() == id)
    );
    assert_eq!(
        full_budget.used(),
        (full.retained_bytes() + reply::header_charge().unwrap() + size_of::<Fragment>()) as u64
    );
    drop(full);

    let deferred = poll(1).execute().await;
    assert_ne!(deferred.fragments[0].allocation_id(), id);
    let mut encrypted = poll(1);
    let PollTier::Disk { disk, .. } = &mut encrypted.tier else {
        unreachable!()
    };
    disk.local.encrypted = true;
    assert_ne!(
        admitted(encrypted, &budget).await.fragments[0].allocation_id(),
        id
    );

    poll_metrics::REPLY_TRUNCATIONS.set(0);
    let packed = admitted(poll(1), &ByteBudget::new((2 * QUARTER) as u64)).await;
    assert_eq!(packed.message_count(), 1);
    assert_eq!(poll_metrics::REPLY_TRUNCATIONS.get(), 0);
    assert!(!packed.truncated());
    assert_ne!(packed.fragments[0].allocation_id(), id);
    assert_eq!(
        packed.fragments[0].as_slice(),
        first.fragments[0].as_slice()
    );
    let tight = ByteBudget::new(reply::header_charge().unwrap() as u64);
    let plan = poll(1);
    let mut permit = plan.reserve_snapshot(&tight).unwrap();
    let result = plan.execute_immediate(&mut permit).await;
    assert!(matches!(
        result.reserve_reply(permit),
        Err(IggyError::TransientNotAccepted)
    ));
    assert_eq!(tight.used(), 0);

    cache.forget_local(state.identity.get());
    assert_eq!(cache.take_metrics().cached_bytes, 0);
    let stalled = first.fragments[0].clone().into_frozen().into_slice(..1);
    drop((first, second));
    assert_eq!(second_budget.used(), 0);
    assert_eq!(budget.used(), charge as u64);

    assert_eq!(poll(1).execute().await.message_count(), 1);
    let reloaded = cache.take_metrics();
    assert_eq!(reloaded.cached_bytes, CACHE_BLOCK as u64);
    assert_eq!(reloaded.local_leased_bytes, 2 * CACHE_BLOCK as u64);
    assert_eq!(stalled.as_slice(), &records[..1]);
    drop(stalled);
    assert_eq!(budget.used(), 0);
    assert_eq!(cache.take_metrics().local_leased_bytes, CACHE_BLOCK as u64);
}

#[compio::test]
async fn given_a_rewritten_header_when_selecting_a_quarter_should_count_only_borrowed_bytes() {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    for selected in [QUARTER - 1, QUARTER] {
        let mut records = disk_batch_of(
            2,
            u32::try_from(selected - BATCH_MESSAGE_HEADER_SIZE).unwrap(),
            0,
        );
        records.extend(sized_batch(CACHE_BLOCK - records.len(), 2));
        let cache = block_cache();
        let state = SealedSegmentHandle::default();
        let poll = sealed_polls(directory.path(), &records, &cache, &state);
        let expected = poll(1).execute().await;
        let budget = ByteBudget::new((3 * CACHE_BLOCK) as u64);
        poll_metrics::SPARSE_COPY_BYTES.set(0);
        poll_metrics::HEADER_COPY_BYTES.set(0);
        poll_metrics::REPLY_CHARGED_BYTES.set(0);
        let first = admitted(poll(1), &budget).await;
        let second = admitted(poll(1), &budget).await;
        let copied = if selected < QUARTER { 2 * selected } else { 0 };
        assert_eq!(poll_metrics::SPARSE_COPY_BYTES.get(), copied as u64);
        assert_eq!(
            poll_metrics::HEADER_COPY_BYTES.get(),
            2 * COMMAND_HEADER_SIZE as u64
        );
        assert_eq!(poll_metrics::REPLY_CHARGED_BYTES.get(), budget.used());
        assert_eq!(first.last_matching_offset(), Some(0));
        assert_eq!(first.fragments.len(), 2);
        assert_eq!(first.fragments[1].len(), selected);
        assert_ne!(
            first.fragments[0].allocation_id(),
            second.fragments[0].allocation_id()
        );
        assert_eq!(
            first.fragments[1].allocation_id() == second.fragments[1].allocation_id(),
            selected == QUARTER
        );
        for (actual, expected) in first.fragments.iter().zip(&expected.fragments) {
            assert_eq!(actual.as_slice(), expected.as_slice());
        }
    }
}

#[compio::test]
async fn given_a_large_cache_hit_when_copying_should_charge_the_destination_once() {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let record = disk_batch(u32::try_from(DISK_POLL_CHUNK_MAX).unwrap(), 0);
    let cache = ReadCache::new(ReadCacheSettings {
        cache_bytes: 2 * record.len(),
        ..CACHE
    });
    let state = SealedSegmentHandle::default();
    let sealed = sealed_polls(directory.path(), &record, &cache, &state);
    let poll = || sealed(1);
    assert_eq!(poll().execute().await.message_count(), 1);
    assert!(cache.take_metrics().cached_bytes >= record.len() as u64);

    let head = reply::header_charge().unwrap();
    let allocation = Frozen::<MESSAGE_ALIGN>::allocation_size(record.len()).unwrap();
    let budget = ByteBudget::new((head + allocation + MESSAGE_ALIGN) as u64);
    let busy = budget.try_acquire(allocation).unwrap();
    let plan = poll();
    let mut permit = plan.reserve_snapshot(&budget).unwrap();
    assert!(matches!(
        plan.execute_immediate(&mut permit).await.checked(),
        Err(IggyError::TransientNotAccepted)
    ));
    assert_eq!(cache.take_metrics().local_block_hits, 0);
    drop((busy, permit));

    let plan = poll();
    let mut permit = plan.reserve_snapshot(&budget).unwrap();
    let mut read = Box::pin(plan.execute_immediate(&mut permit));
    assert!(futures::poll!(read.as_mut()).is_pending());
    assert!(cache.take_metrics().local_block_hits > 0);
    let first =
        Frozen::<MESSAGE_ALIGN>::allocation_size(usize::try_from(DISK_POLL_CHUNK_MAX).unwrap())
            .unwrap();
    assert_eq!(budget.used(), (head + first) as u64);
    let result = read.await;
    assert!(budget.used() >= (head + allocation) as u64);
    assert!(!result.truncated());
    assert_eq!(result.message_count(), 1);
    let reply = result.reserve_reply(permit).unwrap().finish().await;
    assert_eq!(reply.fragments[0].as_slice(), record);
    drop(reply);
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn immediate_reply_packs_only_when_borrowing_would_exceed_the_budget() {
    poll_metrics::REPLY_PACK_BYTES.set(0);
    poll_metrics::REPLY_REFUSALS.set(0);
    let source: Frozen<4096> = Owned::copy_from_slice(&vec![7; 1 << 20]).into();
    let budget = ByteBudget::new(3 * MESSAGE_ALIGN as u64);
    let reply = resident(windows(&source, 4))
        .reserve_reply(budget.try_acquire(0).unwrap())
        .unwrap()
        .finish()
        .await;
    assert!(reply.retained_bytes() <= 3 * MESSAGE_ALIGN);
    assert_eq!(reply.encoded_bytes(), 4 * 512);
    assert_eq!(
        poll_metrics::REPLY_PACK_BYTES.get(),
        reply.encoded_bytes() as u64
    );
    assert!(!reply.fragments[0].borrows_from(&source));
    assert!(matches!(
        resident(windows(&source, 1)).reserve_reply(budget.try_acquire(0).unwrap()),
        Err(IggyError::TransientNotAccepted)
    ));
    assert_eq!(poll_metrics::REPLY_REFUSALS.get(), 1);
    drop(reply);
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn direct_reply_keeps_room_for_another_reader_unless_one_message_needs_it() {
    poll_metrics::REPLY_TRUNCATIONS.set(0);
    let budget = ByteBudget::new(IMMEDIATE_REPLY_BYTES as u64);
    let mut source = Owned::<MESSAGE_ALIGN>::with_capacity(REPLY_TARGET + MESSAGE_ALIGN);
    let first = disk_batch(u32::try_from(REPLY_TARGET / 2).unwrap(), 0);
    source.extend_from_slice(&first);
    source.extend_from_slice(&disk_batch(u32::try_from(REPLY_TARGET / 2).unwrap(), 1));
    let source = Frozen::from(source);
    let fragments = PollFragments::from_iter([
        Fragment::slice(source.clone(), 0, first.len()),
        Fragment::slice(source.clone(), first.len(), source.len()),
    ]);
    let reply = resident(fragments)
        .reserve_reply(budget.try_acquire(0).unwrap())
        .unwrap()
        .finish()
        .await;
    assert_eq!(reply.message_count(), 1);
    assert_eq!(reply.last_matching_offset(), Some(0));
    assert!(reply.truncated());
    assert_eq!(poll_metrics::REPLY_TRUNCATIONS.get(), 1);
    assert_eq!(reply.fragments[0].as_slice(), first);
    assert!(budget.try_acquire(REPLY_TARGET).is_some());
    drop((reply, source, first));

    let batch = disk_batch(u32::try_from(REPLY_TARGET).unwrap(), 0);
    let source = Frozen::from(Owned::<MESSAGE_ALIGN>::copy_from_slice(&batch));
    let reply = resident(PollFragments::from_iter([Fragment::whole(source)]))
        .reserve_reply(budget.try_acquire(0).unwrap())
        .unwrap()
        .finish()
        .await;
    assert_eq!(reply.message_count(), 1);
    assert_eq!(reply.fragments[0].as_slice(), batch);
    assert!(budget.used() > REPLY_TARGET as u64);
    assert_eq!(poll_metrics::REPLY_TRUNCATIONS.get(), 1);
    assert!(!reply.truncated());
}

#[cfg(feature = "simulator")]
#[test]
fn given_a_large_reply_when_packing_without_a_reactor_should_yield_and_release_the_charge() {
    futures::executor::block_on(check_large_reply_packing());
}

#[compio::test]
async fn large_reply_packing_charges_both_buffers_and_yields_inside_a_single_record() {
    check_large_reply_packing().await;
}

async fn check_large_reply_packing() {
    let record = disk_batch(u32::try_from(2 * REPLY_COPY_STRIDE).unwrap(), 0);
    let mut buffer = Owned::<MESSAGE_ALIGN>::with_capacity(2 * record.len());
    buffer.extend_from_slice(&record);
    let source = Frozen::from(buffer);
    let limit = record.len() + 3 * MESSAGE_ALIGN;
    let budget = ByteBudget::new(limit as u64);
    let reserve = || {
        let fragments = PollFragments::from_iter([Fragment::whole(source.clone())]);
        resident(fragments).reserve_reply(budget.try_acquire(0).unwrap())
    };
    let busy = budget.try_acquire(1).unwrap();
    assert!(matches!(reserve(), Err(IggyError::TransientNotAccepted)));
    drop(busy);
    {
        let mut pending = std::pin::pin!(reserve().unwrap().finish());
        assert!(futures::poll!(pending.as_mut()).is_pending());
        assert!(budget.used() >= (source.allocation_bytes() + record.len()) as u64);
        assert!(budget.try_acquire(1).is_none());
    }
    assert_eq!(
        budget.used(),
        0,
        "cancellation releases the copy reservation"
    );
    let reply = reserve().unwrap().finish().await;
    assert_eq!(reply.fragments[0].as_slice(), record);
    assert!(!reply.fragments[0].borrows_from(&source));
    assert!(budget.used() <= limit as u64);
    drop(reply);
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn immediate_disk_read_charges_the_snapshot_and_keeps_a_paid_prefix() {
    const PAYLOAD: u32 = 700 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let first = disk_batch(PAYLOAD, 0);
    let records = [first.as_slice(), &disk_batch(PAYLOAD, 1)].concat();
    std::fs::write(directory.path().join("00000000000000000000.log"), &records).unwrap();
    let mut plan = deferred_disk_poll(directory.path(), records.len(), 2);
    let head = reply::header_charge().unwrap();
    let tight = ByteBudget::new(head as u64);
    let permit = plan.reserve_snapshot(&tight).unwrap();
    assert_eq!(tight.used(), head as u64);
    assert!(plan.reserve_snapshot(&tight).is_none());
    drop(permit);
    let PollTier::Disk { resident_tail, .. } = &mut plan.tier else {
        unreachable!();
    };
    let snapshot: Frozen<MESSAGE_ALIGN> = Owned::zeroed(MESSAGE_ALIGN).into();
    resident_tail.entries.push(snapshot.slice(..1));
    let charge = snapshot.allocation_bytes()
        + resident_tail.entries.capacity() * size_of::<Frozen<MESSAGE_ALIGN>>();
    let limit = DISK_POLL_CHUNK_MAX + 3 * MESSAGE_ALIGN as u64;
    let budget = ByteBudget::new(limit);
    let mut permit = plan.reserve_snapshot(&budget).unwrap();
    assert_eq!(budget.used(), charge as u64);
    let occupied = budget
        .try_acquire(usize::try_from(limit - budget.used()).unwrap())
        .unwrap();
    assert!(plan.reserve_snapshot(&budget).is_none());
    drop(occupied);
    let result = plan.execute_immediate(&mut permit).await;
    assert!(budget.used() > DISK_POLL_CHUNK_MAX);
    assert!(result.truncated());
    assert_eq!(result.message_count(), 1);
    assert_eq!(result.last_matching_offset(), Some(0));
    let reply = result.reserve_reply(permit).unwrap().finish().await;
    assert_eq!(reply.fragments[0].as_slice(), first);
    assert!(budget.used() <= limit);
    drop(reply);
    assert_eq!(budget.used(), 0);
}
