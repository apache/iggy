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

use std::fs;
use std::path::Path;

use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
use server_common::SegmentStorage;
use server_common::disk_io::{DataFile, DiskIo, direct_test_supported};
use server_common::iobuf::IOV_MAX;

use crate::journal::{PartitionJournal, PartitionJournalMemStorage};
use crate::log::SegmentedLog;
use crate::poll_plan::DISK_POLL_CHUNK_MAX;
use crate::remote_blocks::local::LocalSource;
use crate::remote_segments::ReadPolicy;
use crate::segment::Segment;

const PAGE: u64 = BLOCK_SIZE as u64;
const BUDGET: usize = 32 * BLOCK_SIZE;
const MIB: u64 = 1024 * 1024;

fn disk_settings(cache_bytes: usize) -> ReadCacheSettings {
    ReadCacheSettings {
        block_bytes: PAGE,
        read_ahead_fetch_bytes: 2 * PAGE,
        ..settings(cache_bytes, 4 * PAGE)
    }
}

async fn open_file(
    path: &Path,
    cache: &Rc<ReadCache>,
    segment: LocalSegment,
    policy: &ReadPolicy,
) -> LocalFile {
    LocalFile::new(
        DataFile::open(path, DiskIo::Direct).await.unwrap(),
        Some(Rc::clone(cache)),
        source().key.prefix,
        segment,
        policy.clone(),
        &LocalReads::direct(),
    )
}

async fn wait_for_ahead(cache: &ReadCache) {
    compio::time::timeout(Duration::from_secs(5), async {
        while cache.ahead_fetches(OWN_STORE) != 0 {
            settle().await;
        }
    })
    .await
    .unwrap();
}

#[test]
fn given_a_read_cache_when_sizing_idle_storage_should_fit_whole_blocks_in_128_mib() {
    const CACHE: u64 = 64 * MIB;
    const BLOCK: u64 = 256 * 1024;
    assert_eq!(ReadCache::idle_blocks(0, CACHE), 0);
    assert_eq!(ReadCache::idle_blocks(BLOCK, 0), 0);
    assert_eq!(ReadCache::idle_blocks(BLOCK, BLOCK - 1), 0);
    assert_eq!(ReadCache::idle_blocks(BLOCK + 1, CACHE), 0);
    assert_eq!(ReadCache::idle_blocks(BLOCK, CACHE), 512);
    assert_eq!(ReadCache::idle_blocks(BLOCK, 4 * CACHE), 512);
    assert_eq!(ReadCache::idle_blocks(MIB, CACHE), 128);
    assert_eq!(ReadCache::idle_blocks(3 * BLOCK, CACHE), 170);
}

#[test]
fn given_a_full_idle_queue_when_an_extra_block_returns_should_keep_only_128_mib() {
    const LIMIT: u64 = 128 * MIB;
    let cache = ReadCache::new(ReadCacheSettings {
        block_bytes: MIB,
        ..settings(usize::try_from(64 * MIB).unwrap(), 0)
    });
    let allocator = cache.allocator.as_ref().unwrap();
    let blocks: Vec<_> = (0..=LIMIT / MIB).map(|_| allocator.checkout()).collect();
    drop(blocks);
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_leased_bytes, 0);
    assert_eq!(metrics.local_idle_bytes, LIMIT);
}

#[compio::test]
async fn given_a_vectored_fill_when_evicted_should_reuse_only_the_full_blocks() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let bytes = object(2 * PAGE + 17);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::new(disk_settings(BUDGET));
    let allocator = cache.allocator.as_ref().unwrap();
    let segment = LocalSegment::new(LocalSegmentId::next(), bytes.len() as u64, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    let read = file.read_range(0, bytes.len()).await.unwrap();
    assert_eq!(read.as_slice(), bytes);
    assert_eq!(cache.take_metrics().cached_bytes, 3 * PAGE);
    assert_eq!(allocator.payload_bytes(), (2 * BLOCK_SIZE, 0));
    let mut hit = CacheHit::AllowBorrow;
    let stalled = file
        .read_with_reservation(0, BLOCK_SIZE, None, None, 0, &mut hit)
        .await
        .unwrap();
    let mut tail = CacheHit::AllowBorrow;
    let short = file
        .read_with_reservation(2 * PAGE, 17, None, None, 0, &mut tail)
        .await
        .unwrap();
    assert!(matches!(hit, CacheHit::Borrowed));
    assert!(matches!(tail, CacheHit::AllowBorrow));
    assert_eq!(short.as_slice(), &bytes[2 * BLOCK_SIZE..]);
    file.forget(0, bytes.len());
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_leased_bytes, PAGE);
    assert_eq!(metrics.local_idle_bytes, PAGE);
    let again = file.read_range(PAGE, BLOCK_SIZE).await.unwrap();
    assert_eq!(again.as_slice(), &bytes[BLOCK_SIZE..2 * BLOCK_SIZE]);
    assert_eq!(allocator.payload_bytes(), (2 * BLOCK_SIZE, 0));
    assert_eq!(stalled.as_slice(), &bytes[..BLOCK_SIZE]);
    let id = stalled.allocation_id();
    drop(stalled);
    assert_eq!(
        Frozen::from(allocator.try_checkout().unwrap()).allocation_id(),
        id
    );
}

#[compio::test]
async fn committed_blocks_survive_growth_and_roll_but_a_short_tail_waits_for_the_seal() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let bytes = object(3 * PAGE + 17);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::new(disk_settings(BUDGET));
    let identity = LocalSegmentId::next();
    let policy = ReadPolicy::default();
    let active = LocalSegment::new(identity, PAGE + 17, false);
    let active_file = open_file(&path, &cache, active, &policy).await;
    assert_eq!(active_file.active_tail_start(), Some(PAGE));
    assert_eq!(
        active_file
            .read_range(PAGE - 7, 24)
            .await
            .unwrap()
            .as_slice(),
        &bytes[BLOCK_SIZE - 7..BLOCK_SIZE + 17]
    );
    let first = cache.take_metrics();
    assert_eq!(first.cached_bytes, PAGE);
    assert_eq!(
        (first.local_device_bytes, first.local_bypass_bytes),
        (7, 17)
    );
    assert!(active_file.read_range(PAGE, 18).await.is_err());
    let grown = LocalSegment::new(identity, 2 * PAGE + 17, false);
    let grown_file = open_file(&path, &cache, grown, &policy).await;
    assert_eq!(
        grown_file
            .read_range(0, 2 * BLOCK_SIZE)
            .await
            .unwrap()
            .as_slice(),
        &bytes[..2 * BLOCK_SIZE]
    );
    let second = cache.take_metrics();
    assert_eq!(second.local_block_hits, 1);
    assert_eq!(second.cached_bytes, 2 * PAGE);
    let sealed = LocalSegment::new(identity, 2 * PAGE + 17, true);
    let file = open_file(&path, &cache, sealed, &policy).await;
    assert_eq!(file.active_tail_start(), None);
    assert_eq!(
        file.read_range(0, 2 * BLOCK_SIZE + 17)
            .await
            .unwrap()
            .as_slice(),
        &bytes[..2 * BLOCK_SIZE + 17]
    );
    let third = cache.take_metrics();
    assert_eq!((third.local_block_hits, third.local_block_misses), (2, 1));
    assert_eq!(third.cached_bytes, 3 * PAGE);
    file.read_range(2 * PAGE, 1).await.unwrap();
    assert_eq!(cache.take_metrics().cache_hit_bytes, 1);
    file.forget(2 * PAGE, 1);
    assert_eq!(cache.take_metrics().cached_bytes, 2 * PAGE);

    policy.set(&PartitionReadSettings::new(Some(0), None));
    file.read_range(0, BLOCK_SIZE).await.unwrap();
    let bypass = cache.take_metrics();
    assert_eq!(bypass.cached_bytes, 0);
    assert_eq!(bypass.local_bypass_bytes, PAGE);
}

#[compio::test]
async fn given_a_cached_prefix_when_crossing_the_active_tail_should_read_only_the_overlapping_page()
{
    const OVERLAP: usize = 1024;
    const LENGTH: usize = 64 * 1024;
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let committed = 2 * BLOCK - PAGE;
    let bytes = object(committed);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let segment = LocalSegment::new(LocalSegmentId::next(), committed, false);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    file.read_range(0, 1).await.unwrap();
    let end = BLOCK_LEN + OVERLAP;
    let mut read = Box::pin(file.read_range((end - LENGTH) as u64, LENGTH));
    assert!(futures::poll!(read.as_mut()).is_pending());
    assert_eq!(cache.take_metrics().local_demand_bytes_in_flight, PAGE);
    assert_eq!(read.await.unwrap().as_slice(), &bytes[end - LENGTH..end]);
    assert_eq!(cache.take_metrics().cached_bytes, BLOCK);
}

#[compio::test]
async fn given_a_cached_prefix_when_copying_the_tail_should_keep_its_charge_until_assembled() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let tail = 3 * BLOCK / 4;
    let committed = BLOCK + tail;
    let bytes = object(committed);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let segment = LocalSegment::new(LocalSegmentId::next(), committed, false);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    file.read_range(0, 1).await.unwrap();
    let mut read = Box::pin(file.read_range(0, bytes.len()));
    loop {
        assert!(futures::poll!(read.as_mut()).is_pending());
        let metrics = cache.take_metrics();
        if metrics.local_bypass_bytes != 0 {
            assert_eq!(metrics.local_demand_bytes_in_flight, tail);
            break;
        }
        settle().await;
    }
    assert_eq!(read.await.unwrap().as_slice(), &bytes[..]);
    assert_eq!(cache.take_metrics().local_demand_bytes_in_flight, 0);
}

#[compio::test]
async fn given_a_short_final_read_when_joining_the_first_block_should_return_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let bytes = object(DISK_POLL_CHUNK_MAX);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let committed = DISK_POLL_CHUNK_MAX + BLOCK;
    let segment = LocalSegment::new(LocalSegmentId::next(), committed, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    let mut wide = Box::pin(file.read_range(0, bytes.len() + BLOCK_LEN));
    assert!(futures::poll!(wide.as_mut()).is_pending());
    assert_eq!(file.read_range(0, 1).await.unwrap().as_slice(), &bytes[..1]);
    assert!(matches!(wide.await, Err(DiskFault::Retryable)));
    assert!(cache.fetching.borrow().is_empty());
}

#[compio::test]
async fn given_a_forgotten_block_when_retried_should_retire_only_the_original_flight() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let length = DISK_POLL_CHUNK_MAX + BLOCK;
    fs::write(&path, object(length)).unwrap();
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let segment = LocalSegment::new(LocalSegmentId::next(), length, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    let owner = ReadOwner {
        store: OWN_STORE,
        prefix: source().key.prefix,
    };
    let object = segment.object();
    let fetched = Fetched::Blocks(0..length / BLOCK);
    let mut senders = Vec::new();
    for key in fetched.keys(object, BLOCK) {
        let (done, awaited) = oneshot::channel();
        let _: Option<BlockFetch> = cache.fetching.borrow_mut().insert(key, awaited.shared());
        senders.push(done);
    }
    let flight = Flight {
        cache: Rc::clone(&cache),
        kind: FetchKind::Demand,
        reading: cache.reading(owner, &PartitionReadSettings::SHARD).unwrap(),
        object,
        fetched,
        ahead_service: OWN_STORE,
    };
    let disk = DataFile::open(&path, DiskIo::Direct).await.unwrap();
    let mut senders = senders.into_iter();
    let mut pending = Box::pin(flight.fetch_local(LocalSource::Open(disk.into()), &mut senders));
    let key = object.block(0, BLOCK);
    loop {
        assert!(futures::poll!(pending.as_mut()).is_pending());
        if cache.cache.borrow().holds(&key) {
            break;
        }
        settle().await;
    }
    file.forget(0, 1);
    assert!(!cache.fetching.borrow().contains_key(&key));
    let mut retry = Box::pin(file.read_range(0, 1));
    assert!(futures::poll!(retry.as_mut()).is_pending());
    drop(pending);
    assert_eq!(cache.fetching.borrow().len(), 1);
    assert!(cache.fetching.borrow().contains_key(&key));
    assert_eq!(retry.await.unwrap().as_slice(), expected(0..1));
}

#[compio::test]
async fn zero_cache_still_bounds_device_reads_and_keeps_no_blocks() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    fs::write(&path, object(2 * PAGE)).unwrap();
    let cache = ReadCache::with_demand_limit(disk_settings(0), 1);
    let segment = LocalSegment::new(LocalSegmentId::next(), 2 * PAGE, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    let blocked = cache.demand.acquire(1).await;
    let mut read = Box::pin(file.read_range(PAGE - 1, 2));
    assert!(futures::poll!(read.as_mut()).is_pending());
    assert_eq!(cache.take_metrics().local_demand_bytes_in_flight, 1);
    drop(blocked);
    assert_eq!(read.await.unwrap().as_slice(), expected(PAGE - 1..PAGE + 1));
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_bypass_bytes, 2);
    assert_eq!(metrics.local_demand_bytes_in_flight, 0);
    assert_eq!(metrics.cached_bytes, 0);
    assert!(cache.readers.borrow().expected.is_empty());
}

#[compio::test]
async fn direct_read_joins_overlapping_misses_and_reserves_hits_until_the_read_ends() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    fs::write(&path, object(4 * PAGE)).unwrap();
    let cache = ReadCache::with_demand_limit(disk_settings(BUDGET), 4 * PAGE);
    let segment = LocalSegment::new(LocalSegmentId::next(), 4 * PAGE, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    file.read_range(0, 1).await.unwrap();
    let blocked = cache.demand.acquire(4 * BLOCK_SIZE).await;
    let mut mixed = Box::pin(file.read_range(PAGE - 1, BLOCK_SIZE + 2));
    assert!(futures::poll!(mixed.as_mut()).is_pending());
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 3 * PAGE);
    assert_eq!(cache.fetching.borrow().len(), 2);
    let mut joined = Box::pin(file.read_range(PAGE, 1));
    assert!(futures::poll!(joined.as_mut()).is_pending());
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 4 * PAGE);
    assert_eq!(cache.fetching.borrow().len(), 2);
    let hit = file
        .read_range(0, 1)
        .now_or_never()
        .expect("a local hit waited for an outstanding read")
        .unwrap();
    assert_eq!(hit.as_slice(), expected(0..1));
    drop(blocked);
    assert_eq!(joined.await.unwrap().as_slice(), expected(PAGE..PAGE + 1));
    assert_eq!(
        mixed.await.unwrap().as_slice(),
        expected(PAGE - 1..2 * PAGE + 1)
    );
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
}

#[compio::test]
async fn overlapping_chunks_of_one_seek_start_readahead_only_after_the_next_poll() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    fs::write(&path, object(8 * PAGE)).unwrap();
    let cache = ReadCache::new(disk_settings(BUDGET));
    let segment = LocalSegment::new(LocalSegmentId::next(), 8 * PAGE, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;

    // The first chunk ended inside a batch, so the walk reads that batch again.
    file.read(0, 2 * BLOCK_SIZE, None, Some(15)).await.unwrap();
    file.read(PAGE, 2 * BLOCK_SIZE, None, Some(15))
        .await
        .unwrap();
    wait_for_ahead(&cache).await;
    assert_eq!(cache.take_metrics().cached_bytes, 3 * PAGE);

    file.read(2 * PAGE, BLOCK_SIZE, None, Some(16))
        .await
        .unwrap();
    wait_for_ahead(&cache).await;
    assert_eq!(cache.take_metrics().cached_bytes, 5 * PAGE);
    file.read(3 * PAGE, BLOCK_SIZE, None, Some(17))
        .await
        .unwrap();
    assert_eq!(cache.take_metrics().local_read_ahead_hits, 1);
}

#[compio::test]
async fn five_local_readers_share_the_ahead_queue_and_release_it_when_they_stop() {
    const READERS: u64 = 5;
    const ROUNDS: u64 = 12;
    const WINDOW: u64 = 8;
    const AHEAD_BLOCKS: usize = 32;
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let cache = ReadCache::new(ReadCacheSettings {
        block_bytes: PAGE,
        ..settings(AHEAD_BLOCKS * AHEAD_SHARE * BLOCK_SIZE, WINDOW * PAGE)
    });
    let solo_end = ROUNDS + READERS + 1;
    let length = (solo_end + WINDOW) * PAGE;
    let bytes = object(length);
    let mut files = Vec::new();
    for index in 0..READERS {
        let path = dir.path().join(format!("{index}.log"));
        fs::write(&path, &bytes).unwrap();
        let segment = LocalSegment::new(LocalSegmentId::next(), length, true);
        files.push(open_file(&path, &cache, segment, &ReadPolicy::default()).await);
    }

    // Let each fetch finish so any wasted read came from eviction, not overlap.
    for block in 0..ROUNDS {
        for file in &files {
            file.read_range(block * PAGE, BLOCK_SIZE).await.unwrap();
            wait_for_ahead(&cache).await;
        }
        files.reverse();
    }
    let metrics = cache.take_metrics();
    assert_eq!(metrics.unread_ahead_evictions, 0);
    assert_eq!(metrics.local_block_misses, 2 * READERS);
    assert_eq!(metrics.local_read_ahead_hits, (ROUNDS - 2) * READERS);

    let file = &files[0];
    for block in ROUNDS..solo_end {
        file.read_range(block * PAGE, BLOCK_SIZE).await.unwrap();
        wait_for_ahead(&cache).await;
    }
    let last = file
        .read_range(length - PAGE, BLOCK_SIZE)
        .now_or_never()
        .expect("idle readers still constrained the remaining reader")
        .unwrap();
    assert_eq!(last.as_slice(), &bytes[bytes.len() - BLOCK_SIZE..]);
}

#[compio::test]
async fn one_local_reader_keeps_its_full_window_across_the_next_segment() {
    const WINDOW: usize = 8;
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let cache = ReadCache::new(ReadCacheSettings {
        block_bytes: PAGE,
        ..settings(WINDOW * AHEAD_SHARE * BLOCK_SIZE, WINDOW as u64 * PAGE)
    });
    let first = LocalSegment::new(LocalSegmentId::next(), 5 * PAGE, true);
    let next = LocalSegment::new(LocalSegmentId::next(), 10 * PAGE, true);
    let path = dir.path().join("first.log");
    let following = dir.path().join(format!("{:0>20}.log", 5));
    fs::write(&path, object(5 * PAGE)).unwrap();
    fs::write(&following, object(10 * PAGE)).unwrap();
    let policy = ReadPolicy::default();
    let file = open_file(&path, &cache, first, &policy).await;
    for (block, window) in (0..).zip([0, 2, 4, 8, 8]) {
        let target = NextSegment::Local {
            reads: &LocalReads::direct(),
            directory: dir.path().to_str().unwrap(),
            start_offset: 5,
            segment: next,
        };
        file.read(block * PAGE, BLOCK_SIZE, Some(target), Some(block))
            .await
            .unwrap();
        wait_for_ahead(&cache).await;
        assert_eq!(
            cache.take_metrics().cached_bytes,
            (block + 1 + window) * PAGE
        );
    }
    let next_file = open_file(&following, &cache, next, &policy).await;
    next_file.read_range(0, BLOCK_SIZE).await.unwrap();
    wait_for_ahead(&cache).await;
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_read_ahead_hits, 1);
    assert_eq!(metrics.cached_bytes, (5 + 1 + WINDOW as u64) * PAGE);
}

#[compio::test]
async fn stalled_remote_fetch_does_not_block_local_reads_or_their_readahead() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    fs::write(&path, object(4 * PAGE)).unwrap();
    let cache = ReadCache::with_demand_limit(disk_settings(BUDGET), PAGE);
    let segment = LocalSegment::new(LocalSegmentId::next(), 4 * PAGE, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    file.read_range(0, 2 * BLOCK_SIZE).await.unwrap();

    let store = Store::holding(PAGE);
    let remote = RemoteSegments::new(store.clone(), layout()).with_cache(Rc::new(Silent), &cache);
    let open = store.close();
    let mut stalled = Box::pin(read(&remote, 0..1));
    assert!(futures::poll!(stalled.as_mut()).is_pending());
    assert_eq!(cache.take_metrics().block_bytes_in_flight, PAGE);

    let hit = file
        .read_range(PAGE - 1, 2)
        .now_or_never()
        .expect("a local hit waited for the remote fetch")
        .unwrap();
    assert_eq!(hit.as_slice(), expected(PAGE - 1..PAGE + 1));
    wait_for_ahead(&cache).await;
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_block_hits, 2);
    assert_eq!(metrics.cache_hit_bytes, 2);
    assert_eq!(metrics.cached_bytes, 4 * PAGE);
    assert_eq!(metrics.block_bytes_in_flight, PAGE);
    file.forget(0, 1);
    let miss = compio::time::timeout(Duration::from_secs(2), file.read_range(0, 1))
        .await
        .expect("local miss waited behind the object store")
        .unwrap();
    assert_eq!(miss.as_slice(), expected(0..1));
    let miss_metrics = cache.take_metrics();
    assert_eq!(miss_metrics.block_bytes_in_flight, PAGE);
    assert_eq!(miss_metrics.local_bypass_bytes, 1);
    assert_eq!(miss_metrics.local_demand_bytes_in_flight, 0);
    open.send(()).unwrap();
    assert_eq!(stalled.await, Ok(expected(0..1)));
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
}

#[compio::test]
async fn local_readahead_includes_the_sealed_partial_block() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let bytes = object(2 * PAGE + 17);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::new(disk_settings(BUDGET));
    let segment = LocalSegment::new(LocalSegmentId::next(), bytes.len() as u64, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    file.read_range(0, BLOCK_SIZE).await.unwrap();
    file.read_range(PAGE, BLOCK_SIZE).await.unwrap();
    wait_for_ahead(&cache).await;
    let tail = file
        .read_range(2 * PAGE, 17)
        .now_or_never()
        .unwrap()
        .unwrap();
    assert_eq!(tail.as_slice(), &bytes[2 * BLOCK_SIZE..]);
    let metrics = cache.take_metrics();
    assert_eq!(metrics.cached_bytes, 3 * PAGE);
    assert_eq!(metrics.ahead_hit_bytes, 17);
}

#[compio::test]
async fn a_wide_local_hit_yields_and_reserves_blocks_until_the_last_copy() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let bytes = object(2 * BLOCK);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let segment = LocalSegment::new(LocalSegmentId::next(), 2 * BLOCK, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    file.read_range(0, 2 * BLOCK_LEN).await.unwrap();
    assert_eq!(cache.take_metrics().cached_bytes, 2 * BLOCK);
    let batch = BLOCK_LEN + BATCH_HEADER_SIZE;
    let reply = file.read_range(0, batch).now_or_never().unwrap().unwrap();
    assert_eq!(reply.as_slice(), &bytes[..batch]);
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
    let mut hit = Box::pin(file.read_range(0, 2 * BLOCK_LEN));
    assert!(futures::poll!(hit.as_mut()).is_pending());
    let metrics = cache.take_metrics();
    let destination = Frozen::<BLOCK_SIZE>::allocation_size(2 * BLOCK_LEN).unwrap();
    assert_eq!(
        metrics.block_bytes_in_flight,
        2 * BLOCK + destination as u64
    );
    assert_eq!(metrics.cache_hit_bytes, 2 * BLOCK);
    file.forget(0, 2 * BLOCK_LEN);
    assert_eq!(hit.await.unwrap().as_slice(), &bytes[..]);
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
}

#[test]
fn oversubscribed_readers_stop_speculation_until_their_share_fits_a_block() {
    let cache = ReadCache::new(disk_settings(BUDGET));
    let reader_count = BUDGET / AHEAD_SHARE / BLOCK_SIZE + 1;
    let streams: Vec<_> = (0..reader_count)
        .map(|_| LocalSegment::new(LocalSegmentId::next(), 64 * PAGE, true).object())
        .collect();
    let owner = ReadOwner {
        store: OWN_STORE,
        prefix: source().key.prefix,
    };
    let reading = cache.reading(owner, &PartitionReadSettings::SHARD).unwrap();
    let read = |object, block| {
        let range = block * PAGE..(block + 1) * PAGE;
        cache.look_up(
            object,
            block..=block,
            &range,
            Some(block),
            &reading,
            |_, _| {},
        )
    };
    for block in 0..10 {
        for &stream in &streams {
            let window = read(stream, block);
            if block >= 2 {
                assert_eq!(window, 0, "oversubscribed read-ahead at block {block}");
            }
        }
    }
    for block in 10..20 {
        read(streams[0], block);
    }
    assert_eq!(read(streams[0], 20), 4);
}

#[test]
fn given_two_local_readers_when_the_partition_has_two_ahead_slots_should_share_them() {
    const PARTITION_BYTES: usize = 2 * AHEAD_SHARE * BLOCK_SIZE;
    let cache = ReadCache::new(disk_settings(3 * PARTITION_BYTES));
    let owner = ReadOwner {
        store: OWN_STORE,
        prefix: source().key.prefix,
    };
    let policy = PartitionReadSettings::new(Some(PARTITION_BYTES), None);
    let reading = cache.reading(owner, &policy).unwrap();
    let other = cache
        .reading(
            ReadOwner {
                prefix: ObjectPrefix {
                    partition_id: owner.prefix.partition_id + 1,
                    ..owner.prefix
                },
                ..owner
            },
            &policy,
        )
        .unwrap();
    let streams = [&reading, &reading, &other].map(|reader| {
        (
            reader,
            LocalSegment::new(LocalSegmentId::next(), 64 * PAGE, true).object(),
        )
    });
    for (start, repeats) in [(0, 1), (8, 2)] {
        for first in (start..start + 8).step_by(repeats) {
            for (reader, object) in streams {
                for block in first..first + repeats as u64 {
                    let range = block * PAGE..(block + 1) * PAGE;
                    let window = cache.look_up(
                        object,
                        block..=block,
                        &range,
                        Some(block),
                        reader,
                        |_, _| {},
                    );
                    if block >= 2 {
                        assert_eq!(window, if reader.owner == owner { 1 } else { 2 });
                    }
                }
            }
        }
    }
}

#[compio::test]
async fn remote_readahead_continues_on_disk_and_stops_before_the_active_tail() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let cache = ReadCache::new(disk_settings(BUDGET));
    let remote =
        RemoteSegments::new(Store::holding(2 * PAGE), layout()).with_cache(Rc::new(Silent), &cache);
    let first = source_of(0, 2 * PAGE);
    let next = LocalSegment::new(LocalSegmentId::next(), PAGE + 1, false);
    let path = dir.path().join(format!("{:0>20}.log", 2));
    fs::write(&path, object(4 * PAGE)).unwrap();

    for offset in 0..2 {
        let target = NextSegment::Local {
            reads: &LocalReads::direct(),
            directory: dir.path().to_str().unwrap(),
            start_offset: 2,
            segment: next,
        };
        remote
            .read(
                &first,
                offset * PAGE,
                BLOCK_SIZE,
                Some(target),
                Some(offset),
                &PartitionReadSettings::SHARD,
            )
            .await
            .unwrap();
    }
    wait_for_ahead(&cache).await;
    let fetched = cache.take_metrics();
    assert_eq!(fetched.cached_bytes, 3 * PAGE);
    let file = open_file(&path, &cache, next, &ReadPolicy::default()).await;
    assert_eq!(
        file.read_range(0, BLOCK_SIZE).await.unwrap().as_slice(),
        expected(0..PAGE)
    );
    let hit = cache.take_metrics();
    assert_eq!(hit.local_read_ahead_hits, 1);
    assert_eq!(hit.ahead_hit_bytes, PAGE);
    assert_eq!(hit.local_device_bytes, 0);
    cache.forget_partition(first.key.prefix);
    assert_eq!(cache.take_metrics().cached_bytes, 0);
}

#[compio::test]
async fn short_sealed_blocks_pay_for_alignment_and_never_starve_an_oversized_read() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    fs::write(&path, [42]).unwrap();
    let cache = ReadCache::with_demand_limit(disk_settings(BUDGET), 1);
    let policy = ReadPolicy::default();
    for _ in 0..(BUDGET / BLOCK_SIZE + 3) {
        let segment = LocalSegment::new(LocalSegmentId::next(), 1, true);
        let file = open_file(&path, &cache, segment, &policy).await;
        assert_eq!(file.read_range(0, 1).await.unwrap().as_slice(), &[42]);
        assert!(cache.cache.borrow().held() <= BUDGET);
    }
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_block_evictions, 3);
    assert_eq!(metrics.cached_bytes, BUDGET as u64);
    assert_eq!(metrics.local_demand_bytes_in_flight, 0);
    assert_eq!(metrics.block_bytes_in_flight, 0);
}

#[compio::test]
async fn replacing_a_segment_while_a_read_waits_cannot_reuse_the_old_blocks() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    fs::write(&path, [1; BLOCK_SIZE]).unwrap();
    let cache = ReadCache::with_demand_limit(disk_settings(BUDGET), PAGE);
    let mut log = SegmentedLog::<PartitionJournal<PartitionJournalMemStorage>>::default();
    log.set_read_cache(Rc::clone(&cache));
    log.add_persisted_segment(Segment::default(), SegmentStorage::default(), None, None);
    let before = log.sealed_read_state()[0].identity.get();
    let policy = ReadPolicy::default();
    let original = open_file(
        &path,
        &cache,
        LocalSegment::new(before, PAGE, false),
        &policy,
    )
    .await;
    let blocked = cache.demand.acquire(BLOCK_SIZE).await;
    let mut flight = Box::pin(original.read_range(0, 1));
    assert!(futures::poll!(flight.as_mut()).is_pending());
    assert_eq!(cache.fetching.borrow().len(), 1);
    log.segments_mut()[0].sealed = true;
    log.reset_read_state(0);
    assert_eq!(log.sealed_read_state()[0].identity.get(), before);
    log.invalidate_sealed_read_state();
    let after = log.sealed_read_state()[0].identity.get();
    assert_ne!(before, after);
    fs::rename(&path, dir.path().join("retired.log")).unwrap();
    fs::write(&path, [2; BLOCK_SIZE]).unwrap();
    drop(blocked);
    assert_eq!(flight.await.unwrap().as_slice(), &[1]);
    let installed = open_file(&path, &cache, LocalSegment::new(after, PAGE, true), &policy).await;
    assert_eq!(installed.read_range(0, 1).await.unwrap().as_slice(), &[2]);
    assert_eq!(cache.take_metrics().cached_bytes, 2 * PAGE);
    assert!(log.retire_front().is_some());
    assert_eq!(cache.take_metrics().cached_bytes, PAGE);
    cache.forget_partition(source().key.prefix);
    assert_eq!(cache.take_metrics().cached_bytes, 0);
}

#[compio::test]
async fn vectored_ranges_split_at_iov_max_and_reject_a_truncated_last_page() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("wide.log");
    let committed = IOV_MAX as u64 * PAGE + 17;
    let bytes = object(committed);
    fs::write(&path, &bytes).unwrap();
    let cache = ReadCache::with_demand_limit(disk_settings(BUDGET), PAGE);
    let segment = LocalSegment::new(LocalSegmentId::next(), committed, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    assert_eq!(
        file.read_range(0, bytes.len()).await.unwrap().as_slice(),
        bytes.as_ref()
    );
    let longer = LocalSegment::new(LocalSegmentId::next(), committed + 1, true);
    let truncated = open_file(&path, &cache, longer, &ReadPolicy::default()).await;
    assert!(matches!(
        truncated.read_range(committed, 1).await,
        Err(DiskFault::Retryable)
    ));
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
}

#[compio::test]
async fn polls_share_a_submitted_direct_read_but_do_not_queue_behind_speculation() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    let length = DISK_POLL_CHUNK_MAX + 2 * PAGE;
    fs::write(&path, object(length)).unwrap();
    let cache = ReadCache::new(disk_settings(BUDGET));
    let segment = LocalSegment::new(LocalSegmentId::next(), length, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    let owner = ReadOwner {
        store: OWN_STORE,
        prefix: source().key.prefix,
    };
    let reading = cache.reading(owner, &PartitionReadSettings::SHARD).unwrap();
    let object = segment.object();
    let fetched = Fetched::Blocks(0..length / PAGE);
    cache.fetching_ahead.borrow_mut().extend(
        fetched
            .keys(object, PAGE)
            .map(|key| (key, AheadFetch::Queued)),
    );
    cache.ahead_fetches.borrow_mut().insert(OWN_STORE, 1);
    let flight = Flight {
        cache: Rc::clone(&cache),
        kind: FetchKind::Ahead,
        reading,
        object,
        fetched,
        ahead_service: OWN_STORE,
    };
    let disk = DataFile::open(&path, DiskIo::Direct).await.unwrap();
    let mut senders = std::iter::empty();
    let mut ahead = Box::pin(flight.fetch_local(LocalSource::Open(disk.into()), &mut senders));
    let permit = cache.speculative.acquire(2 * BLOCK_SIZE).await;
    assert!(futures::poll!(ahead.as_mut()).is_pending());
    assert_eq!(
        file.read_range(0, 1).await.unwrap().as_slice(),
        expected(0..1)
    );
    drop(permit);

    // Hold the submitted read short of completion while both polls catch up.
    assert!(futures::poll!(ahead.as_mut()).is_pending());
    assert!(
        !matches!(
            cache.fetching_ahead.borrow().get(&object.block(0, PAGE)),
            Some(AheadFetch::Submitted(None))
        ),
        "read-ahead reread the block that demand filled"
    );
    let last = length / PAGE - 1;
    assert!(matches!(
        cache.fetching_ahead.borrow().get(&object.block(last, PAGE)),
        Some(AheadFetch::Queued)
    ));
    assert_eq!(
        file.read_range(length - 1, 1).await.unwrap().as_slice(),
        expected(length - 1..length)
    );
    let mut first = Box::pin(file.read_range(PAGE, 1));
    let mut second = Box::pin(file.read_range(PAGE + 1, 1));
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert!(
        cache.fetching.borrow().is_empty(),
        "a duplicate demand read was issued"
    );
    ahead.await.unwrap();
    assert_eq!(first.await.unwrap().as_slice(), expected(PAGE..PAGE + 1));
    assert_eq!(
        second.await.unwrap().as_slice(),
        expected(PAGE + 1..PAGE + 2)
    );
    wait_for_ahead(&cache).await;
    assert!(cache.fetching_ahead.borrow().is_empty());
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
}

#[compio::test]
async fn joined_polls_share_a_failed_disk_read_and_can_retry_it() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("short.log");
    fs::write(&path, [1]).unwrap();
    let cache = ReadCache::new(disk_settings(BUDGET));
    let segment = LocalSegment::new(LocalSegmentId::next(), PAGE, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    let mut first = Box::pin(file.read_range(0, BLOCK_SIZE));
    let mut second = Box::pin(file.read_range(1, 1));
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(cache.fetching.borrow().len(), 1);
    assert!(matches!(first.await, Err(DiskFault::Retryable)));
    assert!(matches!(second.await, Err(DiskFault::Retryable)));
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_demand_bytes_in_flight, 0);
    assert_eq!(metrics.block_bytes_in_flight, 0);
    assert_eq!(metrics.cached_bytes, 0);
    assert!(cache.fetching.borrow().is_empty());
    fs::write(&path, object(PAGE)).unwrap();
    assert_eq!(
        file.read_range(1, 1).await.unwrap().as_slice(),
        expected(1..2)
    );
}

#[compio::test]
async fn dropping_a_local_poll_releases_its_bytes_and_keeps_the_joined_read_alive() {
    let dir = tempfile::tempdir().unwrap();
    if !direct_test_supported(dir.path()).await {
        return;
    }
    let path = dir.path().join("segment.log");
    fs::write(&path, object(PAGE)).unwrap();
    let cache = ReadCache::new(disk_settings(BUDGET));
    let segment = LocalSegment::new(LocalSegmentId::next(), PAGE, true);
    let file = open_file(&path, &cache, segment, &ReadPolicy::default()).await;
    let mut first = Box::pin(file.read_range(0, BLOCK_SIZE));
    let mut second = Box::pin(file.read_range(1, 1));
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 2 * PAGE);
    drop(first);
    assert_eq!(cache.take_metrics().block_bytes_in_flight, PAGE);
    assert_eq!(second.await.unwrap().as_slice(), expected(1..2));
    let metrics = cache.take_metrics();
    assert_eq!(metrics.local_demand_bytes_in_flight, 0);
    assert_eq!(metrics.block_bytes_in_flight, 0);
    assert!(cache.fetching.borrow().is_empty());
}
