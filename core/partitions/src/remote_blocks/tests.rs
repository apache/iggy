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
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption"
)]

use super::*;

use std::time::Duration;

use futures::future::{self, LocalBoxFuture};
use iggy_object_store::{
    KeyLayout, LongTermKey, MemoryStore, ObjectPrefix, ObjectStore, ObjectStoreError, PutBody,
    PutOptions, TierExecutor, TierJobClass, TierJobHandle, TierJobRequest, UNHELD_SHARE,
};

use crate::placed_read::REWRITE_YIELD_BYTES;
use crate::read_runtime::CompioRuntime;
use crate::{ExecutorObjects, RemoteSegments};

mod local;

#[compio::test]
async fn a_mixed_remote_read_reserves_its_hits_without_blocking_complete_hits() {
    let store = Store::holding(OBJECT_LEN);
    let cache = ReadCache::with_demand_limit(settings(CACHE_BYTES, 0), 2 * BLOCK);
    let remote = RemoteSegments::new(store.clone(), layout()).with_cache(Rc::new(Silent), &cache);
    read(&remote, 0..1).await.unwrap();

    let open = store.close();
    let mut mixed = Box::pin(read(&remote, BLOCK - 1..BLOCK + 1));
    assert!(futures::poll!(mixed.as_mut()).is_pending());
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 2 * BLOCK);
    assert_eq!(read(&remote, 0..1).now_or_never(), Some(Ok(expected(0..1))));
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 2 * BLOCK);
    let mut miss = Box::pin(read(&remote, 2 * BLOCK..2 * BLOCK + 1));
    assert!(futures::poll!(miss.as_mut()).is_pending());
    assert_eq!(cache.fetching.borrow().len(), 1);
    assert_eq!(read(&remote, 0..0).now_or_never(), Some(Ok(Vec::new())));
    drop(miss);
    drop(mixed);
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
    open.send(()).unwrap();
    settle().await;
}

const BLOCK_LEN: usize = 256 * 1024;
const BLOCK: u64 = BLOCK_LEN as u64;
/// Five whole blocks and a short one.
const OBJECT_LEN: u64 = 5 * BLOCK + 1000;
const CACHE_BYTES: usize = 64 * 1024 * 1024;
const READ_AHEAD: u64 = 8 * BLOCK;

fn layout() -> KeyLayout {
    KeyLayout::new("iggy").unwrap()
}

fn source_of(start_offset: u64, len: u64) -> RemoteRange {
    RemoteRange {
        key: SegmentKey {
            prefix: ObjectPrefix {
                stream_id: 1,
                topic_id: 2,
                partition_id: 3,
                created_revision: 4,
            },
            start_offset,
            object: SegmentObject::Log,
        },
        keyed_end_offset: None,
        range: 0..len,
    }
}

/// The partition that the tests read fresh objects as.
fn reader() -> ObjectPrefix {
    source().key.prefix
}

fn source() -> RemoteRange {
    source_of(0, OBJECT_LEN)
}

fn object(len: u64) -> Bytes {
    (0..len)
        .map(|byte| u8::try_from(byte % 251).unwrap())
        .collect::<Vec<u8>>()
        .into()
}

fn expected(range: Range<u64>) -> Vec<u8> {
    object(range.end)
        .slice(usize::try_from(range.start).unwrap()..)
        .to_vec()
}

/// One object, served under every key. It keeps the ranges it was asked
/// for, and while it has a gate, each GET waits for the gate to open.
struct Store {
    object: Bytes,
    asked: RefCell<Vec<Range<u64>>>,
    asked_keys: RefCell<Vec<String>>,
    gate: RefCell<Option<Shared<oneshot::Receiver<()>>>>,
    waiting: Cell<usize>,
    /// GETs that fail before the next one answers.
    failing: Cell<usize>,
}

impl Store {
    fn holding(len: u64) -> Rc<Self> {
        Self::with(object(len))
    }

    fn with(object: Bytes) -> Rc<Self> {
        Rc::new(Self {
            object,
            asked: RefCell::default(),
            asked_keys: RefCell::default(),
            gate: RefCell::default(),
            waiting: Cell::new(0),
            failing: Cell::new(0),
        })
    }

    /// Close the gate. Sending on what this returns opens it.
    fn close(&self) -> oneshot::Sender<()> {
        let (open, gate) = oneshot::channel();
        *self.gate.borrow_mut() = Some(gate.shared());
        open
    }

    /// The ranges asked for, as their bounds.
    fn asked(&self) -> Vec<(u64, u64)> {
        self.asked
            .borrow()
            .iter()
            .map(|range| (range.start, range.end))
            .collect()
    }
}

impl RemoteObjects for Store {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        self.asked.borrow_mut().push(range.clone());
        self.asked_keys.borrow_mut().push(key.to_owned());
        let gate = self.gate.borrow().clone();
        async move {
            if let Some(gate) = gate {
                self.waiting.set(self.waiting.get() + 1);
                let _ = gate.await;
                self.waiting.set(self.waiting.get() - 1);
            }
            if self.failing.get() > 0 {
                self.failing.set(self.failing.get() - 1);
                return Err(ObjectStoreError::Transport("refused".to_owned()));
            }
            if range.start >= self.object.len() as u64 {
                return Err(ObjectStoreError::InvalidRange {
                    key: key.to_owned(),
                    start: range.start,
                    end: range.end,
                });
            }
            let end = usize::try_from(range.end).unwrap().min(self.object.len());
            Ok(ObjectRange {
                bytes: self
                    .object
                    .slice(usize::try_from(range.start).unwrap()..end),
                etag: String::new(),
                size: self.object.len() as u64,
            })
        }
        .boxed_local()
    }
}

/// A store that never answers.
struct Silent;

impl RemoteObjects for Silent {
    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        future::pending().boxed_local()
    }
}

/// A tier executor that keeps the class and the bytes of each job and
/// runs it at once, or never runs speculative jobs, as the tier service
/// does while demand fetches wait.
#[derive(Clone)]
struct Recording {
    store: Rc<MemoryStore>,
    requests: Rc<RefCell<Vec<(TierJobClass, u64)>>>,
    starve_speculative: bool,
}

impl Recording {
    /// An executor over a store that holds the object of [`source`].
    async fn holding(starve_speculative: bool) -> Self {
        let store = MemoryStore::new();
        store
            .put(
                &layout().segment_key(&source().key),
                PutBody::from_bytes(object(OBJECT_LEN)),
                &PutOptions::default(),
            )
            .await
            .unwrap();
        Self {
            store: Rc::new(store),
            requests: Rc::default(),
            starve_speculative,
        }
    }

    fn requests(&self) -> Vec<(TierJobClass, u64)> {
        self.requests.borrow().clone()
    }
}

impl TierExecutor for Recording {
    type Store = MemoryStore;

    fn submit<T, F, Fut>(&self, request: TierJobRequest, job: F) -> TierJobHandle<T>
    where
        T: 'static,
        F: FnOnce(Rc<Self::Store>) -> Fut + 'static,
        Fut: Future<Output = T> + 'static,
    {
        self.requests
            .borrow_mut()
            .push((request.class(), request.bytes()));
        if self.starve_speculative && request.class() == TierJobClass::SpeculativeFetch {
            return TierJobHandle::new(future::pending());
        }
        let job = job(Rc::clone(&self.store));
        TierJobHandle::new(async move { Ok(job.await) })
    }
}

/// A tier executor over a store that holds the object of [`source`],
/// which starts speculative jobs only once its gate opens, as the tier
/// service does once no demand fetch waits.
#[derive(Clone)]
struct Queueing {
    store: Rc<MemoryStore>,
    gate: Shared<oneshot::Receiver<()>>,
}

impl TierExecutor for Queueing {
    type Store = MemoryStore;

    fn submit<T, F, Fut>(&self, request: TierJobRequest, job: F) -> TierJobHandle<T>
    where
        T: 'static,
        F: FnOnce(Rc<Self::Store>) -> Fut + 'static,
        Fut: Future<Output = T> + 'static,
    {
        let store = Rc::clone(&self.store);
        let gate = (request.class() == TierJobClass::SpeculativeFetch).then(|| self.gate.clone());
        TierJobHandle::new(async move {
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            Ok(job(store).await)
        })
    }
}

/// Blocks of [`BLOCK`], and readahead fetches at the caps of the
/// speculative fetches by default.
const fn settings(cache_bytes: usize, read_ahead: u64) -> ReadCacheSettings {
    ReadCacheSettings {
        cache_bytes,
        block_bytes: BLOCK,
        read_ahead,
        read_ahead_fetches: 4,
        read_ahead_fetch_bytes: 32 * 1024 * 1024,
    }
}

fn remote(
    store: &Rc<Store>,
    ahead: Rc<dyn RemoteObjects>,
    cache_bytes: usize,
    read_ahead: u64,
) -> RemoteSegments {
    remote_with(store, ahead, settings(cache_bytes, read_ahead))
}

fn remote_with(
    store: &Rc<Store>,
    ahead: Rc<dyn RemoteObjects>,
    settings: ReadCacheSettings,
) -> RemoteSegments {
    let demand: Rc<dyn RemoteObjects> = Rc::clone(store) as _;
    RemoteSegments::new(demand, layout()).with_cache(ahead, &ReadCache::new(settings))
}

fn read_cache(remote: &RemoteSegments) -> &ReadCache {
    remote.blocks.as_ref().unwrap().cache()
}

async fn read_of(
    remote: &RemoteSegments,
    source: &RemoteRange,
    range: Range<u64>,
) -> Result<Vec<u8>, DiskFault> {
    read_for(remote, source, range, None).await
}

async fn read(remote: &RemoteSegments, range: Range<u64>) -> Result<Vec<u8>, DiskFault> {
    read_of(remote, &source(), range).await
}

/// [`read_of`] by a poll that reads `poll_offset` next.
async fn read_for(
    remote: &RemoteSegments,
    source: &RemoteRange,
    range: Range<u64>,
    poll_offset: Option<u64>,
) -> Result<Vec<u8>, DiskFault> {
    let len = usize::try_from(range.end - range.start).unwrap();
    remote
        .read(
            source,
            range.start,
            len,
            None,
            poll_offset,
            &PartitionReadSettings::SHARD,
        )
        .await
        .map(|read| read.as_slice().to_vec())
}

/// [`read_of`] by a reader that goes on to `next` after `source`.
async fn read_on(
    remote: &RemoteSegments,
    source: &RemoteRange,
    range: Range<u64>,
    next: &RemoteRange,
) -> Result<Vec<u8>, DiskFault> {
    let len = usize::try_from(range.end - range.start).unwrap();
    remote
        .read(
            source,
            range.start,
            len,
            Some(NextSegment::Remote(remote, next)),
            None,
            &PartitionReadSettings::SHARD,
        )
        .await
        .map(|read| read.as_slice().to_vec())
}

/// A gate that a test opens and closes, under an identity it sets.
struct Gate(Cell<Option<u128>>);

impl ReadGate for Gate {
    fn admit(&self) -> Option<u128> {
        self.0.get()
    }
}

/// The reads of a geo peer's store `store` through `cache`, in slot 1.
fn peer(store: &Rc<Store>, cache: &Rc<ReadCache>, gate: &Rc<Gate>) -> RemoteSegments {
    let demand: Rc<dyn RemoteObjects> = Rc::clone(store) as _;
    RemoteSegments::through_cache(
        Rc::clone(&demand),
        demand,
        layout(),
        cache,
        StoreSlot(1),
        Rc::clone(gate) as Rc<dyn ReadGate>,
    )
}

/// The bytes of another object than [`object`], of `len` bytes.
fn other_object(len: u64) -> Bytes {
    (0..len)
        .map(|byte| u8::try_from(250 - byte % 251).unwrap())
        .collect::<Vec<u8>>()
        .into()
}

/// Let the tasks of the GETs run.
async fn settle() {
    for _ in 0..3 {
        compio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[compio::test]
async fn given_a_range_read_once_when_reading_it_or_an_overlapping_one_should_fetch_each_block_once()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);

    assert_eq!(
        read(&remote, 100..300_000).await,
        Ok(expected(100..300_000))
    );
    assert_eq!(
        read(&remote, 100..300_000).await,
        Ok(expected(100..300_000))
    );
    assert_eq!(store.asked(), [(0, 2 * BLOCK)]);

    assert_eq!(
        read(&remote, 200_000..600_000).await,
        Ok(expected(200_000..600_000))
    );
    assert_eq!(store.asked(), [(0, 2 * BLOCK), (2 * BLOCK, 3 * BLOCK)]);
}

#[compio::test]
async fn given_ranges_inside_across_and_at_the_end_of_blocks_when_reading_should_return_the_object_s_bytes()
 {
    let ranges = [
        10..20,
        BLOCK - 5..BLOCK + 5,
        BLOCK..2 * BLOCK,
        1000..4 * BLOCK + 7,
        OBJECT_LEN - 10..OBJECT_LEN,
        3 * BLOCK + 1..OBJECT_LEN,
        0..OBJECT_LEN,
    ];
    for range in ranges {
        let store = Store::holding(OBJECT_LEN);
        let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);

        assert_eq!(
            read(&remote, range.clone()).await,
            Ok(expected(range.clone()))
        );
        assert_eq!(
            read(&remote, range.clone()).await,
            Ok(expected(range.clone()))
        );
        let asked = store.asked();
        assert_eq!(asked.len(), 1, "{range:?}");
        assert_eq!(asked[0].0, range.start / BLOCK * BLOCK, "{range:?}");
        assert_eq!(
            asked[0].1,
            range
                .end
                .div_ceil(BLOCK)
                .saturating_mul(BLOCK)
                .min(OBJECT_LEN),
            "{range:?}"
        );
    }
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    assert_eq!(read(&remote, 7..7).await, Ok(Vec::new()));
    assert_eq!(store.asked(), []);
}

/// Reads at random places, many of them going on from the one before,
/// in a cache that holds three blocks, so blocks are evicted all along.
#[compio::test]
async fn given_random_ranges_and_a_tiny_budget_when_reading_should_always_return_the_object_s_bytes()
 {
    for block_bytes in [1000, BLOCK] {
        Box::pin(read_random_ranges(block_bytes)).await;
    }
}

async fn read_random_ranges(block_bytes: u64) {
    let len = 23 * block_bytes + block_bytes / 3;
    let budget = 3 * usize::try_from(block_bytes).unwrap();
    let store = Store::holding(len);
    let ahead = Store::holding(len);
    let remote = remote_with(
        &store,
        ahead,
        ReadCacheSettings {
            cache_bytes: budget,
            block_bytes,
            read_ahead: 2 * block_bytes,
            read_ahead_fetches: 4,
            read_ahead_fetch_bytes: 2 * block_bytes,
        },
    );
    let source = source_of(0, len);
    let reference = object(len);
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut random = |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    let mut last = 0..1;

    for step in 0..3_000 {
        let start = if random(2) == 0 && last.end < len {
            last.end - random(last.end - last.start).min(block_bytes / 8)
        } else {
            random(len)
        };
        let range = start..start + 1 + random((len - start).min(3 * block_bytes));

        let read = read_of(&remote, &source, range.clone()).await;

        let at = usize::try_from(start).unwrap()..usize::try_from(range.end).unwrap();
        assert_eq!(
            read.as_deref(),
            Ok(&reference[at]),
            "blocks of {block_bytes}, step {step}: {range:?}"
        );
        assert!(read_cache(&remote).cache.borrow().held() <= budget);
        if step % 100 == 0 {
            settle().await;
        }
        last = range;
    }
    settle().await;
    assert!(read_cache(&remote).fetching.borrow().is_empty());
    assert!(read_cache(&remote).fetching_ahead.borrow().is_empty());
    assert_eq!(read_cache(&remote).ahead_fetches(OWN_STORE), 0);
    assert!(remote.take_read_metrics().unwrap().blocks_fetched_ahead > 0);
}

/// A reader that reads less than a block at a time reads each block
/// several times, and that is still one pass: whether each read goes on
/// from the batch the last one cut, or walks again from the start and
/// reads further.
#[compio::test]
async fn given_one_pass_in_reads_smaller_than_a_block_when_much_is_read_once_after_should_not_keep_its_blocks()
 {
    let chunk = BLOCK / 4;
    let onward: Vec<Range<u64>> = (0..3 * BLOCK)
        .step_by(usize::try_from(chunk - 100).unwrap())
        .map(|start| start..start + chunk)
        .take_while(|range| range.end <= 3 * BLOCK)
        .collect();
    let from_the_start: Vec<Range<u64>> = (chunk..=3 * BLOCK)
        .step_by(usize::try_from(chunk).unwrap())
        .map(|end| 0..end)
        .collect();
    for pass in [onward, from_the_start] {
        let store = Store::holding(OBJECT_LEN);
        let remote = remote(&store, Rc::new(Silent), 10 * BLOCK_LEN, 0);
        for range in pass {
            assert_eq!(read(&remote, range.clone()).await, Ok(expected(range)));
        }
        for start_offset in 1..=40 {
            let other = source_of(start_offset * 1000, OBJECT_LEN);
            assert_eq!(read_of(&remote, &other, 0..10).await, Ok(expected(0..10)));
        }
        let asked = store.asked().len();

        assert_eq!(read(&remote, 0..10).await, Ok(expected(0..10)));

        assert_eq!(store.asked().len(), asked + 1);
    }
}

/// Polls of later offsets that walk from the same index entry and fit
/// one read read the same bytes, and are still one pass. Polls of the
/// same offset read them again.
#[compio::test]
async fn given_polls_of_later_offsets_over_the_same_bytes_when_much_is_read_once_after_should_not_keep_their_blocks()
 {
    for (poll_offsets, kept) in [([0, 5, 10], false), ([0, 0, 0], true)] {
        let store = Store::holding(OBJECT_LEN);
        let remote = remote(&store, Rc::new(Silent), 10 * BLOCK_LEN, 0);
        for poll_offset in poll_offsets {
            assert_eq!(
                read_for(&remote, &source(), 0..BLOCK / 2, Some(poll_offset)).await,
                Ok(expected(0..BLOCK / 2))
            );
        }
        for start_offset in 1..=40 {
            let other = source_of(start_offset * 1000, OBJECT_LEN);
            assert_eq!(read_of(&remote, &other, 0..10).await, Ok(expected(0..10)));
        }
        let asked = store.asked().len();

        assert_eq!(read(&remote, 0..10).await, Ok(expected(0..10)));

        assert_eq!(store.asked().len() == asked, kept, "{poll_offsets:?}");
    }
}

/// A poll of each later offset walks again from the index entry at the
/// start of the segment, and reads one batch further than the last.
#[compio::test]
async fn given_reads_from_one_place_that_reach_further_each_time_when_reading_should_fetch_ahead_of_them()
 {
    let store = Store::holding(OBJECT_LEN);
    let ahead = Store::holding(OBJECT_LEN);
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);

    for end in (100_000..=OBJECT_LEN).step_by(100_000) {
        assert_eq!(read(&remote, 0..end).await, Ok(expected(0..end)));
        settle().await;
    }

    assert_eq!(store.asked(), [(0, BLOCK)]);
    assert_eq!(ahead.asked(), [(BLOCK, 3 * BLOCK), (3 * BLOCK, OBJECT_LEN)]);
}

#[compio::test]
async fn given_two_reads_of_a_missing_block_at_once_when_both_wait_should_ask_the_store_once() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let open = store.close();
    let mut first = Box::pin(read(&remote, 100..200));
    let mut second = Box::pin(read(&remote, 150..BLOCK));

    while store.waiting.get() == 0 {
        assert!(futures::poll!(first.as_mut()).is_pending());
        settle().await;
    }
    assert!(futures::poll!(second.as_mut()).is_pending());
    settle().await;
    assert_eq!(store.asked(), [(0, BLOCK)]);

    open.send(()).unwrap();
    assert_eq!(first.await, Ok(expected(100..200)));
    assert_eq!(second.await, Ok(expected(150..BLOCK)));
    assert_eq!(store.asked(), [(0, BLOCK)]);
    let metrics = remote.take_read_metrics().unwrap();
    assert_eq!((metrics.block_hits, metrics.block_misses), (0, 2));
}

#[compio::test]
async fn given_a_fetch_whose_only_reader_was_dropped_when_it_ends_should_still_keep_its_blocks() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let open = store.close();
    let mut abandoned = Box::pin(read(&remote, 100..200));
    while store.waiting.get() == 0 {
        assert!(futures::poll!(abandoned.as_mut()).is_pending());
        settle().await;
    }

    drop(abandoned);
    open.send(()).unwrap();
    settle().await;

    assert!(read_cache(&remote).fetching.borrow().is_empty());
    assert_eq!(read(&remote, 100..200).await, Ok(expected(100..200)));
    assert_eq!(store.asked(), [(0, BLOCK)]);
}

#[compio::test]
async fn given_a_failed_get_when_reading_again_should_ask_the_store_again() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    store.failing.set(1);

    assert_eq!(read(&remote, 100..200).await, Err(DiskFault::Retryable));
    assert!(read_cache(&remote).fetching.borrow().is_empty());
    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);

    assert_eq!(read(&remote, 100..200).await, Ok(expected(100..200)));
    assert_eq!(store.asked(), [(0, BLOCK), (0, BLOCK)]);
}

#[compio::test]
async fn given_an_object_shorter_than_its_segment_when_reading_its_end_should_fail_and_keep_nothing()
 {
    let store = Store::holding(OBJECT_LEN - 100);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);

    assert_eq!(
        read(&remote, 4 * BLOCK..OBJECT_LEN).await,
        Err(DiskFault::Tiered)
    );

    assert!(read_cache(&remote).fetching.borrow().is_empty());
    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);
    assert_eq!(
        read(&remote, 4 * BLOCK..4 * BLOCK + 10).await,
        Ok(expected(4 * BLOCK..4 * BLOCK + 10))
    );
    assert_eq!(
        store.asked(),
        [(4 * BLOCK, OBJECT_LEN), (4 * BLOCK, 5 * BLOCK)]
    );
}

#[compio::test]
async fn given_no_cache_budget_when_reading_should_ask_the_store_for_exactly_each_range() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), 0, READ_AHEAD);

    for _ in 0..2 {
        assert_eq!(
            read(&remote, 100..300_000).await,
            Ok(expected(100..300_000))
        );
    }
    assert_eq!(
        read(&remote, 200_000..600_000).await,
        Ok(expected(200_000..600_000))
    );

    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);
    assert_eq!(
        store.asked(),
        [(100, 300_000), (100, 300_000), (200_000, 600_000)]
    );
}

#[compio::test]
async fn given_a_second_sequential_read_when_reading_should_fetch_the_next_blocks_as_speculative() {
    let executor = Recording::holding(false).await;
    let remote = RemoteSegments::cached(
        executor.clone(),
        layout(),
        &ReadCache::new(settings(CACHE_BYTES, READ_AHEAD)),
    );

    assert_eq!(read(&remote, 0..100_000).await, Ok(expected(0..100_000)));
    settle().await;
    assert_eq!(executor.requests(), [(TierJobClass::DemandFetch, BLOCK)]);
    assert_eq!(
        read(&remote, 90_000..200_000).await,
        Ok(expected(90_000..200_000))
    );
    settle().await;
    assert_eq!(
        executor.requests(),
        [
            (TierJobClass::DemandFetch, BLOCK),
            (TierJobClass::SpeculativeFetch, 2 * BLOCK)
        ]
    );

    // Both blocks come from memory, and the window doubles up to the end
    // of the object.
    assert_eq!(
        read(&remote, 190_000..3 * BLOCK).await,
        Ok(expected(190_000..3 * BLOCK))
    );
    settle().await;
    assert_eq!(
        executor.requests(),
        [
            (TierJobClass::DemandFetch, BLOCK),
            (TierJobClass::SpeculativeFetch, 2 * BLOCK),
            (TierJobClass::SpeculativeFetch, OBJECT_LEN - 3 * BLOCK)
        ]
    );
    let metrics = remote.take_read_metrics().unwrap();
    assert_eq!(metrics.read_ahead_hits, 2);
    assert_eq!(metrics.blocks_fetched_ahead, 5);
    assert_eq!(metrics.ahead_bytes, OBJECT_LEN - BLOCK);
    assert_eq!(metrics.demand_bytes, BLOCK);
}

/// Each read takes one block more, from the last byte of the one before.
#[compio::test]
async fn given_a_sequential_reader_when_it_reads_on_should_double_the_window_up_to_the_setting_and_stop_at_the_end()
 {
    const LONG: u64 = 13 * BLOCK + 1000;
    let store = Store::holding(LONG);
    let ahead = Store::holding(LONG);
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    let source = source_of(0, LONG);

    for block in 0..8 {
        let range = (block * BLOCK).saturating_sub(1)..(block + 1) * BLOCK;
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
        settle().await;
    }

    assert_eq!(store.asked(), [(0, BLOCK), (BLOCK, 2 * BLOCK)]);
    assert_eq!(
        ahead.asked(),
        [
            (2 * BLOCK, 4 * BLOCK),
            (4 * BLOCK, 7 * BLOCK),
            (7 * BLOCK, 12 * BLOCK),
            (12 * BLOCK, 13 * BLOCK),
            (13 * BLOCK, LONG)
        ]
    );
}

#[compio::test]
async fn given_a_byte_cap_on_readahead_fetches_when_reading_in_order_should_fetch_ahead_in_pieces_that_fit_it()
 {
    for (fetch_bytes, fetched) in [
        (
            BLOCK + BLOCK / 2,
            vec![(2 * BLOCK, 3 * BLOCK), (3 * BLOCK, 4 * BLOCK)],
        ),
        (BLOCK - 1, vec![]),
    ] {
        let store = Store::holding(OBJECT_LEN);
        let ahead = Store::holding(OBJECT_LEN);
        let remote = remote_with(
            &store,
            ahead.clone(),
            ReadCacheSettings {
                read_ahead_fetch_bytes: fetch_bytes,
                ..settings(CACHE_BYTES, READ_AHEAD)
            },
        );

        assert_eq!(read(&remote, 0..BLOCK).await, Ok(expected(0..BLOCK)));
        assert_eq!(
            read(&remote, BLOCK - 1..2 * BLOCK).await,
            Ok(expected(BLOCK - 1..2 * BLOCK))
        );
        settle().await;

        assert_eq!(ahead.asked(), fetched, "{fetch_bytes}");
    }
}

/// Each read goes on from the last and doubles the window, while no
/// readahead fetch ends.
#[compio::test]
async fn given_readahead_fetches_that_never_start_when_reading_in_order_should_keep_as_many_in_flight_as_the_setting()
 {
    const LONG: u64 = 16 * BLOCK;
    for fetches in [1, 6] {
        let store = Store::holding(LONG);
        let ahead = Recording::holding(true).await;
        let remote = remote_with(
            &store,
            Rc::new(ExecutorObjects::with_class(
                ahead.clone(),
                TierJobClass::SpeculativeFetch,
            )),
            ReadCacheSettings {
                read_ahead_fetches: fetches,
                read_ahead_fetch_bytes: BLOCK,
                ..settings(CACHE_BYTES, READ_AHEAD)
            },
        );
        let source = source_of(0, LONG);

        for block in 0..4 {
            let range = (block * BLOCK).saturating_sub(1)..(block + 1) * BLOCK;
            assert_eq!(
                read_of(&remote, &source, range.clone()).await,
                Ok(expected(range))
            );
            settle().await;
        }

        assert_eq!(ahead.requests().len(), fetches);
        assert_eq!(read_cache(&remote).ahead_fetches(OWN_STORE), fetches);
    }
}

#[compio::test]
async fn given_readahead_queued_until_reads_fetched_its_blocks_when_it_starts_should_not_ask_the_store()
 {
    let (open, gate) = oneshot::channel();
    let executor = Queueing {
        store: Recording::holding(false).await.store,
        gate: gate.shared(),
    };
    let remote = RemoteSegments::cached(
        executor,
        layout(),
        &ReadCache::new(settings(CACHE_BYTES, READ_AHEAD)),
    );
    assert_eq!(read(&remote, 0..BLOCK).await, Ok(expected(0..BLOCK)));
    assert_eq!(
        read(&remote, BLOCK - 1..2 * BLOCK).await,
        Ok(expected(BLOCK - 1..2 * BLOCK))
    );
    settle().await;
    assert_eq!(read_cache(&remote).ahead_fetches(OWN_STORE), 1);
    // Not where the last read ended, so it fetches the blocks itself.
    let range = 2 * BLOCK + 10..4 * BLOCK - 10;
    assert_eq!(read(&remote, range.clone()).await, Ok(expected(range)));

    open.send(()).unwrap();
    settle().await;

    assert_eq!(read_cache(&remote).ahead_fetches(OWN_STORE), 0);
    let metrics = remote.take_read_metrics().unwrap();
    assert_eq!(metrics.ahead_bytes, 0);
    assert_eq!(metrics.blocks_fetched_ahead, 0);
    assert_eq!(metrics.demand_bytes, 4 * BLOCK);
}

/// A rewrite hands the index of a long-term segment to the share of
/// readahead beside the end of its log, which leaves the index room.
#[compio::test]
async fn given_a_carried_segment_longer_than_the_share_of_readahead_when_reading_its_index_should_take_it_from_memory()
 {
    const LOG_LEN: u64 = 5 * BLOCK;
    let store = Store::holding(LOG_LEN);
    let remote = remote(&store, Rc::new(Silent), 8 * BLOCK_LEN, 0);
    let source = RemoteRange {
        keyed_end_offset: Some(9),
        ..source_of(0, LOG_LEN)
    };
    let index = vec![7_u8; 4096];

    remote
        .carry_long_term(
            &source,
            &object(LOG_LEN),
            &index,
            &PartitionReadSettings::SHARD,
            &mut RewriteShare::unpaced(),
        )
        .await;

    assert_eq!(
        remote
            .read_long_term_index(&source, 4096, &PartitionReadSettings::SHARD)
            .await,
        Ok(Bytes::from(index))
    );
    assert_eq!(store.asked(), []);
}

/// A rewrite hands a long tail over a stride at a time, and the cache is
/// free for the shard's other tasks between two.
#[compio::test]
async fn given_a_tail_of_three_strides_when_carrying_it_should_yield_between_them_with_the_cache_free()
 {
    const STRIDES: usize = 3;
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let log_len = (STRIDES * REWRITE_YIELD_BYTES) as u64;
    let source = RemoteRange {
        keyed_end_offset: Some(9),
        ..source_of(0, log_len)
    };
    let log = object(log_len);
    let mut share = RewriteShare::unpaced();
    let mut carrying = std::pin::pin!(remote.carry_long_term(
        &source,
        &log,
        b"index",
        &PartitionReadSettings::SHARD,
        &mut share,
    ));

    let mut polls = 0;
    loop {
        polls += 1;
        if futures::poll!(carrying.as_mut()).is_ready() {
            break;
        }
        // Another task of the shard reads the cache meanwhile.
        assert_eq!(read_cache(&remote).take_metrics().carried_bytes, 0);
        compio::time::sleep(Duration::from_millis(5)).await;
    }

    assert_eq!(polls, STRIDES);
    assert_eq!(
        read_cache(&remote).take_metrics().carried_bytes,
        log_len + 5
    );
}

/// What a rewrite handed over is no readahead, so its first reads count
/// as plain hits.
#[compio::test]
async fn given_a_carried_segment_when_reading_it_should_count_no_readahead_hits() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let source = RemoteRange {
        keyed_end_offset: Some(9),
        ..source()
    };
    remote
        .carry_long_term(
            &source,
            &object(OBJECT_LEN),
            b"index",
            &PartitionReadSettings::SHARD,
            &mut RewriteShare::unpaced(),
        )
        .await;
    let _ = read_cache(&remote).take_metrics();

    assert_eq!(
        read_of(&remote, &source, 0..OBJECT_LEN).await,
        Ok(expected(0..OBJECT_LEN))
    );
    assert_eq!(
        remote
            .read_long_term_index(&source, 5, &PartitionReadSettings::SHARD)
            .await,
        Ok(Bytes::from_static(b"index"))
    );

    let metrics = read_cache(&remote).take_metrics();
    assert_eq!(metrics.read_ahead_hits, 0);
    assert_eq!(metrics.block_hits, 7);
    assert_eq!(store.asked(), []);
}

/// A reader that takes each object in one read reaches the end of each,
/// and goes on into the next with readahead.
#[compio::test]
async fn given_a_reader_that_reads_each_object_whole_when_it_names_the_next_should_fetch_ahead_into_the_one_after()
 {
    let store = Store::holding(OBJECT_LEN);
    let ahead = Store::holding(OBJECT_LEN);
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    let first = source_of(0, 2 * BLOCK);
    let second = source_of(1000, 2 * BLOCK);
    let third = source_of(2000, 4 * BLOCK);

    for (source, next) in [(&first, &second), (&second, &third)] {
        assert_eq!(
            read_on(&remote, source, 0..2 * BLOCK, next).await,
            Ok(expected(0..2 * BLOCK))
        );
    }
    settle().await;

    assert_eq!(
        *ahead.asked_keys.borrow(),
        [layout().segment_key(&third.key)]
    );
    assert_eq!(ahead.asked(), [(0, 2 * BLOCK)]);
}

#[compio::test]
async fn given_reads_at_random_places_when_reading_should_fetch_nothing_ahead() {
    let store = Store::holding(OBJECT_LEN);
    let ahead = Store::holding(OBJECT_LEN);
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);

    for block in [4, 1, 3, 0, 5, 2] {
        let range = block * BLOCK + 10..block * BLOCK + 500;
        assert_eq!(read(&remote, range.clone()).await, Ok(expected(range)));
    }
    settle().await;

    assert_eq!(ahead.asked(), []);
}

#[compio::test]
async fn given_readahead_turned_off_or_below_a_block_when_reading_in_order_should_fetch_nothing_ahead()
 {
    for read_ahead in [0, BLOCK - 1] {
        let store = Store::holding(OBJECT_LEN);
        let ahead = Store::holding(OBJECT_LEN);
        let remote = remote(&store, ahead.clone(), CACHE_BYTES, read_ahead);

        for block in 0..5 {
            let range = (block * BLOCK).saturating_sub(1)..(block + 1) * BLOCK;
            assert_eq!(read(&remote, range.clone()).await, Ok(expected(range)));
        }
        settle().await;

        assert_eq!(ahead.asked(), []);
        assert_eq!(store.asked().len(), 5);
    }
}

/// The table of readers forgot this one, and the block that readahead
/// fetched for it tells that it reads on.
#[compio::test]
async fn given_a_block_fetched_ahead_when_its_reader_reads_it_should_take_it_from_memory_and_read_further_ahead()
 {
    let store = Store::holding(OBJECT_LEN);
    let ahead = Store::holding(OBJECT_LEN);
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    assert_eq!(read(&remote, 0..BLOCK).await, Ok(expected(0..BLOCK)));
    assert_eq!(
        read(&remote, BLOCK - 1..2 * BLOCK).await,
        Ok(expected(BLOCK - 1..2 * BLOCK))
    );
    settle().await;
    assert_eq!(ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);
    for start_offset in 1..=READERS_MAX as u64 {
        let other = source_of(start_offset * 1000, OBJECT_LEN);
        assert_eq!(read_of(&remote, &other, 0..10).await, Ok(expected(0..10)));
    }
    let asked = store.asked().len();

    assert_eq!(
        read(&remote, 2 * BLOCK..2 * BLOCK + 10).await,
        Ok(expected(2 * BLOCK..2 * BLOCK + 10))
    );
    settle().await;

    assert_eq!(store.asked().len(), asked);
    assert_eq!(
        ahead.asked(),
        [(2 * BLOCK, 4 * BLOCK), (4 * BLOCK, 5 * BLOCK)]
    );
    assert_eq!(remote.take_read_metrics().unwrap().read_ahead_hits, 1);
}

/// The tier service starts no speculative fetch while a demand fetch
/// waits, so a read that waited for one would wait for itself.
#[compio::test]
async fn given_readahead_that_never_starts_when_a_read_needs_its_block_should_fetch_it_on_demand() {
    let executor = Recording::holding(true).await;
    let remote = RemoteSegments::cached(
        executor.clone(),
        layout(),
        &ReadCache::new(settings(CACHE_BYTES, READ_AHEAD)),
    );
    assert_eq!(read(&remote, 0..BLOCK).await, Ok(expected(0..BLOCK)));
    assert_eq!(
        read(&remote, BLOCK - 1..2 * BLOCK).await,
        Ok(expected(BLOCK - 1..2 * BLOCK))
    );
    assert!(
        executor
            .requests()
            .contains(&(TierJobClass::SpeculativeFetch, 2 * BLOCK))
    );

    let read = compio::time::timeout(
        Duration::from_secs(1),
        read(&remote, 2 * BLOCK - 1..3 * BLOCK),
    )
    .await;

    assert_eq!(
        read.expect("the read waited for readahead"),
        Ok(expected(2 * BLOCK - 1..3 * BLOCK))
    );
    let demand = executor
        .requests()
        .into_iter()
        .filter(|(class, _)| *class == TierJobClass::DemandFetch)
        .count();
    assert_eq!(demand, 3);
}

/// A sequential reader catches up with the readahead in front of it: the
/// read waits for the started GET of readahead rather than asking the store
/// for the same blocks again.
#[compio::test]
async fn given_readahead_in_flight_when_a_read_needs_its_blocks_should_wait_for_it_and_not_ask_the_store_again()
 {
    const LONG: u64 = 16 * BLOCK;
    let store = Store::holding(LONG);
    let ahead = Store::holding(LONG);
    let open = ahead.close();
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    assert_eq!(ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);

    let range = 2 * BLOCK - 1..3 * BLOCK;
    let mut read = Box::pin(read_of(&remote, &source, range.clone()));
    settle().await;
    assert!(futures::poll!(read.as_mut()).is_pending());
    open.send(()).unwrap();

    assert_eq!(read.await, Ok(expected(range)));
    assert_eq!(store.asked(), [(0, BLOCK), (BLOCK, 2 * BLOCK)]);
}

#[compio::test]
async fn given_readahead_that_fails_when_a_read_waits_for_it_should_fetch_its_blocks_again() {
    const LONG: u64 = 16 * BLOCK;
    let store = Store::holding(LONG);
    let ahead = Store::holding(LONG);
    let open = ahead.close();
    // The GET that the read joins, and the one that the read starts.
    ahead.failing.set(2);
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    assert_eq!(ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);

    let range = 2 * BLOCK - 1..3 * BLOCK;
    let mut read = Box::pin(read_of(&remote, &source, range.clone()));
    settle().await;
    assert!(futures::poll!(read.as_mut()).is_pending());
    assert_eq!(store.asked(), [(0, BLOCK), (BLOCK, 2 * BLOCK)]);
    open.send(()).unwrap();

    assert_eq!(read.await, Ok(expected(range)));
    assert_eq!(
        store.asked(),
        [(0, BLOCK), (BLOCK, 2 * BLOCK), (2 * BLOCK, 3 * BLOCK)]
    );
}

/// The store may take far longer than a poll can wait before it fails a GET,
/// and every poll of its blocks would wait for it.
#[compio::test]
async fn given_readahead_that_stalls_when_reads_need_its_blocks_should_fetch_them_after_a_bounded_wait()
 {
    const LONG: u64 = 16 * BLOCK;
    let store = Store::holding(LONG);
    let ahead = Store::holding(LONG);
    let _never = ahead.close();
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    assert_eq!(ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);

    let range = 2 * BLOCK - 1..3 * BLOCK;
    let mut waiting = Box::pin(read_of(&remote, &source, range.clone()));
    settle().await;
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let first = compio::time::timeout(2 * READ_AHEAD_WAIT_MAX, waiting).await;
    assert_eq!(first.expect("a bounded wait"), Ok(expected(range)));

    let next_range = 3 * BLOCK - 1..4 * BLOCK;
    let next = compio::time::timeout(
        READ_AHEAD_WAIT_MAX / 2,
        read_of(&remote, &source, next_range.clone()),
    )
    .await;
    assert_eq!(next.expect("no second wait"), Ok(expected(next_range)));
    assert_eq!(
        store.asked()[2..],
        [(2 * BLOCK, 3 * BLOCK), (3 * BLOCK, 4 * BLOCK)]
    );
}

/// The compio runtime, which keeps the length of every timer it starts.
#[derive(Default)]
struct KeepsTimers(RefCell<Vec<Duration>>);

impl ReadRuntime for KeepsTimers {
    fn now(&self) -> Instant {
        CompioRuntime.now()
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'_, ()> {
        self.0.borrow_mut().push(duration);
        CompioRuntime.sleep(duration)
    }

    fn spawn(&self, future: LocalBoxFuture<'static, ()>) {
        CompioRuntime.spawn(future);
    }
}

#[compio::test]
async fn given_one_readahead_fetch_of_several_blocks_when_a_read_needs_them_should_wait_for_it_once()
 {
    const LONG: u64 = 16 * BLOCK;
    let store = Store::holding(LONG);
    let ahead = Store::holding(LONG);
    let open = ahead.close();
    let timers = Rc::new(KeepsTimers::default());
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD)
        .with_runtime(Rc::clone(&timers) as _);
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    assert_eq!(ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);

    let range = 2 * BLOCK..4 * BLOCK;
    let mut waiting = Box::pin(read_of(&remote, &source, range.clone()));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    open.send(()).unwrap();

    assert_eq!(waiting.await, Ok(expected(range)));
    assert_eq!(timers.0.borrow().len(), 1);
    assert_eq!(store.asked(), [(0, BLOCK), (BLOCK, 2 * BLOCK)]);
}

/// A poll that spends its whole time on stalled readahead has none left for
/// the GET that answers it.
#[compio::test]
async fn given_stalled_readahead_when_a_read_has_a_short_deadline_should_keep_half_of_its_time_for_its_own_fetch()
 {
    const LONG: u64 = 16 * BLOCK;
    const LEFT: Duration = Duration::from_millis(400);
    let store = Store::holding(LONG);
    let ahead = Store::holding(LONG);
    let _never = ahead.close();
    let timers = Rc::new(KeepsTimers::default());
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD)
        .with_runtime(Rc::clone(&timers) as _);
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    assert_eq!(ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);

    let settings = PartitionReadSettings {
        deadline: Some(Instant::now() + LEFT),
        ..PartitionReadSettings::SHARD
    };
    let read = remote
        .read(&source, 2 * BLOCK, BLOCK_LEN, None, None, &settings)
        .await
        .unwrap();

    assert_eq!(read.as_slice(), expected(2 * BLOCK..3 * BLOCK));
    let waits = timers.0.borrow();
    assert!(matches!(waits[..], [wait] if wait <= LEFT / 2), "{waits:?}");
    assert_eq!(store.asked().last(), Some(&(2 * BLOCK, 3 * BLOCK)));
}

/// Readahead whose GET of block 2 fails once `fails` opens, and whose GET of
/// block 3 answers once `answers` does. No other GET ends.
struct FailsOneBlock {
    object: Bytes,
    fails: Shared<oneshot::Receiver<()>>,
    answers: Shared<oneshot::Receiver<()>>,
}

impl RemoteObjects for FailsOneBlock {
    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move {
            match range.start / BLOCK {
                2 => {
                    let _ = self.fails.clone().await;
                    Err(ObjectStoreError::Transport("refused".to_owned()))
                }
                3 => {
                    let _ = self.answers.clone().await;
                    let bounds =
                        usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap();
                    Ok(ObjectRange {
                        bytes: self.object.slice(bounds),
                        etag: String::new(),
                        size: self.object.len() as u64,
                    })
                }
                _ => future::pending().await,
            }
        }
        .boxed_local()
    }
}

#[compio::test]
async fn given_failed_readahead_when_another_read_cached_its_block_meanwhile_should_not_fetch_it_again()
 {
    const LONG: u64 = 16 * BLOCK;
    let store = Store::holding(LONG);
    let (fail, fails) = oneshot::channel();
    let (answer, answers) = oneshot::channel();
    let remote = remote_with(
        &store,
        Rc::new(FailsOneBlock {
            object: object(LONG),
            fails: fails.shared(),
            answers: answers.shared(),
        }),
        ReadCacheSettings {
            read_ahead_fetch_bytes: BLOCK,
            ..settings(CACHE_BYTES, READ_AHEAD)
        },
    );
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    let both = 2 * BLOCK..4 * BLOCK;
    let mut slow = Box::pin(read_of(&remote, &source, both.clone()));
    assert!(futures::poll!(slow.as_mut()).is_pending());
    fail.send(()).unwrap();
    settle().await;
    let fast = 2 * BLOCK..2 * BLOCK + 10;
    assert_eq!(
        read_of(&remote, &source, fast.clone()).await,
        Ok(expected(fast))
    );
    assert!(futures::poll!(slow.as_mut()).is_pending());
    answer.send(()).unwrap();

    assert_eq!(slow.await, Ok(expected(both)));
    assert_eq!(
        store.asked(),
        [(0, BLOCK), (BLOCK, 2 * BLOCK), (2 * BLOCK, 3 * BLOCK)]
    );
}

/// A read that first waits for every GET of readahead can have no time left
/// for the block that one of them failed to bring.
#[compio::test]
async fn given_failed_readahead_when_another_readahead_fetch_still_runs_should_fetch_the_failed_block_at_once()
 {
    const LONG: u64 = 16 * BLOCK;
    let store = Store::holding(LONG);
    let (fail, fails) = oneshot::channel();
    let (answer, answers) = oneshot::channel();
    let remote = remote_with(
        &store,
        Rc::new(FailsOneBlock {
            object: object(LONG),
            fails: fails.shared(),
            answers: answers.shared(),
        }),
        ReadCacheSettings {
            read_ahead_fetch_bytes: BLOCK,
            ..settings(CACHE_BYTES, READ_AHEAD)
        },
    );
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    let both = 2 * BLOCK..4 * BLOCK;
    let mut read = Box::pin(read_of(&remote, &source, both.clone()));
    assert!(futures::poll!(read.as_mut()).is_pending());

    fail.send(()).unwrap();
    settle().await;
    assert!(futures::poll!(read.as_mut()).is_pending());
    settle().await;

    assert_eq!(store.asked().last(), Some(&(2 * BLOCK, 3 * BLOCK)));
    answer.send(()).unwrap();
    assert_eq!(read.await, Ok(expected(both)));
}

/// A block that a read waited for is read, so its next read is a return
/// and not the first read of readahead.
#[compio::test]
async fn given_readahead_that_a_read_waited_for_when_reading_on_should_count_only_the_other_blocks_as_readahead_hits()
 {
    const LONG: u64 = 16 * BLOCK;
    let store = Store::holding(LONG);
    let ahead = Store::holding(LONG);
    let open = ahead.close();
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    let source = source_of(0, LONG);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_of(&remote, &source, range.clone()).await,
            Ok(expected(range))
        );
    }
    settle().await;
    assert_eq!(ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);
    let mut waiting = Box::pin(read_of(&remote, &source, 2 * BLOCK..2 * BLOCK + 10));
    settle().await;
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    open.send(()).unwrap();
    assert_eq!(waiting.await, Ok(expected(2 * BLOCK..2 * BLOCK + 10)));
    assert!(remote.take_read_metrics().is_some());

    let range = 2 * BLOCK..4 * BLOCK;
    assert_eq!(
        read_of(&remote, &source, range.clone()).await,
        Ok(expected(range))
    );

    assert_eq!(remote.take_read_metrics().unwrap().read_ahead_hits, 1);
}

/// Each store a shard reads has the readahead slots of its own tier
/// service, so the readahead of one never takes them from another.
#[compio::test]
async fn given_readahead_of_one_store_at_its_cap_when_another_store_reads_in_order_should_fetch_ahead_for_it()
 {
    const LONG: u64 = 16 * BLOCK;
    let cache = ReadCache::new(ReadCacheSettings {
        read_ahead_fetches: 1,
        ..settings(CACHE_BYTES, READ_AHEAD)
    });
    let own_ahead = Store::holding(LONG);
    let _own_open = own_ahead.close();
    let own = RemoteSegments::new(Store::holding(LONG) as _, layout())
        .with_cache(own_ahead.clone(), &cache);
    let peer_ahead = Store::holding(LONG);
    let _peer_open = peer_ahead.close();
    let peer = RemoteSegments::through_cache(
        Store::holding(LONG) as _,
        peer_ahead.clone(),
        layout(),
        &cache,
        StoreSlot(1),
        Rc::new(Gate(Cell::new(Some(7)))),
    );
    let source = source_of(0, LONG);

    for remote in [&own, &peer] {
        for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
            assert_eq!(
                read_of(remote, &source, range.clone()).await,
                Ok(expected(range))
            );
        }
    }
    settle().await;

    assert_eq!(own_ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);
    assert_eq!(peer_ahead.asked(), [(2 * BLOCK, 4 * BLOCK)]);
    assert_eq!(cache.ahead_fetches(OWN_STORE), 1);
    assert_eq!(cache.ahead_fetches(StoreSlot(1)), 1);
}

/// The copies of peers are in the node's own store, and one tier service
/// reads them all. Readahead queued past its slots would hold back its
/// housekeeping.
#[compio::test]
async fn given_readahead_of_one_peer_copy_at_the_cap_when_other_reads_of_the_own_store_run_should_fetch_nothing_more_ahead()
 {
    let executor = Recording::holding(true).await;
    let cache = ReadCache::new(ReadCacheSettings {
        read_ahead_fetches: 1,
        ..settings(CACHE_BYTES, READ_AHEAD)
    });
    let copy =
        |slot| RemoteSegments::peer_copy(executor.clone(), layout(), Some(&cache), StoreSlot(slot));
    let own = RemoteSegments::cached(executor.clone(), layout(), &cache);

    for remote in [&copy(0x81), &copy(0x82), &own] {
        for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
            assert_eq!(read(remote, range.clone()).await, Ok(expected(range)));
        }
    }
    settle().await;

    assert_eq!(cache.ahead_fetches(OWN_STORE), 1);
    let count = |class| {
        let requests = executor.requests();
        requests.iter().filter(|(of, _)| *of == class).count()
    };
    assert_eq!(count(TierJobClass::SpeculativeFetch), 1);
    // Each reads its own bytes, though all of them name one key here.
    assert_eq!(count(TierJobClass::DemandFetch), 3 * 2);
}

#[compio::test]
async fn given_two_stores_that_name_one_key_when_both_read_through_one_cache_should_each_get_their_own_bytes()
 {
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let own_store = Store::holding(OBJECT_LEN);
    let peer_store = Store::with(other_object(OBJECT_LEN));
    let own = RemoteSegments::new(Rc::clone(&own_store) as _, layout())
        .with_cache(Rc::new(Silent), &cache);
    let gate = Rc::new(Gate(Cell::new(Some(7))));
    let peer = peer(&peer_store, &cache, &gate);
    let range = 100..300_000;
    let theirs = other_object(OBJECT_LEN).slice(100..300_000).to_vec();

    for _ in 0..2 {
        assert_eq!(read(&own, range.clone()).await, Ok(expected(range.clone())));
        assert_eq!(read(&peer, range.clone()).await, Ok(theirs.clone()));
    }

    assert_eq!(own_store.asked(), [(0, 2 * BLOCK)]);
    assert_eq!(peer_store.asked(), [(0, 2 * BLOCK)]);
}

/// Readahead that passes the end of an object goes on into the one the
/// reader names next, and the reader's first read there goes on with it.
#[compio::test]
async fn given_a_reader_at_the_end_of_an_object_when_it_names_the_next_should_fetch_the_start_of_the_next_ahead()
 {
    let store = Store::holding(OBJECT_LEN);
    let ahead = Store::holding(OBJECT_LEN);
    let remote = remote(&store, ahead.clone(), CACHE_BYTES, READ_AHEAD);
    let first = source_of(0, 2 * BLOCK);
    let next = source_of(1000, 4 * BLOCK);

    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        assert_eq!(
            read_on(&remote, &first, range.clone(), &next).await,
            Ok(expected(range))
        );
    }
    settle().await;
    let next_key = layout().segment_key(&next.key);
    assert_eq!(*ahead.asked_keys.borrow(), std::slice::from_ref(&next_key));
    assert_eq!(ahead.asked(), [(0, 2 * BLOCK)]);
    let demand = store.asked().len();

    assert_eq!(read_of(&remote, &next, 0..10).await, Ok(expected(0..10)));
    settle().await;

    assert_eq!(store.asked().len(), demand);
    assert_eq!(*ahead.asked_keys.borrow(), [next_key.clone(), next_key]);
    assert_eq!(ahead.asked(), [(0, 2 * BLOCK), (2 * BLOCK, 4 * BLOCK)]);
}

/// What readahead of one store fetched never answers a read of another
/// store, even under the same key.
#[compio::test]
async fn given_readahead_of_a_peer_into_the_next_object_when_the_own_store_reads_that_object_should_fetch_its_own_bytes()
 {
    let cache = ReadCache::new(settings(CACHE_BYTES, READ_AHEAD));
    let own_store = Store::holding(OBJECT_LEN);
    let peer_store = Store::with(other_object(4 * BLOCK));
    let own = RemoteSegments::new(Rc::clone(&own_store) as _, layout())
        .with_cache(Rc::new(Silent), &cache);
    let gate = Rc::new(Gate(Cell::new(Some(7))));
    let peer = peer(&peer_store, &cache, &gate);
    let first = source_of(0, 2 * BLOCK);
    let next = source_of(1000, 4 * BLOCK);
    for range in [0..BLOCK, BLOCK - 1..2 * BLOCK] {
        read_on(&peer, &first, range, &next).await.unwrap();
    }
    settle().await;
    let peer_asked = peer_store.asked().len();

    assert_eq!(read_of(&own, &next, 0..10).await, Ok(expected(0..10)));
    assert_eq!(
        read_of(&peer, &next, 0..10).await,
        Ok(other_object(10).to_vec())
    );

    assert_eq!(own_store.asked(), [(0, BLOCK)]);
    assert_eq!(peer_store.asked().len(), peer_asked);
}

#[compio::test]
async fn given_a_long_term_index_read_twice_when_reading_should_ask_the_store_once_for_the_whole_object()
 {
    let store = Store::holding(30_000);
    let cache = ReadCache::with_demand_limit(settings(CACHE_BYTES, 0), 4 * BLOCK);
    let remote = RemoteSegments::new(store.clone(), layout()).with_cache(Rc::new(Silent), &cache);
    let log = RemoteRange {
        keyed_end_offset: Some(99),
        ..source()
    };

    let read = || remote.read_long_term_index(&log, 4 * BLOCK, &PartitionReadSettings::SHARD);
    assert_eq!(read().await.as_deref(), Ok(&expected(0..30_000)[..]));
    let _busy = cache.retained.acquire(4 * BLOCK_LEN).await;
    let cached = read()
        .now_or_never()
        .expect("a cached index waited for a permit");
    assert_eq!(cached.as_deref(), Ok(&expected(0..30_000)[..]));

    assert_eq!(store.asked(), [(0, 4 * BLOCK)]);
    let key = layout().long_term_key(&LongTermKey {
        prefix: log.key.prefix,
        start_offset: log.key.start_offset,
        end_offset: 99,
        object: SegmentObject::Index,
    });
    assert_eq!(*store.asked_keys.borrow(), [key]);
}

#[compio::test]
async fn given_a_long_term_index_missed_by_two_reads_at_once_when_both_wait_should_ask_the_store_once()
 {
    let store = Store::holding(30_000);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let log = RemoteRange {
        keyed_end_offset: Some(99),
        ..source()
    };
    let open = store.close();
    let mut first =
        Box::pin(remote.read_long_term_index(&log, 4 * BLOCK, &PartitionReadSettings::SHARD));
    let mut second =
        Box::pin(remote.read_long_term_index(&log, 4 * BLOCK, &PartitionReadSettings::SHARD));
    while store.waiting.get() == 0 {
        assert!(futures::poll!(first.as_mut()).is_pending());
        settle().await;
    }
    assert!(futures::poll!(second.as_mut()).is_pending());

    open.send(()).unwrap();

    assert_eq!(first.await.unwrap().len(), 30_000);
    assert_eq!(second.await.unwrap().len(), 30_000);
    assert_eq!(store.asked().len(), 1);
}

/// With no bytes for the cache, what reads fetch is not kept, so each
/// read asks the store as it did before the cache.
#[compio::test]
async fn given_no_cache_budget_when_reading_an_index_or_a_log_twice_should_ask_the_store_each_time()
{
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), 0, READ_AHEAD);
    let log = RemoteRange {
        keyed_end_offset: Some(99),
        ..source()
    };

    for _ in 0..2 {
        remote
            .read_long_term_index(&log, 1000, &PartitionReadSettings::SHARD)
            .await
            .unwrap();
        assert_eq!(read_of(&remote, &log, 10..20).await, Ok(expected(10..20)));
    }

    assert_eq!(store.asked(), [(0, 1000), (10, 20), (0, 1000), (10, 20)]);
    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);
}

#[compio::test]
async fn given_a_fresh_range_read_twice_through_a_cache_when_reading_should_ask_the_store_once_and_return_the_object_s_bytes()
 {
    let store = Store::holding(OBJECT_LEN);
    let cache = ReadCache::with_demand_limit(settings(CACHE_BYTES, READ_AHEAD), 4 * BLOCK);
    let remote = RemoteSegments::new(store.clone(), layout()).with_cache(Rc::new(Silent), &cache);
    let ranges = [
        100..200,
        BLOCK - 5..BLOCK + 5,
        1000..3 * BLOCK + 7,
        OBJECT_LEN - 10..OBJECT_LEN,
    ];

    for range in ranges {
        let read = || remote.read_fresh(7, range.clone(), reader(), &PartitionReadSettings::SHARD);
        let length = range.end - range.start;
        poll_metrics::CACHE_COPY_BYTES.set(0);
        assert_eq!(read().await.as_deref(), Ok(&expected(range.clone())[..]));
        assert_eq!(poll_metrics::CACHE_COPY_BYTES.get(), length);
        let _busy = cache.retained.acquire(4 * BLOCK_LEN).await;
        let cached = read()
            .now_or_never()
            .expect("a cached fresh range waited for a permit");
        assert_eq!(cached.as_deref(), Ok(&expected(range)[..]));
        assert_eq!(poll_metrics::CACHE_COPY_BYTES.get(), 2 * length);
    }

    // Each block once, the last one cut where the object ends.
    assert_eq!(
        store.asked(),
        [
            (0, BLOCK),
            (BLOCK, 2 * BLOCK),
            (2 * BLOCK, 4 * BLOCK),
            (5 * BLOCK, 6 * BLOCK)
        ]
    );
}

/// The store says where the object ends, so its last block is whole as
/// it is kept. A block past the end fails its GET and is not kept.
#[compio::test]
async fn given_a_fresh_object_shorter_than_its_placement_when_reading_should_fail_and_keep_only_its_own_bytes()
 {
    let store = Store::holding(BLOCK + 100);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);

    assert_eq!(
        remote
            .read_fresh(
                7,
                BLOCK + 50..BLOCK + 200,
                reader(),
                &PartitionReadSettings::SHARD
            )
            .await,
        Err(DiskFault::Tiered)
    );
    assert_eq!(
        remote
            .read_fresh(
                7,
                2 * BLOCK + 1..2 * BLOCK + 9,
                reader(),
                &PartitionReadSettings::SHARD
            )
            .await,
        Err(DiskFault::Tiered)
    );

    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 100);
    assert!(read_cache(&remote).fetching.borrow().is_empty());
}

#[compio::test]
async fn given_no_cache_budget_when_reading_a_fresh_range_twice_should_ask_the_store_each_time() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), 0, READ_AHEAD);

    for _ in 0..2 {
        let read = remote
            .read_fresh(7, 100..200, reader(), &PartitionReadSettings::SHARD)
            .await;
        assert_eq!(read.as_deref(), Ok(&expected(100..200)[..]));
    }

    assert_eq!(store.asked(), [(100, 200), (100, 200)]);
    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);
}

/// What the shard uploaded serves its polls whatever the cache keeps of
/// what it fetches.
#[compio::test]
async fn given_a_fresh_object_this_shard_uploaded_when_polls_read_its_blobs_should_not_ask_the_store()
 {
    for cache_bytes in [0, CACHE_BYTES] {
        let store = Store::holding(OBJECT_LEN);
        let remote = remote(&store, Rc::new(Silent), cache_bytes, 0);
        remote.cache_fresh_object(7, object(OBJECT_LEN), std::iter::empty());

        let blob = remote
            .read_fresh(7, 100..200, reader(), &PartitionReadSettings::SHARD)
            .await;
        let fetched = remote
            .fetch_fresh(
                7,
                [300..400, 400..500],
                reader(),
                &PartitionReadSettings::SHARD,
            )
            .await
            .unwrap();

        assert_eq!(blob.as_deref(), Ok(&expected(100..200)[..]));
        assert_eq!(fetched.get(7, &(400..500)).unwrap(), expected(400..500));
        assert_eq!(store.asked(), [], "a cache of {cache_bytes} bytes");
    }
}

/// A poll of batches far apart in a fresh object fetches the blocks of
/// those batches, not the messages of other partitions between them.
#[compio::test]
async fn given_blobs_far_apart_in_a_fresh_object_when_fetching_them_through_the_cache_should_fetch_only_their_blocks()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let far = 4 * BLOCK + 10..4 * BLOCK + 20;

    let fetched = remote
        .fetch_fresh(
            7,
            [far.clone(), 10..20],
            reader(),
            &PartitionReadSettings::SHARD,
        )
        .await
        .unwrap();

    assert_eq!(fetched.get(7, &(10..20)).unwrap(), expected(10..20));
    assert_eq!(fetched.get(7, &far).unwrap(), expected(far));
    assert_eq!(store.asked(), [(0, BLOCK), (4 * BLOCK, 5 * BLOCK)]);
}

/// Bytes the cache would refuse are not copied for it first.
#[test]
fn given_bytes_longer_than_the_cache_when_holding_them_should_take_nothing() {
    assert_eq!(held_within(Bytes::from(vec![0; 11]), 10), None);
    let shared = Bytes::from(vec![0; 10]);
    let _other_owner = shared.clone();
    assert_eq!(held_within(shared, 10).map(|(_, taken)| taken), Some(10));
}

/// Uploads end in any order, so the object the cache lets go of past
/// the held share can be any of those it holds. Its rows go with it.
#[compio::test]
async fn given_objects_held_out_of_id_order_when_the_cache_lets_one_go_should_drop_its_rows() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), 8 * BLOCK_LEN, 0);
    for object_id in [10, 3, 4, 5, 6, 7, 8] {
        remote.cache_fresh_object(object_id, object(BLOCK), [partition(1)]);
    }

    remote.cache_fresh_object(9, object(BLOCK), [partition(1)]);

    let rows: Vec<u128> = read_cache(&remote)
        .held
        .borrow()
        .objects
        .keys()
        .copied()
        .collect();
    assert_eq!(rows, [3, 4, 5, 6, 7, 8, 9]);
    assert!(!remote.holds_fresh_object(10));
}

#[compio::test]
async fn given_an_uploaded_object_when_much_is_fetched_after_it_should_still_hold_it() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), 8 * BLOCK_LEN, 0);
    remote.cache_fresh_object(7, object(BLOCK), std::iter::empty());

    for other in 100..140 {
        remote
            .read_fresh(other, 0..BLOCK, reader(), &PartitionReadSettings::SHARD)
            .await
            .unwrap();
    }
    let asked = store.asked().len();

    assert_eq!(
        remote
            .read_fresh(7, 10..20, reader(), &PartitionReadSettings::SHARD)
            .await
            .as_deref(),
        Ok(&expected(10..20)[..])
    );
    assert_eq!(store.asked().len(), asked);
}

/// A buffer the shard built and no longer shares is held as it is, and
/// counts as its capacity. A shared one is copied to its length: its
/// owner cannot tell what else it holds.
#[compio::test]
async fn given_uploaded_buffers_when_held_should_count_the_memory_they_take() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let mut grown = bytes::BytesMut::with_capacity(1200);
    grown.resize(600, b'x');
    let mut shared = bytes::BytesMut::with_capacity(1200);
    shared.resize(100, b'y');
    let shared = shared.freeze();

    remote.cache_fresh_object(1, grown.freeze(), std::iter::empty());
    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 1200);
    remote.cache_fresh_object(2, shared.clone(), std::iter::empty());
    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 1300);
    assert_eq!(
        remote
            .read_fresh(2, 0..100, reader(), &PartitionReadSettings::SHARD)
            .await
            .unwrap(),
        shared
    );
}

fn partition(id: usize) -> IggyNamespace {
    IggyNamespace::new(1, 1, id)
}

/// Whether the cache holds the fresh object `object_id` apart, as one
/// that the rewrite has yet to release.
fn holds_apart(remote: &RemoteSegments, object_id: u128) -> bool {
    read_cache(remote)
        .cache
        .borrow()
        .is_held(&CacheKey::Whole(ObjectId::own_fresh(object_id)))
}

/// An object holds the batches of several partitions, and the polls of
/// each read it until its own long-term floor passes it.
#[compio::test]
async fn given_an_uploaded_object_of_two_partitions_when_their_floors_pass_it_should_release_it_after_the_last()
 {
    for cache_bytes in [0, CACHE_BYTES] {
        let store = Store::holding(OBJECT_LEN);
        let remote = remote(&store, Rc::new(Silent), cache_bytes, 0);
        remote.cache_fresh_object(7, object(BLOCK), [partition(1), partition(2)]);
        remote.note_fresh_commit(partition(1), 7, 10);
        remote.note_fresh_commit(partition(2), 7, 40);
        remote.note_fresh_commit(partition(1), 7, 12);
        remote.settle_fresh_object(7);

        remote.note_long_term_floor(partition(1), 11);
        remote.note_long_term_floor(partition(2), 50);
        assert!(holds_apart(&remote, 7), "a cache of {cache_bytes} bytes");
        remote.note_long_term_floor(partition(1), 12);

        assert!(!holds_apart(&remote, 7), "a cache of {cache_bytes} bytes");
        let fresh = read_cache(&remote).held.borrow();
        assert!(fresh.objects.is_empty() && fresh.by_end.is_empty());
    }
}

/// With nothing else to keep, an object the rewrites released leaves.
#[compio::test]
async fn given_no_cache_budget_when_an_uploaded_object_is_released_should_drop_it() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), 0, 0);
    remote.cache_fresh_object(7, object(BLOCK), [partition(1)]);
    remote.note_fresh_commit(partition(1), 7, 10);

    remote.note_long_term_floor(partition(1), 10);

    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);
    assert_eq!(read_fresh_asked(&remote, &store, 7).await, 1);
}

/// How many GETs a read of the fresh object `object_id` asks for.
async fn read_fresh_asked(remote: &RemoteSegments, store: &Store, object_id: u128) -> usize {
    let before = store.asked().len();
    remote
        .read_fresh(object_id, 10..20, reader(), &PartitionReadSettings::SHARD)
        .await
        .unwrap();
    store.asked().len() - before
}

/// A send the shard answered as not accepted, or one whose partition
/// left, never makes its partition read the object.
#[compio::test]
async fn given_a_partition_that_committed_nothing_in_an_uploaded_object_when_its_sends_settle_should_not_keep_it_held()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    remote.cache_fresh_object(7, object(BLOCK), [partition(1), partition(2), partition(3)]);
    remote.note_fresh_commit(partition(1), 7, 10);
    remote.note_fresh_commit(partition(3), 7, 10);

    remote.settle_fresh_object(7);
    remote.forget_partition(partition(3));
    assert!(holds_apart(&remote, 7));
    remote.note_long_term_floor(partition(1), 10);

    assert!(!holds_apart(&remote, 7));
    assert_eq!(read_fresh_asked(&remote, &store, 7).await, 0, "still kept");
}

/// A floor that stops moving never lets held objects take more than
/// their share, and what the cache released on its own is released once.
#[compio::test]
async fn given_a_floor_that_never_moves_when_the_shard_uploads_on_should_hold_no_more_than_the_held_share()
 {
    let budget = 16 * BLOCK_LEN;
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), budget, 0);

    for object_id in 0..40 {
        remote.cache_fresh_object(object_id, object(BLOCK), [partition(1)]);
        remote.note_fresh_commit(partition(1), object_id, u64::try_from(object_id).unwrap());
        let cache = read_cache(&remote).cache.borrow();
        assert!(cache.held_apart() <= budget - budget / UNHELD_SHARE);
    }
    let rows = read_cache(&remote).held.borrow().objects.len();
    assert!(rows <= 16, "{rows} rows for objects the cache let go");

    remote.note_long_term_floor(partition(1), 39);

    let fresh = read_cache(&remote).held.borrow();
    assert!(fresh.objects.is_empty() && fresh.by_end.is_empty());
    assert_eq!(read_cache(&remote).cache.borrow().held_apart(), 0);
}

/// With no bytes for the cache, what the shard uploads is held in a
/// bound of its own.
#[compio::test]
async fn given_no_cache_budget_when_the_shard_uploads_more_than_the_fresh_bound_should_hold_no_more_than_it()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), 0, 0);
    let upload = Bytes::from(vec![7; 4 * 1024 * 1024]);

    for object_id in 0..24 {
        remote.cache_fresh_object(object_id, upload.clone(), [partition(1)]);
        let held = remote.take_read_metrics().unwrap().cached_bytes;
        assert!(held <= FRESH_CACHE_BYTES as u64, "{held}");
    }

    assert!(holds_apart(&remote, 23));
    assert_eq!(read_fresh_asked(&remote, &store, 23).await, 0);
}

/// A peer that may not be read now gets no request, and its bytes in
/// the cache are not served either.
#[compio::test]
async fn given_a_peer_that_stopped_admitting_reads_when_its_bytes_are_cached_should_refuse_them_without_a_get()
 {
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let store = Store::holding(OBJECT_LEN);
    let gate = Rc::new(Gate(Cell::new(Some(7))));
    let peer = peer(&store, &cache, &gate);
    assert_eq!(read(&peer, 100..200).await, Ok(expected(100..200)));

    gate.0.set(None);

    assert_eq!(read(&peer, 100..200).await, Err(DiskFault::Retryable));
    assert_eq!(store.asked(), [(0, BLOCK)]);
}

/// No read reaches what a peer's blocks were kept under once its gate
/// moves, so they leave the cache, and the blocks of other stores stay.
#[compio::test]
async fn given_a_peer_whose_gate_moved_when_read_again_should_drop_its_blocks_and_keep_the_others()
{
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let own = RemoteSegments::new(Store::holding(OBJECT_LEN) as _, layout())
        .with_cache(Rc::new(Silent), &cache);
    let gate = Rc::new(Gate(Cell::new(Some(7))));
    let peer = peer(&Store::holding(OBJECT_LEN), &cache, &gate);
    assert_eq!(read(&own, 100..200).await, Ok(expected(100..200)));
    assert_eq!(read(&peer, 100..200).await, Ok(expected(100..200)));
    assert_eq!(cache.take_metrics().cached_bytes, 2 * BLOCK);

    gate.0.set(None);

    assert_eq!(read(&peer, 100..200).await, Err(DiskFault::Retryable));
    assert_eq!(
        cache.take_metrics().cached_bytes,
        BLOCK,
        "the own store's block"
    );
}

/// A root that another cluster owns now can name other bytes under the
/// same key, so the bytes read under the old owner are not served.
#[compio::test]
async fn given_a_peer_whose_owner_changed_when_reading_bytes_cached_under_the_old_one_should_fetch_them_again()
 {
    let cache = ReadCache::new(settings(CACHE_BYTES, 0));
    let store = Store::holding(OBJECT_LEN);
    let gate = Rc::new(Gate(Cell::new(Some(7))));
    let peer = peer(&store, &cache, &gate);
    assert_eq!(read(&peer, 100..200).await, Ok(expected(100..200)));

    gate.0.set(Some(8));

    assert_eq!(read(&peer, 100..200).await, Ok(expected(100..200)));
    assert_eq!(store.asked(), [(0, BLOCK), (0, BLOCK)]);
}

/// Every store a shard reads takes from one budget.
#[compio::test]
async fn given_reads_of_the_own_store_and_of_peers_when_cached_should_keep_within_one_budget() {
    let budget = 8 * BLOCK_LEN;
    let cache = ReadCache::new(settings(budget, 0));
    let own_store = Store::holding(16 * BLOCK);
    let own = RemoteSegments::new(Rc::clone(&own_store) as _, layout())
        .with_cache(Rc::new(Silent), &cache);
    let gate = Rc::new(Gate(Cell::new(Some(7))));
    let peers: Vec<RemoteSegments> = (1..=3)
        .map(|slot| {
            let store = Store::holding(16 * BLOCK);
            let demand: Rc<dyn RemoteObjects> = store as _;
            RemoteSegments::through_cache(
                Rc::clone(&demand),
                demand,
                layout(),
                &cache,
                StoreSlot(slot),
                Rc::clone(&gate) as Rc<dyn ReadGate>,
            )
        })
        .collect();
    let source = source_of(0, 16 * BLOCK);

    for remote in std::iter::once(&own).chain(&peers) {
        for block in 0..16 {
            read_of(remote, &source, block * BLOCK..block * BLOCK + 10)
                .await
                .unwrap();
        }
    }

    assert!(cache.take_metrics().cached_bytes <= budget as u64);
}

#[compio::test]
async fn given_reads_when_taking_the_metrics_should_count_since_the_last_take() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    read(&remote, 100..300_000).await.unwrap();
    read(&remote, 100..300_000).await.unwrap();

    let first = remote.take_read_metrics().unwrap();
    let second = remote.take_read_metrics().unwrap();

    assert_eq!(
        first,
        RemoteReadMetrics {
            block_hits: 2,
            block_misses: 2,
            demand_bytes: 2 * BLOCK,
            cached_bytes: 2 * BLOCK,
            ..RemoteReadMetrics::default()
        }
    );
    assert_eq!(
        second,
        RemoteReadMetrics {
            cached_bytes: 2 * BLOCK,
            ..RemoteReadMetrics::default()
        }
    );
}

/// The segment of `len` bytes of partition `partition_id` of a topic of
/// this cluster, which the cache counts apart from the others.
fn partition_source(partition_id: u64, len: u64) -> RemoteRange {
    let mut source = source_of(0, len);
    source.key.prefix.partition_id = partition_id;
    source
}

/// The settings of a partition whose limit is `blocks` blocks.
const fn limited(blocks: usize) -> PartitionReadSettings {
    PartitionReadSettings {
        limit: Some(blocks * BLOCK_LEN),
        read_ahead: None,
        left: None,
        deadline: None,
    }
}

async fn read_as(
    remote: &RemoteSegments,
    source: &RemoteRange,
    range: Range<u64>,
    settings: &PartitionReadSettings,
) -> Result<Vec<u8>, DiskFault> {
    let len = usize::try_from(range.end - range.start).unwrap();
    remote
        .read(source, range.start, len, None, None, settings)
        .await
        .map(|read| read.as_slice().to_vec())
}

/// Blocks of `source` of the node's own store that the cache holds.
fn cached_blocks(remote: &RemoteSegments, source: &RemoteRange) -> u64 {
    let object = ObjectId::segment(OWN_STORE, 0, source);
    let last = object.last_block(BLOCK).unwrap();
    let cache = read_cache(remote).cache.borrow();
    (0..=last)
        .filter(|index| {
            cache.holds(&CacheKey::Block {
                object,
                index: *index,
            })
        })
        .count() as u64
}

/// A partition over its limit evicts its own blocks, so a long history
/// it reads once leaves what the others hold where it was.
#[compio::test]
async fn given_a_partition_with_a_small_limit_reading_a_long_history_when_another_holds_blocks_should_keep_them()
 {
    let store = Store::holding(40 * BLOCK);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let (shared, long) = (
        partition_source(1, 40 * BLOCK),
        partition_source(2, 40 * BLOCK),
    );
    read_as(
        &remote,
        &shared,
        0..4 * BLOCK,
        &PartitionReadSettings::SHARD,
    )
    .await
    .unwrap();

    for block in 0..40 {
        let range = block * BLOCK..(block + 1) * BLOCK;
        assert_eq!(
            read_as(&remote, &long, range.clone(), &limited(8)).await,
            Ok(expected(range))
        );
    }

    assert_eq!(cached_blocks(&remote, &shared), 4);
    assert_eq!(cached_blocks(&remote, &long), 8);
    assert_eq!(read_cache(&remote).take_metrics().limit_evictions, 32);
}

/// A limit below eight blocks keeps nothing, as a cache of no bytes does:
/// each read asks the store for exactly its range. Lifted, the reads go
/// through blocks again.
#[compio::test]
async fn given_a_limit_under_eight_blocks_when_reading_should_ask_the_store_for_exactly_each_range_and_keep_nothing()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, READ_AHEAD);
    let nothing = PartitionReadSettings {
        limit: Some(0),
        read_ahead: None,
        left: None,
        deadline: None,
    };

    let under = limited(usize::try_from(LIMIT_BLOCKS_MIN).unwrap() - 1);
    for settings in [under, nothing] {
        for _ in 0..2 {
            assert_eq!(
                read_as(&remote, &source(), 100..300, &settings).await,
                Ok(expected(100..300))
            );
        }
    }
    settle().await;

    assert_eq!(store.asked(), [(100, 300); 4]);
    assert_eq!(read_cache(&remote).take_metrics().cached_bytes, 0);
    read_as(&remote, &source(), 100..300, &PartitionReadSettings::SHARD)
        .await
        .unwrap();
    assert_eq!(store.asked()[4], (0, BLOCK));
}

/// Readahead keeps at most an eighth of a partition's limit in front of
/// its readers, or of the shard's budget when that is smaller, and none
/// below two blocks.
#[compio::test]
async fn given_partition_limits_and_readahead_when_reading_in_order_should_fetch_ahead_within_them()
{
    // (row, the shard's budget, settings, the most blocks fetched ahead
    // of the reader)
    for (row, cache_bytes, settings, blocks_ahead) in [
        (
            "the shard's readahead",
            CACHE_BYTES,
            PartitionReadSettings::SHARD,
            8,
        ),
        ("an eighth of the limit", CACHE_BYTES, limited(32), 4),
        (
            "an eighth of the limit is one block",
            CACHE_BYTES,
            limited(8),
            0,
        ),
        (
            "the partition's own readahead",
            CACHE_BYTES,
            PartitionReadSettings {
                limit: None,
                read_ahead: Some(2 * BLOCK),
                left: None,
                deadline: None,
            },
            2,
        ),
        (
            "the partition's readahead is one block",
            CACHE_BYTES,
            PartitionReadSettings {
                limit: None,
                read_ahead: Some(BLOCK),
                left: None,
                deadline: None,
            },
            0,
        ),
        (
            "the partition's readahead past an eighth of the budget",
            32 * BLOCK_LEN,
            PartitionReadSettings {
                limit: None,
                read_ahead: Some(16 * BLOCK),
                left: None,
                deadline: None,
            },
            4,
        ),
        (
            "the partition's readahead past an eighth of a limit above the budget",
            32 * BLOCK_LEN,
            PartitionReadSettings {
                limit: Some(64 * BLOCK_LEN),
                read_ahead: Some(16 * BLOCK),
                left: None,
                deadline: None,
            },
            4,
        ),
    ] {
        let len = 40 * BLOCK;
        let (store, ahead) = (Store::holding(len), Store::holding(len));
        let remote = remote(&store, Rc::clone(&ahead) as _, cache_bytes, READ_AHEAD);
        let source = partition_source(1, len);
        for block in 0..12 {
            read_as(
                &remote,
                &source,
                block * BLOCK..(block + 1) * BLOCK,
                &settings,
            )
            .await
            .unwrap();
            settle().await;
        }

        let reach = ahead.asked().iter().map(|(_, end)| *end).max().unwrap_or(0);
        assert_eq!(
            reach.div_ceil(BLOCK).saturating_sub(12),
            blocks_ahead,
            "{row}"
        );
    }
}

/// A partition's own readahead keeps within an eighth of the shard's
/// cache when its limit is unset or above that cache.
#[compio::test]
async fn given_a_partition_readahead_above_an_eighth_of_the_shard_cache_when_reading_in_order_should_fetch_ahead_within_it()
 {
    const SHARD_CACHE_BYTES: usize = 32 * BLOCK_LEN;
    for (row, limit) in [
        ("no limit", None),
        ("a limit above the cache", Some(2 * SHARD_CACHE_BYTES)),
    ] {
        let len = 40 * BLOCK;
        let (store, ahead) = (Store::holding(len), Store::holding(len));
        let remote = remote(&store, Rc::clone(&ahead) as _, SHARD_CACHE_BYTES, 2 * BLOCK);
        let source = partition_source(1, len);
        let settings = PartitionReadSettings {
            limit,
            read_ahead: Some(16 * BLOCK),
            left: None,
            deadline: None,
        };
        for block in 0..12 {
            read_as(
                &remote,
                &source,
                block * BLOCK..(block + 1) * BLOCK,
                &settings,
            )
            .await
            .unwrap();
            settle().await;
        }

        let reach = ahead.asked().iter().map(|(_, end)| *end).max().unwrap_or(0);
        let an_eighth_of_the_cache = (SHARD_CACHE_BYTES / AHEAD_SHARE / BLOCK_LEN) as u64;
        assert_eq!(
            reach.div_ceil(BLOCK).saturating_sub(12),
            an_eighth_of_the_cache,
            "{row}"
        );
    }
}

/// The settings of a partition that can leave the shard, and its flag.
fn leaving() -> (PartitionReadSettings, PartitionLeft) {
    let left = PartitionLeft::default();
    let settings = PartitionReadSettings {
        left: Some(left.clone()),
        ..PartitionReadSettings::SHARD
    };
    (settings, left)
}

/// What a GET in flight for a partition that left the shard fetches is
/// not kept, and nothing else of the partition is either.
#[compio::test]
async fn given_a_partition_that_left_the_shard_when_its_get_in_flight_ends_should_keep_nothing() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let (settings, left) = leaving();
    read_as(&remote, &source(), 0..BLOCK, &settings)
        .await
        .unwrap();
    let open = store.close();
    let source = source();
    let mut in_flight = Box::pin(read_as(&remote, &source, BLOCK..2 * BLOCK, &settings));
    assert!(futures::poll!(in_flight.as_mut()).is_pending());

    left.set();
    remote.forget_reader(source.key.prefix);
    open.send(()).unwrap();

    assert_eq!(in_flight.await, Ok(expected(BLOCK..2 * BLOCK)));
    assert_eq!(cached_blocks(&remote, &source), 0);
    assert_eq!(read_cache(&remote).take_metrics().cached_bytes, 0);
    read_as(
        &remote,
        &source,
        BLOCK..2 * BLOCK,
        &PartitionReadSettings::SHARD,
    )
    .await
    .unwrap();
    assert_eq!(cached_blocks(&remote, &source), 1, "a new read keeps again");
}

/// A poll that outlives its partition, after the last GET it had in
/// flight ended, starts no GET for it and leaves nothing in the cache,
/// through the cache or past it.
#[compio::test]
async fn given_a_partition_that_left_the_shard_when_its_poll_reads_on_after_its_gets_ended_should_start_no_get_and_keep_nothing()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let (settings, left) = leaving();
    read_as(&remote, &source(), 0..BLOCK, &settings)
        .await
        .unwrap();

    let uncached = RemoteSegments::new(store.clone(), layout());
    let log = source();
    let waiting = uncached.read(&log, 0, 1, None, None, &settings);
    left.set();
    remote.forget_reader(source().key.prefix);
    assert!(matches!(waiting.await, Err(DiskFault::Retryable)));
    let under = PartitionReadSettings {
        limit: Some(BLOCK_LEN),
        ..settings.clone()
    };

    assert_eq!(
        read_as(&remote, &source(), BLOCK..2 * BLOCK, &settings).await,
        Err(DiskFault::Retryable)
    );
    assert_eq!(
        read_as(&remote, &source(), 0..100, &under).await,
        Err(DiskFault::Retryable),
        "nor past the cache"
    );
    assert_eq!(
        remote.read_long_term_index(&source(), 5, &settings).await,
        Err(DiskFault::Retryable)
    );
    settle().await;
    assert_eq!(store.asked(), [(0, BLOCK)]);
    assert_eq!(read_cache(&remote).take_metrics().cached_bytes, 0);
    let owner = ReadOwner {
        store: OWN_STORE,
        prefix: source().key.prefix,
    };
    assert_eq!(read_cache(&remote).cache.borrow().limit(&owner), None);
}

/// A rewrite that hands a segment over a stride at a time stops once its
/// partition leaves the shard, and what it handed over before goes.
#[compio::test]
async fn given_a_partition_that_leaves_the_shard_while_a_rewrite_carries_its_segment_should_keep_nothing_of_it()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let log_len = (3 * REWRITE_YIELD_BYTES) as u64;
    let source = RemoteRange {
        keyed_end_offset: Some(9),
        ..source_of(0, log_len)
    };
    let log = object(log_len);
    let (settings, left) = leaving();
    let mut share = RewriteShare::unpaced();
    let mut carrying =
        std::pin::pin!(remote.carry_long_term(&source, &log, b"index", &settings, &mut share));
    assert!(futures::poll!(carrying.as_mut()).is_pending());
    assert!(read_cache(&remote).take_metrics().cached_bytes > 0);

    left.set();
    remote.forget_reader(source.key.prefix);
    carrying.await;

    let metrics = read_cache(&remote).take_metrics();
    assert_eq!(metrics.cached_bytes, 0);
    assert_eq!(metrics.carried_bytes, 0);
    assert!(read_cache(&remote).carried.borrow().is_empty());
}

/// A peer's partition and one of the node's own read within one budget,
/// and the peer's over its limit evicts only its own blocks.
#[compio::test]
async fn given_a_peer_partition_over_its_limit_and_an_own_one_when_reading_should_share_the_budget()
{
    let budget = 16 * BLOCK_LEN;
    let cache = ReadCache::new(settings(budget, 0));
    let own_store = Store::holding(40 * BLOCK);
    let own = RemoteSegments::new(Rc::clone(&own_store) as _, layout())
        .with_cache(Rc::new(Silent), &cache);
    let gate = Rc::new(Gate(Cell::new(Some(7))));
    let peer = peer(&Store::holding(40 * BLOCK), &cache, &gate);
    let source = partition_source(1, 40 * BLOCK);
    read_as(&own, &source, 0..4 * BLOCK, &PartitionReadSettings::SHARD)
        .await
        .unwrap();

    for block in 0..40 {
        let range = block * BLOCK..(block + 1) * BLOCK;
        read_as(&peer, &source, range, &limited(8)).await.unwrap();
    }
    assert_eq!(cached_blocks(&own, &source), 4);
    for block in 4..40 {
        let range = block * BLOCK..(block + 1) * BLOCK;
        read_as(&own, &source, range, &PartitionReadSettings::SHARD)
            .await
            .unwrap();
    }

    let metrics = cache.take_metrics();
    assert_eq!(metrics.cached_bytes, budget as u64);
    assert_eq!(metrics.limit_evictions, 32);
}

/// More partitions on a shard than the default budget has room for at
/// the least cache each: without limits each keeps what it reads while
/// the budget has room, as before limits. With a limit each holds at
/// most it, and the budget binds them all, whatever the limits add up
/// to.
#[compio::test]
async fn given_forty_partitions_reading_at_the_default_budget_when_with_or_without_limits_should_cache_within_each_bound()
 {
    let partitions: Vec<RemoteRange> = (0..40).map(|id| partition_source(id, 40 * BLOCK)).collect();
    for (settings, blocks_each) in [(PartitionReadSettings::SHARD, 4), (limited(8), 16)] {
        let store = Store::holding(40 * BLOCK);
        let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
        for source in &partitions {
            for block in 0..blocks_each {
                let range = block * BLOCK..(block + 1) * BLOCK;
                read_as(&remote, source, range, &settings).await.unwrap();
            }
        }

        let cached: Vec<u64> = partitions
            .iter()
            .map(|source| cached_blocks(&remote, source))
            .collect();
        if settings.limit.is_none() {
            assert_eq!(
                cached, [blocks_each; 40],
                "every partition keeps what it read"
            );
        } else {
            assert!(cached.iter().all(|blocks| *blocks <= 8), "{cached:?}");
        }
        assert!(read_cache(&remote).take_metrics().cached_bytes <= CACHE_BYTES as u64);
    }
}

/// An index past an eighth of the partition's limit would take more than
/// the share on its own, so a rewrite hands over nothing of the segment.
#[compio::test]
async fn given_an_index_larger_than_an_eighth_of_the_partition_limit_when_a_rewrite_carries_its_segment_should_keep_none_of_it()
 {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let segment = source_of(0, 40 * BLOCK);
    let log = object(40 * BLOCK);
    read_as(&remote, &segment, 0..10, &limited(16))
        .await
        .unwrap();
    let held = read_cache(&remote).take_metrics().cached_bytes;
    let index = vec![7_u8; usize::try_from(2 * BLOCK + 1).unwrap()];

    remote
        .carry_long_term(
            &segment,
            &log,
            &index,
            &PartitionReadSettings::SHARD,
            &mut RewriteShare::unpaced(),
        )
        .await;

    let metrics = read_cache(&remote).take_metrics();
    assert_eq!(metrics.carried_bytes, 0);
    assert_eq!(metrics.cached_bytes, held);
}

/// A rewrite hands the cache no more of a segment than an eighth of the
/// limit of its partition, and nothing under eight blocks of it.
#[compio::test]
async fn given_a_partition_limit_when_a_rewrite_carries_its_segment_should_keep_an_eighth_of_it() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let segment = source_of(0, 40 * BLOCK);
    let log = object(40 * BLOCK);

    let mut share = RewriteShare::unpaced();

    remote
        .carry_long_term(
            &segment,
            &log,
            b"index",
            &PartitionReadSettings::SHARD,
            &mut share,
        )
        .await;
    let unlimited = read_cache(&remote).take_metrics().carried_bytes;
    read_as(&remote, &segment, 0..10, &limited(16))
        .await
        .unwrap();
    remote
        .carry_long_term(
            &segment,
            &log,
            b"index",
            &PartitionReadSettings::SHARD,
            &mut share,
        )
        .await;
    let within_limit = read_cache(&remote).take_metrics().carried_bytes;
    read_as(&remote, &segment, 0..10, &limited(7))
        .await
        .unwrap();
    remote
        .carry_long_term(
            &segment,
            &log,
            b"index",
            &PartitionReadSettings::SHARD,
            &mut share,
        )
        .await;

    // The index takes its room in the eighth, a block of the tail.
    assert_eq!(unlimited, CACHE_BYTES as u64 / 8 - BLOCK + 5);
    assert_eq!(within_limit, BLOCK + 5);
    assert_eq!(read_cache(&remote).take_metrics().carried_bytes, 0);
}

/// An eighth of a large cache takes milliseconds to copy, so a rewrite
/// that carries more than a stride of its segment gives way in between,
/// and still carries all of it.
#[compio::test]
async fn given_a_tail_longer_than_a_stride_when_carried_should_give_way_in_between() {
    let store = Store::holding(OBJECT_LEN);
    let remote = remote(&store, Rc::new(Silent), CACHE_BYTES, 0);
    let segment = source_of(0, 40 * BLOCK);
    let log = object(40 * BLOCK);
    let mut share = RewriteShare::unpaced();
    let mut carrying = std::pin::pin!(remote.carry_long_term(
        &segment,
        &log,
        b"index",
        &PartitionReadSettings::SHARD,
        &mut share
    ));

    assert!(futures::poll!(carrying.as_mut()).is_pending());
    let carried_before_the_end = read_cache(&remote).take_metrics().carried_bytes;
    carrying.await;

    assert_eq!(carried_before_the_end, 0, "counted once it ends");
    assert_eq!(
        read_cache(&remote).take_metrics().carried_bytes,
        CACHE_BYTES as u64 / 8 - BLOCK + 5
    );
}

/// A block larger than a stride is copied a stride at a time too.
#[compio::test]
async fn given_blocks_larger_than_a_stride_when_carried_should_give_way_inside_them() {
    const LARGE_BLOCK: u64 = 4 * 1024 * 1024;
    let store = Store::holding(OBJECT_LEN);
    let remote = remote_with(
        &store,
        Rc::new(Silent),
        ReadCacheSettings {
            block_bytes: LARGE_BLOCK,
            ..settings(CACHE_BYTES, 0)
        },
    );
    let segment = source_of(0, 4 * LARGE_BLOCK);
    let log = object(4 * LARGE_BLOCK);
    let mut share = RewriteShare::unpaced();
    let mut carrying = std::pin::pin!(remote.carry_long_term(
        &segment,
        &log,
        b"index",
        &PartitionReadSettings::SHARD,
        &mut share
    ));
    let mut yields = 0;

    while futures::poll!(carrying.as_mut()).is_pending() {
        yields += 1;
        server_common::yield_to_reactor().await;
    }

    // The index takes its room in the eighth, a block of the tail.
    let tail = CACHE_BYTES / 8 - usize::try_from(LARGE_BLOCK).unwrap();
    assert_eq!(
        read_cache(&remote).take_metrics().carried_bytes,
        tail as u64 + 5
    );
    assert!(
        yields >= tail / REWRITE_YIELD_BYTES - 1,
        "gave way {yields} times"
    );
}
