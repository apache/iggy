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

use super::eviction::{KEEP_NOTHING, confirm, evict};
use super::segment_chain::{PREFIX, tiered_partition};
use super::*;
use crate::iggy_index::IGGY_INDEX_SIZE;
use crate::poll_plan::{
    DiskFault, PollPlan, PollReadResult, PollTier, REMOTE_FAILURE_WAIT_MIN, RemoteFailure,
    SegmentSource,
};
use crate::{
    LIMIT_BLOCKS_MIN, PartitionReadSettings, ReadCache, ReadCacheSettings, RemoteObjects,
    RemoteSegments, SegmentLocation, SegmentUpload, upload_segment,
};
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_common::{IggyTimestamp, PollingStrategy};
use iggy_object_store::{
    KeyLayout, MemoryStore, ObjectMeta, ObjectRange, ObjectStore, ObjectStoreError, PutBody,
    PutOptions, SegmentKey, SegmentObject,
};
use server_common::SegmentStorage;
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::time::{Duration, Instant};

mod stale_local_index;

/// Sealed segments of a partition with [`RECEIVER_OPS`] one-message ops.
const SEALED: [u64; 2] = [0, 2];

const ROOT: &str = "iggy";

pub(super) fn layout() -> KeyLayout {
    KeyLayout::new(ROOT).unwrap()
}

fn object_key(start_offset: u64, object: SegmentObject) -> String {
    layout().segment_key(&SegmentKey {
        prefix: PREFIX,
        start_offset,
        object,
    })
}

async fn replace_bytes(store: &MemoryStore, key: &str, bytes: Vec<u8>) {
    let options = PutOptions {
        metadata: ObjectStore::head(store, key).await.unwrap().metadata,
        ..PutOptions::default()
    };
    store
        .put(key, PutBody::from_bytes(bytes), &options)
        .await
        .unwrap();
}

/// Store the real `.log` and `.index` files; `MemoryStore` computes their CRC32Cs.
pub(super) async fn upload_sealed_objects(store: &MemoryStore, directory: &Path, starts: &[u64]) {
    for &start_offset in starts {
        for object in SegmentObject::ALL {
            let file = directory.join(format!("{start_offset:020}.{}", object.extension()));
            store
                .put(
                    &object_key(start_offset, object),
                    PutBody::from_bytes(std::fs::read(file).unwrap()),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
        }
    }
}

/// Store the `.log` and the `.index` of every sealed segment, as an upload
/// leaves them.
async fn upload(store: &MemoryStore, partition: &IggyPartition<IggyMessageBus>) {
    let directory = partition.partition_dir().unwrap();
    for start_offset in SEALED {
        let upload = SegmentUpload {
            disk_io: partition.disk_io(),
            prefix: PREFIX,
            record: partition.sealed_segment_record(start_offset).unwrap(),
            log_path: format!("{directory}/{start_offset:020}.log"),
            index_path: format!("{directory}/{start_offset:020}.index"),
        };
        Box::pin(upload_segment(store, &layout(), &upload))
            .await
            .unwrap();
    }
}

fn strategies() -> [PollingStrategy; 4] {
    [
        PollingStrategy::offset(0),
        PollingStrategy::offset(1),
        PollingStrategy::offset(3),
        PollingStrategy::timestamp(IggyTimestamp::from(0)),
    ]
}

fn plan(partition: &mut IggyPartition<IggyMessageBus>, strategy: PollingStrategy) -> PollPlan {
    let args = PollingArgs::new(strategy, 10, false);
    partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
}

/// [`polled_all`] with the read settings `settings` for the partition.
pub(super) async fn polled_all_reading(
    partition: &mut IggyPartition<IggyMessageBus>,
    settings: &PartitionReadSettings,
) -> Vec<(Option<u64>, Vec<u8>)> {
    let mut polls = Vec::new();
    for strategy in strategies() {
        let args = PollingArgs::new(strategy, 10, false);
        let result = partition
            .build_poll_plan_reading(
                PollingConsumer::Consumer(1, 0),
                &args,
                false,
                usize::MAX,
                settings.clone(),
            )
            .execute()
            .await;
        polls.push(accepted(partition, result));
    }
    polls
}

fn accepted(
    partition: &mut IggyPartition<IggyMessageBus>,
    result: PollReadResult,
) -> (Option<u64>, Vec<u8>) {
    assert_eq!(result.read_error, None);
    let last_matching_offset = result.last_matching_offset;
    let completion = partition.complete_poll(result).unwrap();
    let bytes = completion
        .fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    (last_matching_offset, bytes)
}

async fn polled(
    partition: &mut IggyPartition<IggyMessageBus>,
    strategy: PollingStrategy,
) -> (Option<u64>, Vec<u8>) {
    let result = plan(partition, strategy).execute().await;
    accepted(partition, result)
}

pub(super) async fn polled_all(
    partition: &mut IggyPartition<IggyMessageBus>,
) -> Vec<(Option<u64>, Vec<u8>)> {
    Box::pin(polled_all_reading(partition, &PartitionReadSettings::SHARD)).await
}

async fn failed(
    partition: &mut IggyPartition<IggyMessageBus>,
    strategy: PollingStrategy,
) -> IggyError {
    let result = plan(partition, strategy).execute().await;
    assert_eq!(result.message_count, 0);
    result.read_error.unwrap()
}

/// A tiered partition whose sealed segments are uploaded, with what every
/// poll returned while they were all local.
async fn uploaded_partition() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<MemoryStore>,
    Vec<(Option<u64>, Vec<u8>)>,
) {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let local = Box::pin(polled_all(&mut partition)).await;
    assert_eq!(local[0].0, Some(RECEIVER_OPS - 1));
    let store = Rc::new(MemoryStore::new());
    upload(&store, &partition).await;
    confirm(&mut partition, &SEALED);
    (directory, partition, store, local)
}

pub(super) fn attach<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    objects: Rc<dyn RemoteObjects>,
) {
    partition.set_remote_segments(Rc::new(RemoteSegments::new(objects, layout())));
}

fn cache_settings() -> ReadCacheSettings {
    ReadCacheSettings {
        cache_bytes: 1024 * 1024,
        block_bytes: 4096,
        read_ahead: 0,
        read_ahead_fetches: 4,
        read_ahead_fetch_bytes: 1024 * 1024,
    }
}

/// Like [`attach`], with a cache of the blocks of the `.log` objects that
/// polls read, and no readahead.
fn attach_cached(partition: &mut IggyPartition<IggyMessageBus>, objects: Rc<dyn RemoteObjects>) {
    let cache = ReadCache::new(cache_settings());
    let remote = RemoteSegments::new(Rc::clone(&objects), layout()).with_cache(objects, &cache);
    partition.set_remote_segments(Rc::new(remote));
}

async fn evict_sealed(partition: &mut IggyPartition<IggyMessageBus>, directory: &Path) {
    Box::pin(evict(partition, u64::MAX, KEEP_NOTHING)).await;
    for start_offset in SEALED {
        assert!(!directory.join(format!("{start_offset:020}.log")).exists());
    }
    assert_eq!(
        partition
            .log
            .segments()
            .iter()
            .filter(|segment| segment.location == SegmentLocation::Remote)
            .count(),
        SEALED.len()
    );
}

fn index_path(directory: &Path, start_offset: u64) -> std::path::PathBuf {
    directory.join(format!("{start_offset:020}.index"))
}

#[compio::test]
async fn given_evicted_segments_when_polling_across_them_should_return_the_bytes_of_a_local_partition()
 {
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;

    assert_eq!(Box::pin(polled_all(&mut partition)).await, local);
}

/// A store that counts the GETs that reach it.
struct Counted {
    store: Rc<MemoryStore>,
    gets: Cell<usize>,
}

impl RemoteObjects for Counted {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        self.gets.set(self.gets.get() + 1);
        ObjectStore::get_range(&*self.store, key, range).boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        ObjectStore::head(&*self.store, key).boxed_local()
    }
}

/// Every poll of [`strategies`] with `settings`, and the GETs they sent.
async fn fetched(
    partition: &mut IggyPartition<IggyMessageBus>,
    counted: &Counted,
    settings: &PartitionReadSettings,
) -> (Vec<(Option<u64>, Vec<u8>)>, usize) {
    let before = counted.gets.get();
    let polled = Box::pin(polled_all_reading(partition, settings)).await;
    (polled, counted.gets.get() - before)
}

/// The plan carries the partition's read settings to its reads: through the
/// shard's cache a second pass asks the store nothing, a limit below eight
/// blocks keeps nothing and asks it each time, and the partition that leaves
/// the shard leaves nothing in the cache.
#[compio::test]
async fn given_evicted_segments_polled_with_each_limit_when_polling_twice_should_keep_within_it() {
    const BLOCK_BYTES: u64 = 4096;
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    let counted = Rc::new(Counted {
        store,
        gets: Cell::new(0),
    });
    let cache = ReadCache::new(ReadCacheSettings {
        cache_bytes: 64 * 1024 * 1024,
        block_bytes: BLOCK_BYTES,
        read_ahead: 0,
        read_ahead_fetches: 4,
        read_ahead_fetch_bytes: 32 * 1024 * 1024,
    });
    partition.set_remote_segments(Rc::new(
        RemoteSegments::new(Rc::clone(&counted) as _, layout())
            .with_cache(Rc::clone(&counted) as _, &cache),
    ));
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let under = PartitionReadSettings {
        limit: Some(usize::try_from((LIMIT_BLOCKS_MIN - 1) * BLOCK_BYTES).unwrap()),
        read_ahead: None,
        left: None,
        deadline: None,
    };
    let shard = PartitionReadSettings::SHARD;

    let (cold, cold_gets) = Box::pin(fetched(&mut partition, &counted, &shard)).await;
    let (warm, warm_gets) = Box::pin(fetched(&mut partition, &counted, &shard)).await;
    assert!(cache.take_metrics().cached_bytes > 0);
    let (limited, limited_gets) = Box::pin(fetched(&mut partition, &counted, &under)).await;
    assert_eq!(
        cache.take_metrics().cached_bytes,
        0,
        "the limit evicted what it held"
    );
    let (again, again_gets) = Box::pin(fetched(&mut partition, &counted, &under)).await;

    assert_eq!([&cold, &warm, &limited, &again], [&local; 4]);
    assert!(cold_gets > 0);
    assert_eq!(warm_gets, 0, "a second pass reads the cache");
    assert!(limited_gets > 0 && again_gets == limited_gets);
    Box::pin(fetched(&mut partition, &counted, &shard)).await;
    assert!(cache.take_metrics().cached_bytes > 0);
    partition.forget_reads();
    assert_eq!(cache.take_metrics().cached_bytes, 0);
}

/// An evicted partition that reads through a shard cache of 64 MiB, the
/// cache, and what every poll returned while its segments were local.
async fn cached_partition() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<ReadCache>,
    Vec<(Option<u64>, Vec<u8>)>,
) {
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    let cache = ReadCache::new(ReadCacheSettings {
        cache_bytes: 64 * 1024 * 1024,
        block_bytes: 4096,
        read_ahead: 0,
        read_ahead_fetches: 4,
        read_ahead_fetch_bytes: 1024 * 1024,
    });
    partition.set_remote_segments(Rc::new(
        RemoteSegments::new(Rc::clone(&store) as _, layout()).with_cache(store as _, &cache),
    ));
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    (directory, partition, cache, local)
}

fn plan_reading(
    partition: &mut IggyPartition<IggyMessageBus>,
    settings: PartitionReadSettings,
) -> PollPlan {
    let args = PollingArgs::new(PollingStrategy::offset(0), 10, false);
    partition.build_poll_plan_reading(
        PollingConsumer::Consumer(1, 0),
        &args,
        false,
        usize::MAX,
        settings,
    )
}

#[compio::test]
async fn given_a_plan_built_before_a_smaller_limit_when_it_reads_after_should_read_with_the_smaller_limit()
 {
    let (_directory, mut partition, cache, local) = Box::pin(cached_partition()).await;
    let keeps_nothing = PartitionReadSettings {
        limit: Some(0),
        read_ahead: None,
        left: None,
        deadline: None,
    };
    let older = plan_reading(&mut partition, PartitionReadSettings::SHARD);
    let newer = plan_reading(&mut partition, keeps_nothing);

    let newer = newer.execute().await;
    let older = older.execute().await;

    assert_eq!(accepted(&mut partition, newer), local[0]);
    assert_eq!(accepted(&mut partition, older), local[0]);
    assert_eq!(
        cache.take_metrics().cached_bytes,
        0,
        "the older plan put back no limit"
    );
}

#[compio::test]
async fn given_a_plan_that_reads_no_store_when_handed_read_settings_should_not_load_them() {
    let (directory, mut partition, store, _) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store);
    let loaded = Cell::new(0);
    let load = || {
        loaded.set(loaded.get() + 1);
        PartitionReadSettings::SHARD
    };

    plan(&mut partition, PollingStrategy::offset(0)).read_store_with(load);
    assert_eq!(loaded.get(), 0, "a local poll loads nothing");
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    plan(&mut partition, PollingStrategy::offset(0)).read_store_with(load);
    assert_eq!(loaded.get(), 1, "a poll of the store loads them");
}

#[compio::test]
async fn given_a_plan_of_a_partition_that_left_the_shard_when_it_reads_should_keep_nothing_in_the_cache()
 {
    let (_directory, mut partition, cache, _local) = Box::pin(cached_partition()).await;
    let detached = plan_reading(&mut partition, PartitionReadSettings::SHARD);
    partition.forget_reads();

    let result = detached.execute().await;

    assert_eq!(result.message_count, 0);
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    assert_eq!(cache.take_metrics().cached_bytes, 0);
}

#[compio::test]
async fn given_evicted_segments_without_a_local_index_when_polling_should_fetch_the_index_object() {
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store.clone());
    // Either batch is a usable sparse anchor. A query below the first
    // indexed offset starts at byte zero.
    let mut uploaded = Vec::new();
    for start in SEALED {
        let key = object_key(start, SegmentObject::Log);
        let size = partition.sealed_segment_record(start).unwrap().size;
        let log = ObjectStore::get_range(&*store, &key, 0..size)
            .await
            .unwrap();
        let second_at = BatchHeader::decode(&log.bytes).unwrap().total_size();
        let second = BatchHeader::decode(&log.bytes[second_at..]).unwrap();
        let sparse: Vec<u8> = [second.base_offset, second.base_timestamp, second_at as u64]
            .into_iter()
            .flat_map(u64::to_le_bytes)
            .collect();
        replace_bytes(
            &store,
            &object_key(start, SegmentObject::Index),
            sparse.clone(),
        )
        .await;
        uploaded.push(sparse);
    }
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    for start_offset in SEALED {
        std::fs::remove_file(index_path(directory.path(), start_offset)).unwrap();
    }

    assert_eq!(Box::pin(polled_all(&mut partition)).await, local);
    // Only a poll's starting segment needs its index, and every sealed
    // segment started one of the polls.
    for (start_offset, index) in SEALED.into_iter().zip(uploaded) {
        assert_eq!(
            std::fs::read(index_path(directory.path(), start_offset)).unwrap(),
            index
        );
    }
    let staged = std::fs::read_dir(directory.path())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".staging"))
        .count();
    assert_eq!(staged, 0);
}

#[compio::test]
async fn given_a_corrupt_index_object_when_polling_should_refuse_it_and_write_nothing() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let index = std::fs::read(index_path(directory.path(), 0)).unwrap();
    let log_size = partition.log.segments()[0].size.as_bytes_u64();
    std::fs::remove_file(index_path(directory.path(), 0)).unwrap();

    let mut past_the_segment = index.clone();
    let last_position = past_the_segment.len() - 8;
    past_the_segment[last_position..].copy_from_slice(&log_size.to_le_bytes());
    let mut before_the_segment = index.clone();
    before_the_segment.extend_from_slice(&index[..IGGY_INDEX_SIZE]);
    before_the_segment.extend_from_slice(&[0; IGGY_INDEX_SIZE]);
    let torn = index[..index.len() - 1].to_vec();
    for corrupt in [past_the_segment, before_the_segment, torn] {
        replace_bytes(&store, &object_key(0, SegmentObject::Index), corrupt).await;
        forget_failures(&partition);
        assert_eq!(
            Box::pin(failed(&mut partition, PollingStrategy::offset(0))).await,
            IggyError::TieredReadFailed
        );
        assert!(!index_path(directory.path(), 0).exists());
    }

    // The segment after it has its own index, so it still reads.
    let (last, _) = Box::pin(polled(&mut partition, PollingStrategy::offset(2))).await;
    assert_eq!(last, Some(RECEIVER_OPS - 1));
}

/// The descriptors a plan's segments cache. A walk keeps none for the segments
/// it only passes through, so without them it opens every segment by path.
fn forget_descriptors(plan: &PollPlan) {
    let PollTier::Disk { disk, .. } = &plan.tier else {
        panic!("the poll reads from disk");
    };
    for segment in &disk.segments {
        segment.read_state.fd.borrow_mut().take();
    }
}

#[compio::test]
async fn given_a_segment_evicted_after_planning_when_a_cold_walk_reaches_it_should_read_it_remotely()
 {
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store);
    // Only the first sealed segment is remote when the polls are planned.
    let first_end = partition.sealed_segment_record(0).unwrap().end_offset;
    Box::pin(evict(&mut partition, first_end, KEEP_NOTHING)).await;
    assert!(
        directory
            .path()
            .join(format!("{:020}.log", SEALED[1]))
            .exists()
    );
    let from_the_first = [0, 1, 3].map(|poll| (strategies()[poll], &local[poll]));
    let planned = from_the_first.map(|(strategy, _)| plan(&mut partition, strategy));
    for plan in &planned {
        assert!(plan.reads_remote());
        forget_descriptors(plan);
    }
    Box::pin(evict_sealed(&mut partition, directory.path())).await;

    for (plan, (_, local)) in planned.into_iter().zip(from_the_first) {
        let result = plan.execute().await;
        assert_eq!(&accepted(&mut partition, result), local);
    }
}

#[compio::test]
async fn given_a_segment_evicted_after_planning_when_a_warm_walk_reaches_it_should_ask_for_a_retry()
{
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let local = Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await;
    let outage = Rc::new(Outage::default());
    upload(&outage.store, &partition).await;
    confirm(&mut partition, &SEALED);
    attach(&mut partition, outage.clone());
    let warm = plan(&mut partition, PollingStrategy::offset(0));
    assert!(!warm.reads_remote());
    forget_descriptors(&warm);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;

    let before = outage.gets.get();
    // The owner admitted the poll without a place among the cold ones, so it
    // may not wait on the store.
    let result = warm.execute().await;
    assert_eq!(outage.gets.get(), before, "a warm poll reached the store");
    assert_eq!(result.message_count, 0);
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));

    // Its retry is planned against the remote segments, and admitted as cold.
    let retry = plan(&mut partition, PollingStrategy::offset(0));
    assert!(retry.reads_remote());
    let result = retry.execute().await;
    assert_eq!(accepted(&mut partition, result), local);
}

#[compio::test]
async fn given_a_damaged_object_when_polling_without_checksum_validation_should_refuse_its_batch() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let key = object_key(0, SegmentObject::Log);
    let mut log = ObjectStore::get_range(&*store, &key, 0..u64::MAX)
        .await
        .unwrap()
        .bytes
        .to_vec();
    let last = log.len() - 1;
    log[last] ^= 0xff;
    replace_bytes(&store, &key, log).await;

    // The plan was built with validation off, which a local segment honors.
    let result = plan(&mut partition, PollingStrategy::offset(0))
        .execute()
        .await;
    assert!(result.truncated);
    assert_eq!(result.last_matching_offset, Some(0));
}

/// The store returned damaged bytes of the right length once, and whole ones
/// since.
#[compio::test]
async fn given_a_damaged_block_in_the_read_cache_when_the_object_is_whole_again_should_fetch_it_again()
 {
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    attach_cached(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let key = object_key(0, SegmentObject::Log);
    let whole = ObjectStore::get_range(&*store, &key, 0..u64::MAX)
        .await
        .unwrap()
        .bytes
        .to_vec();
    let mut damaged = whole.clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 0xff;
    replace_bytes(&store, &key, damaged).await;
    let result = plan(&mut partition, PollingStrategy::offset(0))
        .execute()
        .await;
    assert!(result.truncated);

    replace_bytes(&store, &key, whole).await;

    assert_eq!(
        Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await,
        local[0]
    );
}

#[compio::test]
async fn given_remote_segments_without_a_store_when_polling_should_ask_for_a_retry() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    partition.clear_remote_segments();

    assert_eq!(
        Box::pin(failed(&mut partition, PollingStrategy::offset(0))).await,
        IggyError::TransientNotAccepted
    );
}

type StoreFailure = fn(&str) -> ObjectStoreError;

/// A store that answers every read with one error.
struct Failing(StoreFailure);

impl RemoteObjects for Failing {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        _range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move { Err((self.0)(key)) }.boxed_local()
    }
}

#[compio::test]
async fn given_a_failing_store_when_polling_should_map_the_error_to_its_class() {
    let cases: [(StoreFailure, IggyError); 8] = [
        (
            |_| ObjectStoreError::Throttled("slow down".to_owned()),
            IggyError::TransientNotAccepted,
        ),
        (
            |_| ObjectStoreError::Unavailable("503".to_owned()),
            IggyError::TransientNotAccepted,
        ),
        (
            |_| ObjectStoreError::Transport("reset".to_owned()),
            IggyError::TransientNotAccepted,
        ),
        (
            |key| ObjectStoreError::NotFound {
                key: key.to_owned(),
            },
            IggyError::TieredReadFailed,
        ),
        (
            |_| ObjectStoreError::Auth("denied".to_owned()),
            IggyError::TieredReadFailed,
        ),
        (
            |_| ObjectStoreError::BucketNotFound("iggy".to_owned()),
            IggyError::TieredReadFailed,
        ),
        (
            |key| ObjectStoreError::Archived {
                key: key.to_owned(),
            },
            IggyError::TieredReadFailed,
        ),
        (
            |_| ObjectStoreError::Malformed("xml".to_owned()),
            IggyError::TieredReadFailed,
        ),
    ];
    for (error, expected) in cases {
        let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
        attach(&mut partition, store);
        Box::pin(evict_sealed(&mut partition, directory.path())).await;
        attach(&mut partition, Rc::new(Failing(error)));

        // Only a failure for good is shown to a poll whose reply has no status.
        let result = plan(&mut partition, PollingStrategy::offset(0))
            .execute()
            .await;
        assert_eq!(
            result.permanent_read_failure(),
            (expected == IggyError::TieredReadFailed).then_some(IggyError::TieredReadFailed)
        );
        forget_failures(&partition);

        assert_eq!(
            Box::pin(failed(&mut partition, PollingStrategy::offset(0))).await,
            expected
        );
    }
}

/// The result of a poll whose read the store failed for good.
async fn read_failed_for_good(partition: &mut IggyPartition<IggyMessageBus>) -> PollReadResult {
    forget_failures(partition);
    let result = plan(partition, PollingStrategy::offset(0)).execute().await;
    assert_eq!(
        result.permanent_read_failure(),
        Some(IggyError::TieredReadFailed)
    );
    result
}

#[compio::test]
async fn given_a_read_the_store_failed_for_good_when_completing_should_check_its_history_first() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    attach(
        &mut partition,
        Rc::new(Failing(|key| ObjectStoreError::NotFound {
            key: key.to_owned(),
        })),
    );
    // The history the read captured is still served, so its failure stands.
    let current = Box::pin(read_failed_for_good(&mut partition)).await;
    assert_eq!(
        partition.complete_poll(current).err(),
        Some(IggyError::TieredReadFailed)
    );

    // A read of a history that was replaced meanwhile says nothing about the
    // one served now, whose objects may all be there.
    let obsolete = Box::pin(read_failed_for_good(&mut partition)).await;
    partition.invalidate_poll_history();
    assert_eq!(
        partition.complete_poll(obsolete).err(),
        Some(IggyError::TransientNotAccepted)
    );
}

fn forget_failures(partition: &IggyPartition<IggyMessageBus>) {
    for state in partition.log.sealed_read_state() {
        state.remote_failure.set(None);
    }
}

/// A [`MemoryStore`] that counts its reads, fails them all while `failure` is
/// set, never answers a read of a key in `stalled`, and answers a read of the
/// key in `slow` only after its delay.
#[derive(Default)]
struct Outage {
    store: MemoryStore,
    gets: Cell<usize>,
    failure: Cell<Option<StoreFailure>>,
    stalled: RefCell<Vec<String>>,
    slow: RefCell<Option<(String, Duration)>>,
}

impl RemoteObjects for Outage {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        self.gets.set(self.gets.get() + 1);
        async move {
            if self.stalled.borrow().iter().any(|stalled| stalled == key) {
                futures::future::pending::<()>().await;
            }
            let delay = self
                .slow
                .borrow()
                .as_ref()
                .and_then(|(slow, delay)| (slow == key).then_some(*delay));
            if let Some(delay) = delay {
                compio::time::sleep(delay).await;
            }
            match self.failure.get() {
                Some(failure) => Err(failure(key)),
                None => ObjectStore::get_range(&self.store, key, range).await,
            }
        }
        .boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        ObjectStore::head(&self.store, key).boxed_local()
    }
}

/// A tiered partition whose sealed segments are evicted to a store that can
/// be told to fail or stall.
async fn partition_on_outage() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<Outage>,
    Vec<(Option<u64>, Vec<u8>)>,
) {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let local = Box::pin(polled_all(&mut partition)).await;
    let outage = Rc::new(Outage::default());
    upload(&outage.store, &partition).await;
    confirm(&mut partition, &SEALED);
    attach(&mut partition, outage.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    outage.gets.set(0);
    (directory, partition, outage, local)
}

#[compio::test]
async fn given_a_store_outage_when_clients_retry_should_answer_at_once_without_asking_the_store() {
    let (_directory, mut partition, outage, local) = Box::pin(partition_on_outage()).await;
    outage
        .failure
        .set(Some(|_| ObjectStoreError::Unavailable("503".to_owned())));

    for _retry in 0..5 {
        assert_eq!(
            Box::pin(failed(&mut partition, PollingStrategy::offset(0))).await,
            IggyError::TransientNotAccepted
        );
    }
    assert_eq!(outage.gets.get(), 1, "the retries reached the store");

    // The store is asked again once the failure is forgotten, and a read that
    // works clears it.
    compio::time::sleep(crate::poll_plan::REMOTE_FAILURE_BACKOFF_MIN * 2).await;
    assert_eq!(
        Box::pin(failed(&mut partition, PollingStrategy::offset(0))).await,
        IggyError::TransientNotAccepted
    );
    assert_eq!(outage.gets.get(), 2);
    let remembered = partition.log.sealed_read_state()[0]
        .remote_failure
        .get()
        .unwrap();
    assert_eq!(remembered.failures, 2);
    outage.failure.set(None);
    compio::time::sleep(crate::poll_plan::REMOTE_FAILURE_BACKOFF_MIN * 4).await;
    assert_eq!(
        Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await,
        local[0]
    );
    assert!(
        partition.log.sealed_read_state()[0]
            .remote_failure
            .get()
            .is_none()
    );
}

#[compio::test]
async fn given_bytes_in_the_read_cache_when_a_failure_of_the_store_is_remembered_should_serve_them_without_asking_it()
 {
    let (_directory, mut partition, outage, local) = Box::pin(partition_on_outage()).await;
    attach_cached(&mut partition, outage.clone());
    assert_eq!(
        Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await,
        local[0]
    );
    let gets = outage.gets.get();
    outage
        .failure
        .set(Some(|_| ObjectStoreError::Unavailable("503".to_owned())));
    // What a failed read of other bytes of the segments leaves behind.
    for state in partition.log.sealed_read_state() {
        state.remote_failure.set(Some(RemoteFailure {
            store: crate::remote_segments::RemoteStoreKind::Primary,
            fault: DiskFault::Retryable,
            failures: 1,
            until: Instant::now() + Duration::from_secs(60),
        }));
    }

    assert_eq!(
        Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await,
        local[0]
    );
    assert_eq!(outage.gets.get(), gets);
}

#[compio::test]
async fn given_a_full_read_budget_when_the_poll_deadline_passes_should_return_only_cache_hits() {
    let (_directory, mut partition, outage, local) = Box::pin(partition_on_outage()).await;
    let cache = ReadCache::with_demand_limit(cache_settings(), 1);
    let remote = Rc::new(RemoteSegments::new(outage.clone(), layout()).with_cache(outage, &cache));
    partition.set_remote_segments(Rc::clone(&remote));
    assert_eq!(
        Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await,
        local[0]
    );
    let second = plan(&mut partition, PollingStrategy::offset(SEALED[1]));
    let PollTier::Disk { disk, .. } = &second.tier else {
        panic!("expected an evicted segment");
    };
    let SegmentSource::Remote(range) = &disk.segments[0].source else {
        panic!("expected a remote log");
    };
    remote.forget_cached(range, 0, 1);
    let mut pending = Box::pin(remote.read(range, 0, 1, None, None, &PartitionReadSettings::SHARD));
    assert!(futures::poll!(pending.as_mut()).is_pending());
    assert!(cache.take_metrics().block_bytes_in_flight > 0);

    let result = plan(&mut partition, PollingStrategy::offset(0))
        .with_deadline(Instant::now())
        .execute()
        .now_or_never()
        .expect("a complete cache hit must not wait behind the outstanding fetch");
    assert!(result.truncated);
    let (last, bytes) = accepted(&mut partition, result);
    assert_eq!(last, Some(SEALED[1] - 1));
    assert!(local[0].1.starts_with(&bytes));
    assert_eq!(cache.take_metrics().block_misses, 0);
    pending.await.unwrap();
    assert_eq!(cache.take_metrics().block_bytes_in_flight, 0);
}

#[compio::test]
async fn given_a_stalled_store_when_the_deadline_passes_should_return_what_the_poll_has() {
    let (_directory, mut partition, outage, local) = Box::pin(partition_on_outage()).await;
    let deadline = || Instant::now() + Duration::from_millis(50);

    // The second remote segment never answers, so the poll keeps the first.
    outage
        .stalled
        .borrow_mut()
        .push(object_key(2, SegmentObject::Log));
    let started = Instant::now();
    let result = plan(&mut partition, PollingStrategy::offset(0))
        .with_deadline(deadline())
        .execute()
        .await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(result.truncated);
    let (last, bytes) = accepted(&mut partition, result);
    assert_eq!(last, Some(1));
    assert!(local[0].1.starts_with(&bytes));

    // With nothing to return, the poll asks for a retry.
    forget_failures(&partition);
    let result = plan(&mut partition, PollingStrategy::offset(2))
        .with_deadline(deadline())
        .execute()
        .await;
    assert_eq!(result.message_count, 0);
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));

    // A deadline that is already past is no failure of the store.
    forget_failures(&partition);
    let gets = outage.gets.get();
    let result = plan(&mut partition, PollingStrategy::offset(2))
        .with_deadline(Instant::now())
        .execute()
        .await;
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    assert_eq!(outage.gets.get(), gets);
    assert!(
        partition.log.sealed_read_state()[1]
            .remote_failure
            .get()
            .is_none()
    );
}

/// How long the store of the deadline tests takes to answer a read of a
/// `.log` object: longer than a poll that starts its wait late has left.
const SLOW_LOG: Duration = Duration::from_millis(100);

#[compio::test]
async fn given_a_store_wait_that_starts_just_before_the_deadline_when_the_next_poll_reads_should_ask_the_store()
 {
    let (_directory, mut partition, outage, local) = Box::pin(partition_on_outage()).await;
    *outage.slow.borrow_mut() = Some((object_key(SEALED[1], SegmentObject::Log), SLOW_LOG));
    let late = plan(&mut partition, PollingStrategy::offset(3))
        .with_deadline(Instant::now() + Duration::from_millis(5))
        .execute()
        .await;
    assert_eq!(late.read_error, Some(IggyError::TransientNotAccepted));
    assert!(
        partition.log.sealed_read_state()[1]
            .remote_failure
            .get()
            .is_none(),
        "a store without the time to answer has not failed"
    );

    let gets = outage.gets.get();
    assert_eq!(
        Box::pin(polled(&mut partition, PollingStrategy::offset(3))).await,
        local[2]
    );
    assert_eq!(outage.gets.get(), gets + 1);
}

#[compio::test]
async fn given_a_stalled_store_when_the_deadline_ends_a_long_wait_should_remember_the_failure() {
    let (_directory, mut partition, outage, _local) = Box::pin(partition_on_outage()).await;
    outage
        .stalled
        .borrow_mut()
        .push(object_key(SEALED[1], SegmentObject::Log));
    let deadline = || Instant::now() + REMOTE_FAILURE_WAIT_MIN + Duration::from_millis(100);
    let stalled = plan(&mut partition, PollingStrategy::offset(3))
        .with_deadline(deadline())
        .execute()
        .await;
    assert_eq!(stalled.read_error, Some(IggyError::TransientNotAccepted));
    assert!(
        partition.log.sealed_read_state()[1]
            .remote_failure
            .get()
            .is_some()
    );

    // The retries of clients reply at once while the store hangs.
    let gets = outage.gets.get();
    let started = Instant::now();
    let retried = plan(&mut partition, PollingStrategy::offset(3))
        .with_deadline(deadline())
        .execute()
        .await;
    assert_eq!(retried.read_error, Some(IggyError::TransientNotAccepted));
    assert!(started.elapsed() < REMOTE_FAILURE_WAIT_MIN);
    assert_eq!(outage.gets.get(), gets);
}

/// How long the store of [`partition_with_a_slow_index`] takes to answer a
/// read of the index, several times what a poll waits there.
const SLOW_INDEX: Duration = Duration::from_millis(600);

/// [`partition_on_outage`] whose first segment has no local index, on a store
/// that takes [`SLOW_INDEX`] to answer a read of its `.index` object.
async fn partition_with_a_slow_index() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<Outage>,
    Vec<(Option<u64>, Vec<u8>)>,
) {
    let (directory, partition, outage, local) = Box::pin(partition_on_outage()).await;
    std::fs::remove_file(index_path(directory.path(), 0)).unwrap();
    *outage.slow.borrow_mut() = Some((object_key(0, SegmentObject::Index), SLOW_INDEX));
    (directory, partition, outage, local)
}

/// A poll of the first segment that waits on the store for a fraction of
/// [`SLOW_INDEX`].
async fn polled_briefly(partition: &mut IggyPartition<IggyMessageBus>) -> PollReadResult {
    plan(partition, PollingStrategy::offset(0))
        .with_deadline(Instant::now() + SLOW_INDEX / 12)
        .execute()
        .await
}

#[compio::test]
async fn given_an_index_slower_than_a_poll_when_polls_retry_should_join_one_fetch_until_it_lands() {
    let (directory, mut partition, outage, local) = Box::pin(partition_with_a_slow_index()).await;

    // No single poll waits long enough for the index, and none of them asks
    // the store for it again.
    for _retry in 0..3 {
        let result = polled_briefly(&mut partition).await;
        assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
        assert_eq!(outage.gets.get(), 1);
    }
    assert!(
        partition.log.sealed_read_state()[0]
            .remote_failure
            .get()
            .is_none(),
        "a deadline that ends the wait for a running fetch is no failure of the store"
    );

    compio::time::sleep(SLOW_INDEX).await;
    assert!(index_path(directory.path(), 0).exists());
    assert_eq!(outage.gets.get(), 1);
    let result = polled_briefly(&mut partition).await;
    assert_eq!(accepted(&mut partition, result), local[0]);
}

#[compio::test]
async fn given_a_running_index_fetch_when_the_read_state_is_wiped_should_cancel_it() {
    let (directory, mut partition, outage, _local) = Box::pin(partition_with_a_slow_index()).await;
    let result = polled_briefly(&mut partition).await;
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    assert_eq!(outage.gets.get(), 1);

    // An install or a converge recreates the segment files.
    partition.invalidate_poll_history();
    partition.log.invalidate_sealed_read_state();

    compio::time::sleep(SLOW_INDEX * 2).await;
    assert!(!index_path(directory.path(), 0).exists());
}

#[compio::test]
async fn given_an_index_fetch_that_fails_when_a_poll_waits_for_it_should_remember_the_failure() {
    let (directory, mut partition, outage, local) = Box::pin(partition_with_a_slow_index()).await;
    outage.slow.borrow_mut().take();
    outage
        .failure
        .set(Some(|_| ObjectStoreError::Unavailable("503".to_owned())));

    for _retry in 0..3 {
        let result = polled_briefly(&mut partition).await;
        assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    }
    assert_eq!(outage.gets.get(), 1, "the retries reached the store");

    // The fetch that failed is over, so the next poll starts another.
    outage.failure.set(None);
    forget_failures(&partition);
    let result = plan(&mut partition, PollingStrategy::offset(0))
        .execute()
        .await;
    assert_eq!(accepted(&mut partition, result), local[0]);
    assert!(index_path(directory.path(), 0).exists());
}

#[compio::test]
async fn given_a_plan_when_asked_whether_it_reads_remote_should_follow_its_segments() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    assert!(!plan(&mut partition, PollingStrategy::offset(0)).reads_remote());
    attach(&mut partition, store);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;

    assert!(plan(&mut partition, PollingStrategy::offset(0)).reads_remote());
    assert!(plan(&mut partition, PollingStrategy::offset(3)).reads_remote());
    // The active segment is local, and a poll of it names nothing else.
    assert!(!plan(&mut partition, PollingStrategy::offset(4)).reads_remote());
}

fn planned_segments(plan: &PollPlan) -> (Vec<u64>, bool) {
    let PollTier::Disk { disk, .. } = &plan.tier else {
        panic!("the poll reads from disk");
    };
    (
        disk.segments
            .iter()
            .map(|segment| segment.start_offset)
            .collect(),
        disk.cut,
    )
}

#[compio::test]
async fn given_a_poll_that_later_segments_cover_when_planning_should_stop_the_snapshot_there() {
    let (_directory, mut partition, _store, local) = Box::pin(uploaded_partition()).await;
    let consumer = PollingConsumer::Consumer(1, 0);
    let batch_len = build_segment_record(partition.namespace(), 0).len();
    let mut plan_within = |count, byte_budget| {
        let args = PollingArgs::new(PollingStrategy::offset(0), count, false);
        partition.build_poll_plan_within(consumer, &args, false, byte_budget)
    };

    // The starting segment counts toward nothing, so two messages need the
    // segment after it and no more.
    let by_count = plan_within(2, usize::MAX);
    assert_eq!(planned_segments(&by_count), (vec![0, 2], true));
    let by_bytes = plan_within(10, batch_len);
    assert_eq!(planned_segments(&by_bytes), (vec![0, 2], true));
    let whole = plan_within(10, usize::MAX);
    assert_eq!(planned_segments(&whole), (vec![0, 2, 4], false));
    let args = PollingArgs::new(PollingStrategy::offset(0), 10, false);
    let deferred =
        partition.build_poll_plan_with_limits(consumer, &args, false, usize::MAX, batch_len);
    assert_eq!(planned_segments(&deferred), planned_segments(&whole));

    // A snapshot that stops early still serves a prefix of the same bytes,
    // and never claims the partition ends there.
    let result = by_bytes.execute().await;
    assert!(result.truncated);
    let (last, bytes) = accepted(&mut partition, result);
    assert_eq!(last, Some(3));
    assert!(local[0].1.starts_with(&bytes));
}

/// The header of the batch at `position` of segment 0's object.
async fn stored_batch(store: &MemoryStore, position: u64) -> BatchHeader {
    let log = ObjectStore::get_range(store, &object_key(0, SegmentObject::Log), 0..u64::MAX)
        .await
        .unwrap()
        .bytes;
    BatchHeader::decode(&log[usize::try_from(position).unwrap()..]).unwrap()
}

#[compio::test]
async fn given_a_bound_index_starting_at_the_second_batch_when_polling_the_first_should_read_from_zero()
 {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    let first = stored_batch(&store, 0).await;
    let second = stored_batch(&store, first.batch_length).await;
    let entry = IggyIndex::new(
        second.base_offset,
        second.base_timestamp,
        first.batch_length,
    );
    let hint = IggyIndexCache::serialize(&entry).repeat(3);
    replace_bytes(&store, &object_key(0, SegmentObject::Index), hint.clone()).await;
    let expected = ObjectStore::get_range(&*store, &object_key(0, SegmentObject::Log), 0..u64::MAX)
        .await
        .unwrap()
        .bytes;
    attach(&mut partition, store);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let path = index_path(directory.path(), 0);
    std::fs::remove_file(&path).unwrap();
    partition.log.storages_mut()[0] = SegmentStorage::without_messages(None);
    partition.invalidate_segment_reads();
    partition
        .log
        .journal()
        .inner
        .release_ring_bodies(usize::MAX, None);

    let args = PollingArgs::new(PollingStrategy::offset(0), 2, false);
    let plan = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
    let result = plan.execute().await;
    let (last, bytes) = accepted(&mut partition, result);
    assert_eq!(last, Some(1));
    assert_eq!(bytes.as_slice(), expected.as_ref());
    assert_eq!(std::fs::read(path).unwrap(), hint);
}

#[compio::test]
async fn given_a_legacy_index_that_names_a_later_batch_when_polling_cold_should_rebuild_it_from_the_log()
 {
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let first = stored_batch(&store, 0).await;
    let entry = IggyIndex::new(first.base_offset, first.base_timestamp, 0);
    let stale = IggyIndex {
        position: first.batch_length,
        ..entry
    };
    assert_eq!(stored_batch(&store, stale.position).await.base_offset, 1);
    store
        .put(
            &object_key(0, SegmentObject::Index),
            PutBody::from_bytes(IggyIndexCache::serialize(&stale)),
            &PutOptions::default(),
        )
        .await
        .unwrap();

    let path = index_path(directory.path(), 0);
    std::fs::remove_file(&path).unwrap();
    partition.log.storages_mut()[0] = SegmentStorage::without_messages(None);
    partition.log.invalidate_sealed_read_state();

    assert_eq!(
        Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await,
        local[0]
    );
    let rebuilt = IggyIndexReader::new(path.to_str().unwrap()).await.unwrap();
    assert_eq!(rebuilt.load_first().await.unwrap(), Some(entry));
}

#[compio::test]
async fn given_an_index_entry_that_names_a_later_batch_when_polling_should_refuse_it() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let first = stored_batch(&store, 0).await;
    let second_position = first.total_size() as u64;
    let second = stored_batch(&store, second_position).await;
    assert_eq!((first.base_offset, second.base_offset), (0, 1));

    // Each entry stays inside the segment and none steps back, which is all
    // a fetch can check, and each one starts the walk at the second batch for
    // a poll that the first batch answers.
    let wrong_offset = [first.base_offset, first.base_timestamp, second_position];
    let wrong_timestamp = [second.base_offset, 0, second_position];
    let polls = [
        (wrong_offset, PollingStrategy::offset(0)),
        (
            wrong_timestamp,
            PollingStrategy::timestamp(IggyTimestamp::from(first.base_timestamp)),
        ),
    ];
    for (entry, strategy) in polls {
        std::fs::remove_file(index_path(directory.path(), 0)).unwrap();
        partition.log.invalidate_sealed_read_state();
        let index = entry.into_iter().flat_map(u64::to_le_bytes).collect();
        replace_bytes(&store, &object_key(0, SegmentObject::Index), index).await;

        // The second poll resolves the entry from the index the first kept.
        for _ in 0..2 {
            assert_eq!(
                Box::pin(failed(&mut partition, strategy)).await,
                IggyError::CannotReadMessage
            );
        }
    }
}

/// Pause one ranged GET after the reader has already observed the object's metadata.
struct Gated {
    store: Rc<MemoryStore>,
    key: String,
    skip_first_range: bool,
    gate: RefCell<Option<oneshot::Receiver<()>>>,
    waiting: Cell<bool>,
}

impl RemoteObjects for Gated {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move {
            let gate = self
                .gate
                .borrow_mut()
                .take_if(|_| key == self.key && (!self.skip_first_range || range.start > 0));
            if let Some(gate) = gate {
                self.waiting.set(true);
                gate.await.unwrap();
            }
            ObjectStore::get_range(&*self.store, key, range).await
        }
        .boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        ObjectStore::head(&*self.store, key).boxed_local()
    }
}

#[compio::test]
async fn given_an_object_replaced_during_index_fetch_when_polling_should_retry_from_its_head() {
    for object in SegmentObject::ALL {
        let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
        attach(&mut partition, store.clone());
        Box::pin(evict_sealed(&mut partition, directory.path())).await;
        let key = object_key(0, object);
        let original = ObjectStore::get_range(&*store, &key, 0..u64::MAX)
            .await
            .unwrap()
            .bytes;
        if object == SegmentObject::Log {
            assert!(
                store
                    .delete(&[object_key(0, SegmentObject::Index)])
                    .await
                    .unwrap()
                    .is_complete()
            );
        } else {
            // Valid repeated entries span several GETs. Replacing the hint with the
            // original shorter one makes the pending range start past its new end.
            let entry = &original[..IGGY_INDEX_SIZE];
            replace_bytes(&store, &key, entry.repeat(64 * 1024)).await;
        }
        let (release, gate) = oneshot::channel();
        let gated = Rc::new(Gated {
            store: store.clone(),
            key: key.clone(),
            skip_first_range: object == SegmentObject::Index,
            gate: RefCell::new(Some(gate)),
            waiting: Cell::new(false),
        });
        attach(&mut partition, gated.clone());
        let path = index_path(directory.path(), 0);
        std::fs::remove_file(&path).unwrap();
        let strategy = PollingStrategy::offset(0);
        let mut poll = Box::pin(plan(&mut partition, strategy).execute());
        while !gated.waiting.get() {
            assert!(futures::poll!(poll.as_mut()).is_pending());
            compio::time::sleep(Duration::from_millis(1)).await;
        }

        // MemoryStore assigns a new ETag on every PUT, even for identical log bytes.
        // The replacement index also shrinks below the pending GET.
        replace_bytes(&store, &key, original.to_vec()).await;
        release.send(()).unwrap();
        let result = poll.await;
        assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
        assert_eq!(result.last_matching_offset, None);
        assert!(!path.exists());

        forget_failures(&partition);
        assert_eq!(Box::pin(polled(&mut partition, strategy)).await, local[0]);
        assert!(path.exists());
    }
}

type InFlight = Pin<Box<dyn Future<Output = PollReadResult>>>;

/// An evicted partition without the local index of segment 0, and a poll of
/// offset 0 that waits for the store to answer its index fetch.
async fn fetching_partition() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    InFlight,
    oneshot::Sender<()>,
) {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let (release, gate) = oneshot::channel();
    let gated = Rc::new(Gated {
        store,
        key: object_key(0, SegmentObject::Index),
        skip_first_range: false,
        gate: RefCell::new(Some(gate)),
        waiting: Cell::new(false),
    });
    attach(&mut partition, gated.clone());
    std::fs::remove_file(index_path(directory.path(), 0)).unwrap();
    let mut poll: InFlight = Box::pin(plan(&mut partition, PollingStrategy::offset(0)).execute());
    while !gated.waiting.get() {
        assert!(futures::poll!(poll.as_mut()).is_pending());
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    (directory, partition, poll, release)
}

/// What a later owner of the path keeps there.
const SUCCESSOR_INDEX: &[u8] = b"the index of whatever owns the path now";

/// Let the fetch finish, and check that it left the successor's file alone.
async fn assert_fetch_does_not_publish(
    directory: &Path,
    poll: InFlight,
    release: oneshot::Sender<()>,
) {
    std::fs::write(index_path(directory, 0), SUCCESSOR_INDEX).unwrap();
    release.send(()).unwrap();
    let result = poll.await;

    assert_eq!(result.message_count, 0);
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    assert_eq!(
        std::fs::read(index_path(directory, 0)).unwrap(),
        SUCCESSOR_INDEX
    );
}

#[compio::test]
async fn given_an_index_fetch_in_flight_when_the_partition_is_torn_down_should_wait_and_not_publish()
 {
    let (directory, partition, poll, release) = Box::pin(fetching_partition()).await;

    let mut drain = Box::pin(partition.capture_teardown().drain());
    for _ in 0..3 {
        assert!(futures::poll!(drain.as_mut()).is_pending());
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    Box::pin(assert_fetch_does_not_publish(
        directory.path(),
        poll,
        release,
    ))
    .await;
    drain.await.unwrap();
}

/// The fetch outlives the polls that started it, so the teardown has to wait
/// for the task itself.
#[compio::test]
async fn given_an_index_fetch_no_poll_waits_for_when_the_partition_is_torn_down_should_wait_for_it()
{
    let (directory, mut partition, outage, _local) = Box::pin(partition_with_a_slow_index()).await;
    let result = polled_briefly(&mut partition).await;
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    assert_eq!(outage.gets.get(), 1);

    let mut drain = Box::pin(partition.capture_teardown().drain());
    for _ in 0..3 {
        assert!(futures::poll!(drain.as_mut()).is_pending());
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    drain.await.unwrap();

    assert_eq!(outage.gets.get(), 1);
    assert!(!index_path(directory.path(), 0).exists());
}

#[compio::test]
async fn given_a_poll_waiting_for_an_index_fetch_when_the_history_is_replaced_should_end_at_once() {
    let (directory, mut partition, poll, release) = Box::pin(fetching_partition()).await;

    partition.invalidate_poll_history();

    // The store has not answered, and the poll does not wait for it.
    let result = compio::time::timeout(Duration::from_secs(5), poll)
        .await
        .expect("a cancelled fetch releases its waiters");
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    assert!(
        partition.log.sealed_read_state()[0]
            .remote_failure
            .get()
            .is_none(),
        "a cancelled fetch is no failure of the store"
    );

    // The task ends on its own once the store answers, and keeps nothing.
    release.send(()).unwrap();
    Box::pin(partition.capture_teardown().drain())
        .await
        .unwrap();
    let index_name = format!("{:020}.index", 0);
    let kept = std::fs::read_dir(directory.path())
        .unwrap()
        .filter_map(Result::ok)
        .any(|entry| entry.file_name().to_string_lossy().starts_with(&index_name));
    assert!(!kept);
}

#[compio::test]
async fn given_a_plan_of_a_torn_down_partition_when_executing_should_not_fetch_the_index() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    std::fs::remove_file(index_path(directory.path(), 0)).unwrap();
    let planned = plan(&mut partition, PollingStrategy::offset(0));

    Box::pin(partition.capture_teardown().drain())
        .await
        .unwrap();
    let result = planned.execute().await;

    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    assert!(!index_path(directory.path(), 0).exists());
}

#[compio::test]
async fn given_an_index_fetch_in_flight_when_the_history_is_replaced_should_not_publish() {
    let (directory, mut partition, poll, release) = Box::pin(fetching_partition()).await;

    partition.invalidate_poll_history();

    Box::pin(assert_fetch_does_not_publish(
        directory.path(),
        poll,
        release,
    ))
    .await;
}

#[compio::test]
async fn given_an_index_fetch_in_flight_when_its_segment_retires_should_not_publish() {
    let (directory, mut partition, poll, release) = Box::pin(fetching_partition()).await;
    let first_end = partition.sealed_segment_record(0).unwrap().end_offset;

    Box::pin(partition.remove_sealed_segments_up_to(first_end)).await;
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
    assert_eq!(partition.log.segments()[0].start_offset, first_end + 1);
    // Retiring the segment releases its readers even while the GET is still pending.
    let result = compio::time::timeout(Duration::from_secs(1), poll)
        .await
        .expect("the poll should replan without waiting for the retired index");
    assert_eq!(result.read_error, Some(IggyError::TransientNotAccepted));
    release.send(()).unwrap();
    compio::time::timeout(Duration::from_secs(5), async {
        while partition.io_active.has_work() {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the retired fetch settles while the partition still serves its successor");

    let left: Vec<_> = std::fs::read_dir(directory.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(&format!("{:020}.", 0)))
        .collect();
    assert_eq!(left, Vec::<String>::new());
}

#[compio::test]
async fn given_an_index_rename_in_flight_when_retention_cleans_should_wait_before_reporting_success()
 {
    for (dispatched, trim_fails) in [(true, false), (false, false), (false, true)] {
        let (directory, mut partition, poll, release_fetch) = Box::pin(fetching_partition()).await;
        if !dispatched {
            partition.io_notifier.borrow_mut().take();
        }
        let index = index_path(directory.path(), 0);
        let staging = format!(
            "{}.fetch{}",
            index.display(),
            crate::state_transfer::STAGING_SUFFIX
        );
        let (rename_started, release_rename, rename_finished) =
            crate::io::test_file_op::hold(staging, 0);
        release_fetch.send(()).unwrap();
        rename_started.await.unwrap();
        assert!(
            !index.exists(),
            "the final path does not exist before rename"
        );
        if trim_fails {
            let chain = crate::segment_chain::chain_path(directory.path().to_str().unwrap());
            std::fs::remove_file(&chain).unwrap();
            std::fs::create_dir(chain).unwrap();
        }

        let first_end = partition.sealed_segment_record(0).unwrap().end_offset;
        let initial_messages = partition.stats.messages_count_inconsistent();
        let mut cleanup = Box::pin(async {
            let removal = partition.remove_sealed_segments_up_to(first_end).await;
            if dispatched {
                Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
            } else if trim_fails {
                assert_eq!((removal.segments, removal.messages), (0, 0));
            } else {
                assert_eq!((removal.segments, removal.messages), (1, first_end + 1));
            }
        });
        let early = compio::time::timeout(Duration::from_millis(100), cleanup.as_mut()).await;
        release_rename.send(()).unwrap();
        rename_finished.await.unwrap();
        assert!(
            early.is_err(),
            "retention reported completion before the rename settled"
        );
        cleanup.await;
        assert!(!index.exists());
        assert_eq!(partition.fatal().is_some(), trim_fails);
        assert_eq!(
            partition.stats.messages_count_inconsistent(),
            initial_messages - if trim_fails { 0 } else { first_end + 1 }
        );
        assert_eq!(poll.await.read_error, Some(IggyError::TransientNotAccepted));
    }
}

#[compio::test]
async fn given_a_fetched_index_when_its_segment_retires_should_remove_it() {
    let (directory, mut partition, store, _local) = Box::pin(uploaded_partition()).await;
    attach(&mut partition, store);
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    // A segment that arrived remote, as a state transfer plants it: no index
    // on disk and none in its storage.
    std::fs::remove_file(index_path(directory.path(), 0)).unwrap();
    partition.log.storages_mut()[0] = SegmentStorage::without_messages(None);
    let (last, _) = Box::pin(polled(&mut partition, PollingStrategy::offset(0))).await;
    assert_eq!(last, Some(RECEIVER_OPS - 1));
    let index = index_path(directory.path(), 0);
    assert!(index.exists());
    let first_end = partition.sealed_segment_record(0).unwrap().end_offset;
    let expected_messages = partition.stats.messages_count_inconsistent() - (first_end + 1);
    #[cfg(unix)]
    {
        std::fs::remove_file(&index).unwrap();
        std::fs::create_dir(&index).unwrap();
    }

    Box::pin(partition.remove_sealed_segments_up_to(first_end)).await;
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;

    assert_eq!(partition.log.segments()[0].start_offset, first_end + 1);
    assert_eq!(
        partition.stats.messages_count_inconsistent(),
        expected_messages + if cfg!(unix) { first_end + 1 } else { 0 }
    );
    #[cfg(unix)]
    {
        assert!(index.is_dir());
        std::fs::remove_dir(&index).unwrap();
        std::fs::write(&index, []).unwrap();
        let deadline = partition.retention_retry_deadline().unwrap();
        let clock = partition.consensus.tick_clock();
        while clock.now() < deadline {
            clock.advance();
        }
        Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
        assert_eq!(
            partition.stats.messages_count_inconsistent(),
            expected_messages
        );
    }
    assert!(!index.exists());
}
