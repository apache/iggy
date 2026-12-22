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
use crate::iggy_index::IggyIndexCache;
use crate::remote_blocks::LocalSegmentId;
use crate::rewrite_share::{ManualClock, REWRITE_SHARE_PERMILLE, RewriteBudget, RewriteClock};
use crate::{ReadCache, ReadCacheSettings, RemoteObjects};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::placement::Placement;
use iggy_object_store::{KeyLayout, ObjectRange, ObjectStoreError};
use server_common::disk_io::{BLOCK_SIZE, ByteBudget, DataFile, direct_test_supported};
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::IggyNamespace;
use server_common::yield_to_reactor;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Duration;

/// Fresh objects by key. Every read waits one turn before it answers,
/// so reads that run at the same time are seen to.
#[derive(Default)]
struct Objects {
    held: RefCell<HashMap<String, Bytes>>,
    asked: RefCell<Vec<(String, Range<u64>)>>,
    in_flight: Cell<usize>,
    most_in_flight: Cell<usize>,
}

impl RemoteObjects for Objects {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        self.asked
            .borrow_mut()
            .push((key.to_owned(), range.clone()));
        self.in_flight.set(self.in_flight.get() + 1);
        self.most_in_flight
            .set(self.most_in_flight.get().max(self.in_flight.get()));
        async move {
            yield_to_reactor().await;
            self.in_flight.set(self.in_flight.get() - 1);
            let object =
                self.held
                    .borrow()
                    .get(key)
                    .cloned()
                    .ok_or_else(|| ObjectStoreError::NotFound {
                        key: key.to_owned(),
                    })?;
            let end = usize::try_from(range.end).unwrap().min(object.len());
            Ok(ObjectRange {
                bytes: object.slice(usize::try_from(range.start).unwrap()..end),
                etag: String::new(),
                size: object.len() as u64,
            })
        }
        .boxed_local()
    }
}

fn layout() -> KeyLayout {
    KeyLayout::new("iggy").unwrap()
}

/// A plan that reads nothing from the disk and its fresh objects from
/// `objects`.
fn plan(objects: &Rc<Objects>) -> PlacedReadPlan {
    plan_through(objects, 0)
}

/// [`plan`] through a cache of `cache_bytes`.
fn plan_through(objects: &Rc<Objects>, cache_bytes: usize) -> PlacedReadPlan {
    PlacedReadPlan {
        local: LocalReads::default(),
        cache: None,
        partition_dir: PartitionDirResolution::NoFiles,
        segments: Vec::new(),
        resident: Vec::new(),
        resident_limited: false,
        // A cache that keeps nothing fetched, as at a read cache size of
        // 0, still holds what the shard uploaded.
        remote: Some(Rc::new(
            RemoteSegments::new(Rc::clone(objects) as Rc<dyn RemoteObjects>, layout()).with_cache(
                Rc::clone(objects) as Rc<dyn RemoteObjects>,
                &ReadCache::new(ReadCacheSettings {
                    cache_bytes,
                    block_bytes: 256 * 1024,
                    read_ahead: 0,
                    read_ahead_fetches: 4,
                    read_ahead_fetch_bytes: 32 * 1024 * 1024,
                }),
            ),
        )),
        deadline: None,
        request_deadline: None,
        first_batch_limit: None,
        prefix: ObjectPrefix {
            stream_id: 1,
            topic_id: 1,
            partition_id: 0,
            created_revision: 0,
        },
        long_term: Vec::new(),
        long_term_floor: None,
        long_term_next: None,
        read_settings: ReadPolicy::default(),
    }
}

/// The fresh object `object_id` with one blob of `blob_len` bytes for
/// each of `count` batches from `base_offset` on, `gap` bytes apart,
/// and the placed batches that name them.
fn object_of(
    object_id: u128,
    base_offset: u64,
    count: u64,
    blob_len: usize,
    gap: usize,
) -> (Bytes, Vec<PlacedBatch>) {
    let mut object = Vec::new();
    let placed = (0..count)
        .map(|batch| {
            object.resize(object.len() + gap, 0xEE);
            let position = object.len() as u64;
            let fill = u8::try_from((base_offset + batch) % 251).unwrap();
            object.resize(object.len() + blob_len, fill);
            let blob = &object[object.len() - blob_len..];
            let mut header = BatchHeader::new(0, 0, (BATCH_HEADER_SIZE + blob_len) as u64, 1);
            header.base_offset = base_offset + batch;
            PlacedBatch::new(header, Placement::of(object_id, position, blob, 0))
        })
        .collect();
    (Bytes::from(object), placed)
}

fn log_of(placed: &[PlacedBatch]) -> Vec<LogBatch> {
    placed.iter().copied().map(LogBatch::Placed).collect()
}

/// The offsets and the messages [`PlacedReadPlan::read_blobs`] hands
/// over for `placed`.
async fn blobs_of(
    plan: &PlacedReadPlan,
    placed: &[PlacedBatch],
) -> Result<Vec<(u64, Vec<u8>)>, DiskFault> {
    let mut taken: Vec<(BatchHeader, Vec<u8>)> = Vec::new();
    plan.read_blobs(
        &log_of(placed),
        |piece| match piece {
            BatchPiece::Header(header) => taken.push((*header, Vec::new())),
            BatchPiece::Messages(messages) => taken.last_mut().unwrap().1.extend(messages),
        },
        &mut RewriteShare::unpaced(),
    )
    .await?;
    Ok(taken
        .into_iter()
        .map(|(header, blob)| {
            assert_eq!(header.batch_checksum, header.checksum_for_blob(&blob));
            (header.base_offset, blob)
        })
        .collect())
}

/// The bytes [`PlacedReadPlan::read_blobs`] hands over between two of
/// its yields while it reads `placed`, and after the last one.
async fn stretches_of(plan: &PlacedReadPlan, placed: &[PlacedBatch]) -> Vec<usize> {
    stretches_of_batches(plan, &log_of(placed)).await
}

/// The bytes [`PlacedReadPlan::read_blobs`] hands over of `batches`
/// between two yields, the first poll's first.
async fn stretches_of_batches(plan: &PlacedReadPlan, batches: &[LogBatch]) -> Vec<usize> {
    let handed = Cell::new(0);
    let mut share = RewriteShare::unpaced();
    let mut reading = std::pin::pin!(plan.read_blobs(
        batches,
        |piece| {
            let len = match piece {
                BatchPiece::Header(_) => BATCH_HEADER_SIZE,
                BatchPiece::Messages(messages) => messages.len(),
            };
            handed.set(handed.get() + len);
        },
        &mut share,
    ));
    let mut stretches = Vec::new();
    loop {
        let polled = futures::poll!(reading.as_mut());
        stretches.push(handed.replace(0));
        if let Poll::Ready(read) = polled {
            read.unwrap();
            return stretches;
        }
        // Long enough for the timer of the yield to have fired.
        compio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn expected(objects: &[(Bytes, Vec<PlacedBatch>)]) -> Vec<(u64, Vec<u8>)> {
    objects
        .iter()
        .flat_map(|(object, placed)| {
            placed.iter().map(|placed| {
                let start = usize::try_from(placed.placement.position).unwrap();
                let len = usize::try_from(placed.placement.length).unwrap();
                (
                    placed.header.base_offset,
                    object[start..start + len].to_vec(),
                )
            })
        })
        .collect()
}

/// Six objects: three batches in each of the first five, and one alone
/// in the last.
fn cold_objects(store: &Objects) -> Vec<(Bytes, Vec<PlacedBatch>)> {
    let objects: Vec<_> = (0..6_u64)
        .map(|object| {
            let count = if object == 5 { 1 } else { 3 };
            object_of(u128::from(object) + 1, object * 3, count, 100, 10)
        })
        .collect();
    for (id, (bytes, _)) in (1_u128..).zip(&objects) {
        store
            .held
            .borrow_mut()
            .insert(layout().fresh_key(id), bytes.clone());
    }
    objects
}

#[compio::test]
async fn given_batches_the_shard_does_not_hold_when_reading_their_blobs_should_ask_once_an_object_and_several_at_a_time()
 {
    let store = Rc::new(Objects::default());
    let objects = cold_objects(&store);
    let placed: Vec<_> = objects
        .iter()
        .flat_map(|(_, placed)| placed.clone())
        .collect();
    let plan = plan(&store);

    let taken = blobs_of(&plan, &placed).await.unwrap();

    assert_eq!(taken, expected(&objects));
    let asked = store.asked.borrow();
    assert_eq!(asked.len(), objects.len(), "one read an object");
    assert_eq!(asked[0], (layout().fresh_key(1), 10..330));
    assert_eq!(asked[5], (layout().fresh_key(6), 10..110));
    assert_eq!(store.most_in_flight.get(), REWRITE_FETCHES);
}

#[compio::test]
async fn given_blobs_far_apart_in_one_object_when_reading_them_should_ask_for_each_run() {
    let store = Rc::new(Objects::default());
    let gap = usize::try_from(FRESH_READ_GAP_BYTES).unwrap() + 1;
    let (object, placed) = object_of(1, 0, 2, 100, gap);
    store
        .held
        .borrow_mut()
        .insert(layout().fresh_key(1), object.clone());
    let plan = plan(&store);

    let taken = blobs_of(&plan, &placed).await.unwrap();

    assert_eq!(taken, expected(&[(object, placed)]));
    assert_eq!(store.asked.borrow().len(), 2);
}

#[compio::test]
async fn given_batches_the_shard_does_not_hold_when_reading_their_blobs_should_keep_none_for_the_polls()
 {
    let store = Rc::new(Objects::default());
    let objects = cold_objects(&store);
    let placed: Vec<_> = objects
        .iter()
        .flat_map(|(_, placed)| placed.clone())
        .collect();
    // A cache that keeps what polls fetch.
    let plan = plan_through(&store, 64 * 1024 * 1024);
    let remote = plan.remote.clone().unwrap();

    blobs_of(&plan, &placed).await.unwrap();

    for placed in &placed {
        let placement = placed.placement;
        let range = placement.position..placement.position + placement.length;
        assert_eq!(remote.cached_fresh(placement.object_id, &range), None);
    }
    assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);
}

#[compio::test]
async fn given_blobs_the_shard_holds_when_reading_them_should_not_ask_the_store() {
    let store = Rc::new(Objects::default());
    let (object, placed) = object_of(1, 0, 3, 100, 10);
    let plan = plan(&store);
    plan.remote
        .as_ref()
        .unwrap()
        .cache_fresh_object(1, object.clone(), std::iter::empty());

    let taken = blobs_of(&plan, &placed).await.unwrap();

    assert_eq!(taken, expected(&[(object, placed)]));
    assert!(store.asked.borrow().is_empty());
}

/// `object` with one bit of its last byte flipped, which is in the blob
/// of its last batch.
fn with_last_bit_flipped(object: &Bytes) -> Bytes {
    let mut changed = object.to_vec();
    let last = changed.len() - 1;
    changed[last] ^= 1;
    Bytes::from(changed)
}

#[compio::test]
async fn given_a_blob_from_the_store_other_than_the_one_its_placement_names_when_reading_should_fail()
 {
    let store = Rc::new(Objects::default());
    let (object, placed) = object_of(1, 0, 3, 100, 10);
    store
        .held
        .borrow_mut()
        .insert(layout().fresh_key(1), with_last_bit_flipped(&object));
    let plan = plan(&store);

    assert_eq!(blobs_of(&plan, &placed).await, Err(DiskFault::Tiered));
}

/// A poll put the blocks of the object in the shard's cache, and the
/// rewrite takes the blobs from there.
#[compio::test]
async fn given_a_blob_a_poll_fetched_into_the_cache_other_than_the_one_its_placement_names_when_reading_should_fail()
 {
    let store = Rc::new(Objects::default());
    let (object, placed) = object_of(1, 0, 3, 100, 10);
    store
        .held
        .borrow_mut()
        .insert(layout().fresh_key(1), with_last_bit_flipped(&object));
    let plan = plan_through(&store, 64 * 1024 * 1024);
    let remote = plan.remote.clone().unwrap();
    let whole = 0..object.len() as u64;
    remote
        .read_fresh(1, whole.clone(), plan.prefix, &plan.store_settings())
        .await
        .unwrap();
    let asked = store.asked.borrow().len();
    assert!(remote.cached_fresh(1, &whole).is_some());

    assert_eq!(blobs_of(&plan, &placed).await, Err(DiskFault::Tiered));
    assert_eq!(store.asked.borrow().len(), asked, "read from the cache");
}

/// A blob that a poll fetched into the cache in blocks is put back
/// together a stride at a time, giving way in between, before any of it
/// is checked. One the shard uploaded is kept whole and copies nothing.
#[compio::test]
async fn given_a_blob_in_cached_blocks_larger_than_a_stride_when_reading_should_put_it_together_in_strides()
 {
    let store = Rc::new(Objects::default());
    let (object, placed) = object_of(1, 0, 1, 3 * REWRITE_YIELD_BYTES, 0);
    store
        .held
        .borrow_mut()
        .insert(layout().fresh_key(1), object.clone());
    let in_blocks = plan_through(&store, 64 * 1024 * 1024);
    let remote = in_blocks.remote.clone().unwrap();
    remote
        .read_fresh(
            1,
            0..object.len() as u64,
            in_blocks.prefix,
            &in_blocks.store_settings(),
        )
        .await
        .unwrap();
    let asked = store.asked.borrow().len();
    let whole = plan(&store);
    whole
        .remote
        .as_ref()
        .unwrap()
        .cache_fresh_object(1, object, std::iter::empty());
    let leading_zeros =
        |stretches: &[usize]| stretches.iter().take_while(|&&handed| handed == 0).count();

    let from_blocks = stretches_of(&in_blocks, &placed).await;
    let from_whole = stretches_of(&whole, &placed).await;

    assert_eq!(store.asked.borrow().len(), asked, "read from the cache");
    assert_eq!(
        leading_zeros(&from_blocks),
        leading_zeros(&from_whole) + 3,
        "{from_blocks:?} against {from_whole:?}"
    );
    assert_eq!(
        from_blocks.iter().sum::<usize>(),
        from_whole.iter().sum::<usize>()
    );
    assert_eq!(
        blobs_of(&in_blocks, &placed).await,
        blobs_of(&whole, &placed).await
    );
}

/// The copy of the shard's own upload in its cache is checked as any
/// other blob is.
#[compio::test]
async fn given_a_blob_of_the_shards_own_upload_other_than_the_one_its_placement_names_when_reading_should_fail()
 {
    let store = Rc::new(Objects::default());
    let (object, placed) = object_of(1, 0, 3, 100, 10);
    let plan = plan(&store);
    plan.remote.as_ref().unwrap().cache_fresh_object(
        1,
        with_last_bit_flipped(&object),
        std::iter::empty(),
    );

    assert_eq!(blobs_of(&plan, &placed).await, Err(DiskFault::Tiered));
    assert!(store.asked.borrow().is_empty(), "read from the cache");
}

/// Every batch is in memory, so nothing but the yields returns control
/// while a segment is put together. A stride covers each byte twice,
/// checked and then copied, so it hands over half of them.
#[compio::test]
async fn given_more_bytes_than_a_stride_in_memory_when_reading_the_blobs_should_yield_once_a_stride()
 {
    let store = Rc::new(Objects::default());
    let blob_len = REWRITE_YIELD_BYTES / 4 - BATCH_HEADER_SIZE;
    let (object, placed) = object_of(1, 0, 8, blob_len, 0);
    let plan = plan(&store);
    plan.remote
        .as_ref()
        .unwrap()
        .cache_fresh_object(1, object, std::iter::empty());

    let stretches = stretches_of(&plan, &placed).await;

    assert_eq!(stretches, [REWRITE_YIELD_BYTES / 2; 4]);
}

#[compio::test]
async fn given_a_batch_larger_than_a_stride_when_reading_its_blob_should_yield_inside_it() {
    let store = Rc::new(Objects::default());
    let blob_len = 2 * REWRITE_YIELD_BYTES + REWRITE_YIELD_BYTES / 2 - BATCH_HEADER_SIZE;
    let (object, placed) = object_of(1, 0, 1, blob_len, 0);
    let plan = plan(&store);
    plan.remote
        .as_ref()
        .unwrap()
        .cache_fresh_object(1, object.clone(), std::iter::empty());

    let stretches = stretches_of(&plan, &placed).await;

    assert_eq!(
        stretches,
        [
            0,
            0,
            REWRITE_YIELD_BYTES / 2 + BATCH_HEADER_SIZE,
            REWRITE_YIELD_BYTES,
            REWRITE_YIELD_BYTES - BATCH_HEADER_SIZE,
        ],
        "two strides of checks before the header"
    );
    assert_eq!(
        blobs_of(&plan, &placed).await.unwrap(),
        expected(&[(object, placed)])
    );
}

/// One batch of `count` messages of `payload_len` bytes each, as the
/// whole fresh object `object_id`, and the placed batch that names it.
fn object_of_messages(object_id: u128, count: u32, payload_len: usize) -> (Bytes, PlacedBatch) {
    let mut messages = IggyMessages::with_capacity(usize::try_from(count).unwrap());
    for index in 0..count {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: u32::try_from(payload_len).unwrap(),
                ..IggyMessageHeader::default()
            },
            payload: Bytes::from(vec![u8::try_from(index % 251).unwrap(); payload_len]),
            user_headers: None,
        });
    }
    let batch = SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
    let placement = Placement::of(object_id, 0, &batch.blob, 0);
    (batch.blob, PlacedBatch::new(batch.header, placement))
}

/// The batch checksum walks every message of a batch before its header
/// is handed over. A batch of more than a stride is walked a stride at
/// a time, the strides ending inside messages, to the checksum its
/// producer summed in one pass.
#[compio::test]
async fn given_a_batch_of_messages_larger_than_a_stride_when_reading_it_should_sum_it_in_strides_to_the_one_pass_checksum()
 {
    let store = Rc::new(Objects::default());
    let (object, placed) = object_of_messages(1, 2_500, 1_000);
    assert!(object.len() > 2 * REWRITE_YIELD_BYTES);
    let plan = plan(&store);
    plan.remote
        .as_ref()
        .unwrap()
        .cache_fresh_object(1, object.clone(), std::iter::empty());
    let mut header = None;
    let mut batch = vec![0; BATCH_HEADER_SIZE];

    let stretches = stretches_of(&plan, &[placed]).await;
    plan.read_blobs(
        &[LogBatch::Placed(placed)],
        |piece| match piece {
            BatchPiece::Header(handed) => header = Some(*handed),
            BatchPiece::Messages(messages) => batch.extend_from_slice(messages),
        },
        &mut RewriteShare::unpaced(),
    )
    .await
    .unwrap();

    assert_eq!(stretches[..2], [0, 0], "gave way before the header");
    let header = header.unwrap();
    assert_eq!(header.batch_checksum, placed.header.batch_checksum);
    header.encode_into(&mut batch);
    assert_eq!(batch[BATCH_HEADER_SIZE..], object[..]);
    // The verifying decode walks the messages on its own.
    assert!(decode_batch_slice(&batch).is_ok());
}

/// A whole batch of a local segment, as the rewrite takes it: its
/// messages are checked a stride at a time before the header is handed
/// over, so a batch of several strides never holds the shard for longer
/// than one.
#[compio::test]
async fn given_a_stored_whole_batch_larger_than_a_stride_when_reading_it_should_check_it_in_strides()
 {
    let directory = tempfile::tempdir().unwrap();
    let (blob, placed) = object_of_messages(1, 2_500, 1_000);
    assert!(blob.len() > 2 * REWRITE_YIELD_BYTES);
    let mut header = placed.header;
    header.batch_length = (BATCH_HEADER_SIZE + blob.len()) as u64;
    let mut batch = vec![0; BATCH_HEADER_SIZE];
    header.encode_into(&mut batch);
    batch.extend_from_slice(&blob);
    let log = directory.path().join(format!("{:020}.log", 0));
    std::fs::write(&log, &batch).unwrap();
    let mut plan = plan(&Rc::new(Objects::default()));
    plan.partition_dir =
        PartitionDirResolution::Resolved(directory.path().to_string_lossy().into_owned());
    let stored = [LogBatch::Stored {
        header,
        segment: 0,
        position: 0,
    }];

    let stretches = stretches_of_batches(&plan, &stored).await;

    assert_eq!(
        stretches[..2],
        [0, 0],
        "checked two strides before the header"
    );
    assert!(
        stretches
            .iter()
            .all(|&stretch| stretch <= REWRITE_YIELD_BYTES)
    );
    assert_eq!(stretches.iter().sum::<usize>(), batch.len());

    let last = batch.len() - 1;
    batch[last] ^= 0xFF;
    std::fs::write(&log, &batch).unwrap();
    let read = plan
        .read_blobs(&stored, |_| {}, &mut RewriteShare::unpaced())
        .await;
    assert_eq!(read, Err(DiskFault::Unreadable));
}

/// While sends wait on the shard, a rewrite works its share of the time
/// and sleeps between its strides for the rest, and still hands over
/// every byte.
#[compio::test]
async fn given_sends_waiting_when_reading_the_blobs_should_keep_to_the_share_and_hand_over_every_byte()
 {
    let store = Rc::new(Objects::default());
    let blob_len = REWRITE_YIELD_BYTES / 4 - BATCH_HEADER_SIZE;
    let (object, placed) = object_of(1, 0, 64, blob_len, 0);
    let plan = plan(&store);
    plan.remote
        .as_ref()
        .unwrap()
        .cache_fresh_object(1, object, std::iter::empty());
    let clock = Rc::new(ManualClock::default());
    clock.sends_waiting.set(true);
    let mut share = RewriteShare::paced(Rc::new(RewriteBudget::new(
        Rc::clone(&clock) as Rc<dyn RewriteClock>,
        false,
    )));
    let mut handed = 0;

    plan.read_blobs(
        &log_of(&placed),
        |piece| {
            let len = match piece {
                BatchPiece::Header(_) => BATCH_HEADER_SIZE,
                BatchPiece::Messages(messages) => messages.len(),
            };
            handed += len;
            // A microsecond of work a kibibyte.
            clock.pass(len as u64 / 1024);
        },
        &mut share,
    )
    .await
    .unwrap();

    assert_eq!(handed, placed.len() * (BATCH_HEADER_SIZE + blob_len));
    let worked = clock.now.get() - clock.slept.get();
    let share = worked * 1000 / clock.now.get();
    assert!(
        (REWRITE_SHARE_PERMILLE..=REWRITE_SHARE_PERMILLE + 20).contains(&share),
        "worked {share} per mille of the time"
    );
}

/// A segment file in `directory` of batches of `lengths`, one message
/// each from offset 0 on, whose messages are holes: only the headers are
/// written. Returns the segment, and where each batch starts.
fn sparse_segment(directory: &Path, lengths: &[u64]) -> (PlacedSegment, Vec<u64>) {
    let size: u64 = lengths.iter().sum();
    let file = std::fs::File::create(directory.join(format!("{:020}.log", 0))).unwrap();
    file.set_len(size).unwrap();
    let mut starts = Vec::new();
    let mut position = 0;
    for (offset, &length) in (0..).zip(lengths) {
        let mut header = BatchHeader::new(0, 0, length, 1);
        header.base_offset = offset;
        header.base_timestamp = offset;
        let mut bytes = [0; BATCH_HEADER_SIZE];
        header.encode_into(&mut bytes);
        file.write_all_at(&bytes, position).unwrap();
        starts.push(position);
        position += length;
    }
    let segment = PlacedSegment {
        local: LocalSegment::default(),
        start_offset: 0,
        end_offset: lengths.len() as u64 - 1,
        max_timestamp: lengths.len() as u64 - 1,
        size,
        holds_placed: false,
    };
    (segment, starts)
}

/// The `(position, offset)` of each header a walk from `start` visits.
async fn walked_headers(
    directory: &Path,
    segment: &PlacedSegment,
    start: Option<IggyIndex>,
) -> Result<Vec<(u64, u64)>, DiskFault> {
    let mut visited = Vec::new();
    let file = LocalFile::uncached(
        open_segment(
            &directory.to_string_lossy(),
            segment.start_offset,
            &WalStorage::default(),
        )
        .await?,
    );
    walk_segment_headers(&file, segment, start, |position, header| {
        visited.push((position, header.base_offset));
        Ok(true)
    })
    .await?;
    Ok(visited)
}

/// The walk reads only the headers: batches larger than one of its reads
/// are skipped by their length, so a hole where their messages would be
/// is never read, and the small batches around them come several to a
/// read.
#[compio::test]
async fn given_batches_of_any_size_when_walking_their_headers_should_visit_each_from_the_entry_it_starts_at()
 {
    let directory = tempfile::tempdir().unwrap();
    let large = 3 * HEADER_WALK_READ_BYTES;
    let small = BATCH_HEADER_SIZE as u64 + 100;
    let lengths = [
        small,
        large,
        large,
        small,
        small,
        HEADER_WALK_READ_BYTES,
        small,
    ];
    let (segment, starts) = sparse_segment(directory.path(), &lengths);
    let all: Vec<(u64, u64)> = starts.iter().copied().zip(0..).collect();

    assert_eq!(
        walked_headers(directory.path(), &segment, None).await,
        Ok(all.clone())
    );
    let entry = IggyIndex::new(3, 3, starts[3]);
    assert_eq!(
        walked_headers(directory.path(), &segment, Some(entry)).await,
        Ok(all[3..].to_vec())
    );
    let damaged = IggyIndex::new(3, 3, starts[4]);
    assert_eq!(
        walked_headers(directory.path(), &segment, Some(damaged)).await,
        Err(DiskFault::Unreadable)
    );
}

/// The journal entry of `placed`.
fn journal_entry(placed: &PlacedBatch) -> Frozen<MESSAGE_ALIGN> {
    let total = PREPARE_HEADER_SIZE + PLACED_BATCH_SIZE;
    let mut prepare = Owned::<MESSAGE_ALIGN>::zeroed(total);
    let bytes = prepare.as_mut_slice();
    placed.encode_into(&mut bytes[PREPARE_HEADER_SIZE..]);
    let header =
        bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut bytes[..PREPARE_HEADER_SIZE]);
    header.command = Command::Prepare;
    header.operation = Operation::SendMessages;
    header.size = u32::try_from(total).unwrap();
    prepare.into()
}

#[compio::test]
async fn immediate_placed_read_charges_the_reconstructed_batch_before_the_fetch() {
    let store = Rc::new(Objects::default());
    let (object, placed) = object_of_messages(1, 1, BLOCK_SIZE);
    store
        .held
        .borrow_mut()
        .insert(layout().fresh_key(1), object);
    let mut plan = plan(&store);
    plan.resident.push(journal_entry(&placed));
    let budget = ByteBudget::new(2 * BLOCK_SIZE as u64);
    let snapshot = plan.resident[0].allocation_bytes()
        + plan.resident.capacity() * size_of::<Frozen<MESSAGE_ALIGN>>();
    let mut permit = budget.try_acquire(snapshot).unwrap();
    let query = MessageLookup::Offset {
        offset: 0,
        count: 1,
        ceiling: 0,
    };
    let read = {
        let mut pending =
            std::pin::pin!(plan.read(query, usize::MAX, usize::MAX, Some(&mut permit)));
        assert!(futures::poll!(pending.as_mut()).is_pending());
        let batch = Frozen::<MESSAGE_ALIGN>::allocation_size(2 * BLOCK_SIZE).unwrap();
        assert_eq!(budget.used(), (snapshot + batch) as u64);
        assert!(budget.try_acquire(1).is_none());
        pending.await.unwrap()
    };
    assert_eq!(read.batches.len(), 1);
    assert_eq!(read.batches[0].backing_capacity(), 2 * BLOCK_SIZE);
    drop((plan, read, permit));
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn given_a_pending_log_read_when_its_index_is_evicted_should_release_the_index_bytes() {
    let store = Rc::new(Objects::default());
    let mut plan = plan_through(&store, usize::try_from(LONG_TERM_INDEX_BYTES).unwrap());
    let (blob, placed) = object_of_messages(1, 1, 16);
    let header = whole_header(&placed, &blob).unwrap();
    let mut pack = PreparePack::with_room(prepare_stride(BATCH_HEADER_SIZE + blob.len()));
    pack.push(&header, &blob).unwrap();
    let prepare = pack.into_prepares().next().unwrap();
    let bytes = &prepare.as_slice()[PREPARE_HEADER_SIZE..];
    let segment = ManifestSegment {
        start_offset: 0,
        end_offset: 0,
        start_timestamp: header.base_timestamp,
        end_timestamp: header.base_timestamp,
        max_timestamp: header.base_timestamp,
        size: bytes.len() as u64,
        crc32c: crc32c::crc32c(bytes),
        hash: *blake3::hash(bytes).as_bytes(),
    };
    plan.long_term.push(segment);
    let log = plan.long_term_log(&segment);
    let remote = plan.remote.as_ref().unwrap();
    let entry = IggyIndex::new(0, header.base_timestamp, 0);
    store.held.borrow_mut().insert(
        remote.object_key(&log, SegmentObject::Index),
        Bytes::from(IggyIndexCache::serialize(&entry)),
    );
    store.held.borrow_mut().insert(
        remote.object_key(&log, SegmentObject::Log),
        Bytes::copy_from_slice(bytes),
    );
    let index = remote
        .read_long_term_index(&log, LONG_TERM_INDEX_BYTES, &plan.store_settings())
        .await
        .unwrap();
    assert!(!index.is_unique(), "the cache must hold the index");
    let mut wanted = Wanted::reading_from(0, 0);
    let mut batches = Vec::new();
    let mut pending = Box::pin(plan.collect_from_long_term(&mut wanted, &mut batches));
    assert!(futures::poll!(pending.as_mut()).is_pending());
    assert_eq!(remote.take_read_metrics().unwrap().block_hits, 1);
    remote.forget_reader(plan.prefix);
    assert!(index.is_unique(), "the poll pinned the evicted index");
    pending.await.unwrap();
    assert_eq!(batches[0].as_slice(), prepare.as_slice());
}

#[compio::test]
async fn given_direct_io_when_polling_placed_records_should_use_the_local_cache_without_reading_padding()
 {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let (_, batches) = object_of(1, 0, 4, 32, 0);
    let mut bytes = vec![0; PLACED_BATCH_SIZE * batches.len()];
    let (records, _) = bytes.as_chunks_mut::<PLACED_BATCH_SIZE>();
    for (record, batch) in records.iter_mut().zip(&batches) {
        batch.encode_into(record);
    }
    let size = bytes.len() as u64;
    bytes.resize(bytes.len().next_multiple_of(BLOCK_SIZE), 0);
    let path = directory.path().join(format!("{:020}.log", 0));
    std::fs::write(&path, bytes).unwrap();
    let file = compio::fs::File::open(&path).await.unwrap();
    file.sync_all().await.unwrap();
    DiskIo::Direct.drop_cached(&file).await.unwrap();
    let cache = ReadCache::new(ReadCacheSettings {
        cache_bytes: BLOCK_SIZE * 8,
        block_bytes: BLOCK_SIZE as u64,
        read_ahead: 0,
        read_ahead_fetches: 1,
        read_ahead_fetch_bytes: BLOCK_SIZE as u64,
    });
    let mut plan = PlacedReadPlan {
        local: LocalReads::direct(),
        cache: Some(Rc::clone(&cache)),
        partition_dir: PartitionDirResolution::Resolved(
            directory.path().to_string_lossy().into_owned(),
        ),
        segments: vec![PlacedSegment {
            local: LocalSegment::new(LocalSegmentId::next(), size, true),
            start_offset: 0,
            end_offset: 3,
            max_timestamp: 0,
            size,
            holds_placed: true,
        }],
        ..plan(&Rc::new(Objects::default()))
    };
    for _ in 0..2 {
        let got = plan
            .collect_log(&mut Wanted::reading_from(1, 3), true)
            .await
            .unwrap();
        let offsets: Vec<_> = got.iter().map(|batch| batch.header().base_offset).collect();
        assert_eq!(offsets, [1, 2, 3]);
    }
    assert!(cache.take_metrics().local_block_hits > 0);
    plan.segments[0].local = LocalSegment::new(LocalSegmentId::next(), size, false);
    for offset in 0..batches.len() as u64 {
        let mut wanted = Wanted::reading_from(offset, batches.len() as u64 - 1);
        let got = plan.collect_log(&mut wanted, true).await.unwrap();
        let offsets = got.iter().map(|batch| batch.header().base_offset);
        assert!(offsets.eq(offset..batches.len() as u64));
        assert_eq!(cache.take_metrics().local_bypass_bytes, size);
    }
    assert_eq!(
        DataFile::open(path, DiskIo::Direct)
            .await
            .unwrap()
            .cached_pages()
            .unwrap(),
        0
    );
}

/// Six batches of one message each, of different lengths: offsets 0 to
/// 3 in a segment file, and 3 to 5 in the journal, which the segment
/// has yet to drop. Only the lengths of 1 to 4 count.
#[compio::test]
async fn given_batches_in_a_segment_and_in_the_journal_when_counting_their_bytes_should_count_each_one_once()
 {
    let directory = tempfile::tempdir().unwrap();
    let placed: Vec<_> = (0..6_u64)
        .map(|offset| {
            let length = 10 * (offset + 1);
            let mut header = BatchHeader::new(0, 0, BATCH_HEADER_SIZE as u64 + length, 1);
            header.base_offset = offset;
            let blob = vec![0; usize::try_from(length).unwrap()];
            PlacedBatch::new(header, Placement::of(1, 0, &blob, 0))
        })
        .collect();
    let mut log = vec![0; 4 * PLACED_BATCH_SIZE];
    for (record, placed) in log.chunks_mut(PLACED_BATCH_SIZE).zip(&placed) {
        placed.encode_into(record);
    }
    std::fs::write(directory.path().join(format!("{:020}.log", 0)), &log).unwrap();
    let store = Rc::new(Objects::default());
    let plan = PlacedReadPlan {
        partition_dir: PartitionDirResolution::Resolved(
            directory.path().to_string_lossy().into_owned(),
        ),
        segments: vec![PlacedSegment {
            local: LocalSegment::default(),
            start_offset: 0,
            end_offset: 3,
            max_timestamp: 0,
            size: log.len() as u64,
            holds_placed: true,
        }],
        resident: placed[3..].iter().map(journal_entry).collect(),
        ..plan(&store)
    };
    let lengths: u64 = placed[1..5]
        .iter()
        .map(|placed| placed.header.batch_length)
        .sum();

    assert_eq!(plan.batch_bytes(1, 4).await, Ok(lengths));
}

/// A segment of one whole batch of one message for each base timestamp and
/// payload length of `batches`, from offset 0 on.
fn log_of_whole_batches(batches: &[(u64, usize)]) -> Vec<u8> {
    let mut log = Vec::new();
    for (offset, (timestamp, payload_len)) in (0..).zip(batches) {
        let (blob, placed) = object_of_messages(1, 1, *payload_len);
        let mut header = placed.header;
        header.base_offset = offset;
        header.base_timestamp = *timestamp;
        header.batch_length = (BATCH_HEADER_SIZE + blob.len()) as u64;
        header.batch_checksum = header.checksum_for_blob(&blob);
        let mut bytes = [0; BATCH_HEADER_SIZE];
        header.encode_into(&mut bytes);
        log.extend_from_slice(&bytes);
        log.extend_from_slice(&blob);
    }
    log
}

/// A plan that reads `log`, a segment of the offsets 0 and 1, from local
/// disk, which holds its first `on_disk` bytes in `directory`, and one
/// that reads it as a long-term segment from `objects`.
fn plans_of_segment(
    log: Vec<u8>,
    on_disk: usize,
    directory: &Path,
    objects: &Rc<Objects>,
) -> [(&'static str, PlacedReadPlan); 2] {
    let size = log.len() as u64;
    let first = BatchHeader::decode(&log).unwrap();
    std::fs::write(directory.join(format!("{:020}.log", 0)), &log[..on_disk]).unwrap();
    let mut local = plan(&Rc::new(Objects::default()));
    local.partition_dir =
        PartitionDirResolution::Resolved(directory.to_string_lossy().into_owned());
    local.segments = vec![PlacedSegment {
        local: LocalSegment::default(),
        start_offset: 0,
        end_offset: 1,
        max_timestamp: u64::MAX,
        size,
        holds_placed: false,
    }];

    let mut long_term = plan(objects);
    long_term.long_term = vec![ManifestSegment {
        start_offset: 0,
        end_offset: 1,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: u64::MAX,
        size,
        crc32c: 0,
        hash: [0; iggy_object_store::SEGMENT_HASH_LEN],
    }];
    long_term.long_term_floor = Some(1);
    let index: Vec<u8> = [first.base_offset, first.base_timestamp, 0]
        .iter()
        .flat_map(|field| field.to_le_bytes())
        .collect();
    objects.held.borrow_mut().extend([
        (long_term_key(SegmentObject::Log), Bytes::from(log)),
        (long_term_key(SegmentObject::Index), Bytes::from(index)),
    ]);
    [("local", local), ("long-term", long_term)]
}

/// The key of `object` of the long-term segment of [`plans_of_segment`].
fn long_term_key(object: SegmentObject) -> String {
    layout().long_term_key(&iggy_object_store::LongTermKey {
        prefix: plan(&Rc::default()).prefix,
        start_offset: 0,
        end_offset: 1,
        object,
    })
}

/// The header of a batch tells the read that a limit turns it away, so
/// the read does not fetch the rest of it on a budget that has no room.
#[compio::test]
async fn given_a_batch_wider_than_the_limits_when_reading_should_stop_before_fetching_it() {
    let log = log_of_whole_batches(&[(0, 1 << 10), (0, 3 << 20)]);
    // Past every chunk that a read takes to find the width of a batch.
    let chunks_end = 2 * LONG_TERM_READ_BYTES;
    let directory = tempfile::tempdir().unwrap();
    let objects = Rc::new(Objects::default());
    // The rest of the wide batch is missing on disk, so a read of it
    // fails.
    let on_disk = usize::try_from(chunks_end).unwrap();

    let limit = usize::try_from(LONG_TERM_READ_BYTES).unwrap();
    for (name, mut plan) in plans_of_segment(log, on_disk, directory.path(), &objects) {
        plan.first_batch_limit = Some(limit);
        let from = |offset| MessageLookup::Offset {
            offset,
            count: 2,
            ceiling: 1,
        };
        let wide = plan.read(from(1), limit, usize::MAX, None).await;
        assert_eq!(wide.err(), Some(DiskFault::FirstBatchOverLimit), "{name}");
        let both = plan.read(from(0), limit, usize::MAX, None).await.unwrap();
        assert_eq!(both.batches.len(), 1, "{name}");
        assert!(both.truncated, "{name}");
    }
    let log_key = long_term_key(SegmentObject::Log);
    let asked = objects.asked.borrow();
    assert!(
        asked
            .iter()
            .filter(|(key, _)| *key == log_key)
            .all(|(_, range)| range.end < chunks_end),
        "{asked:?}"
    );
}

/// The three places a poll reads batches from: 1 KiB messages, one in a
/// batch and, for the placed ones, one batch in a fresh object.
fn plans_of_small_batches(
    count: usize,
    directory: &Path,
    objects: &Rc<Objects>,
) -> (usize, Vec<(&'static str, PlacedReadPlan)>) {
    const PAYLOAD: usize = 1 << 10;
    let log = log_of_whole_batches(&vec![(0, PAYLOAD); count]);
    let encoded = log.len() / count;
    let on_disk = log.len();
    let mut plans = Vec::from(plans_of_segment(log, on_disk, directory, objects));
    let mut placed = plan(objects);
    placed.resident = (0..count)
        .map(|offset| {
            let object_id = offset as u128 + 1;
            let (blob, mut batch) = object_of_messages(object_id, 1, PAYLOAD);
            batch.header.base_offset = offset as u64;
            objects
                .held
                .borrow_mut()
                .insert(layout().fresh_key(object_id), blob);
            journal_entry(&batch)
        })
        .collect();
    plans.push(("placed", placed));
    (encoded, plans)
}

/// With an allocation of its own for each batch, a poll of 1 MiB ended
/// after 252 of these batches. Its buffers have to fit the limit too.
#[compio::test]
async fn given_small_batches_when_a_read_fills_its_limit_should_spend_the_limit_on_the_batches() {
    const COUNT: usize = 800;
    const LIMIT: usize = 1 << 20;
    let directory = tempfile::tempdir().unwrap();
    let objects = Rc::new(Objects::default());
    let query = MessageLookup::Offset {
        offset: 0,
        count: u32::try_from(COUNT).unwrap(),
        ceiling: COUNT as u64 - 1,
    };

    let (encoded, plans) = plans_of_small_batches(COUNT, directory.path(), &objects);
    for (name, plan) in plans {
        let read = plan.read(query, LIMIT, usize::MAX, None).await.unwrap();

        assert!(read.truncated, "{name}");
        assert_eq!(
            read.batches.len(),
            LIMIT / (PREPARE_HEADER_SIZE + encoded),
            "{name}"
        );
        let buffers: std::collections::BTreeMap<_, _> = read
            .batches
            .iter()
            .map(|batch| (batch.allocation_id(), batch.backing_capacity()))
            .collect();
        assert!(
            buffers.values().sum::<usize>() <= LIMIT,
            "{name}: {buffers:?}"
        );
        for (offset, batch) in (0..).zip(&read.batches) {
            let batch = decode_prepare_slice_trusted(batch.as_slice()).unwrap();
            assert_eq!(batch.header.base_offset, offset, "{name}");
        }
    }
}

/// A read holds a batch stamped before the poll's start, which can still
/// end after it, and no message of it counts.
#[compio::test]
async fn given_a_timestamp_poll_that_holds_a_batch_before_its_first_match_when_both_are_over_the_limit_should_stop()
 {
    const LEN: usize = 768 << 10;
    let log = log_of_whole_batches(&[(10, LEN), (20, LEN)]);
    // Each comes with a chunk of its own, and so in a buffer of its own.
    let both = 2 * pack_of(1, log.len() / 2);
    let directory = tempfile::tempdir().unwrap();
    let objects = Rc::new(Objects::default());
    let on_disk = log.len();
    let query = MessageLookup::Timestamp {
        timestamp: 15,
        first_offset: 0,
        count: 1,
        ceiling: 1,
    };

    for (name, mut plan) in plans_of_segment(log, on_disk, directory.path(), &objects) {
        for limit in [1 << 20, both - 1] {
            plan.first_batch_limit = Some(limit);
            let read = plan.read(query, limit, usize::MAX, None).await;
            assert_eq!(read.err(), Some(DiskFault::FirstBatchOverLimit), "{name}");
        }
        for limit in [Some(both), None] {
            plan.first_batch_limit = limit;
            let read = plan.read(query, both, usize::MAX, None).await.unwrap();
            assert_eq!(read.batches.len(), 2, "{name}, limit {limit:?}");
        }
    }
}

/// A whole segment from offset 0 of `size` bytes, with four index
/// entries: offsets 0, 5, 9 and 12, stamped 10, 20, 20 and 30.
fn indexed_segment(directory: &Path, size: u64) -> PlacedSegment {
    let entries: [[u64; 3]; 4] = [[0, 10, 0], [5, 20, 100], [9, 20, 200], [12, 30, 300]];
    let bytes: Vec<u8> = entries
        .iter()
        .flatten()
        .flat_map(|field| field.to_le_bytes())
        .collect();
    std::fs::write(directory.join(format!("{:0>20}.index", 0)), bytes).unwrap();
    PlacedSegment {
        local: LocalSegment::default(),
        start_offset: 0,
        end_offset: 14,
        max_timestamp: 30,
        size,
        holds_placed: false,
    }
}

fn by_timestamp(timestamp: u64) -> Wanted<'static> {
    Wanted::new(
        MessageLookup::Timestamp {
            timestamp,
            first_offset: 0,
            count: u32::MAX,
            ceiling: u64::MAX,
        },
        usize::MAX,
        usize::MAX,
    )
}

/// The walk of a whole local segment starts at the entry a lower-bound
/// search finds, as the whole index read found it: the last at or before
/// the offset, or the last stamped before the timestamp. No entry for a
/// poll that starts at the segment's start, an entry past the bytes the
/// segment counts, or an index that cannot be read.
#[compio::test]
async fn given_a_local_index_when_finding_where_a_walk_starts_should_take_the_lower_bound_entry() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().to_str().unwrap();
    let segment = indexed_segment(directory.path(), 400);
    let entry_at = |offset| async move {
        local_index_entry(
            path,
            &segment,
            &Wanted::reading_from(offset, u64::MAX),
            &WalStorage::default(),
        )
        .await
        .map(|entry| (entry.offset, entry.position))
    };

    assert_eq!(entry_at(0).await, None);
    assert_eq!(entry_at(7).await, Some((5, 100)));
    assert_eq!(entry_at(9).await, Some((9, 200)));
    assert_eq!(entry_at(14).await, Some((12, 300)));
    for (timestamp, expected) in [(0, None), (10, None), (20, Some(0)), (21, Some(9))] {
        let entry = local_index_entry(
            path,
            &segment,
            &by_timestamp(timestamp),
            &WalStorage::default(),
        )
        .await;
        assert_eq!(entry.map(|entry| entry.offset), expected, "{timestamp}");
    }

    let short = indexed_segment(directory.path(), 300);
    let entry = local_index_entry(
        path,
        &short,
        &Wanted::reading_from(14, u64::MAX),
        &WalStorage::default(),
    )
    .await;
    assert_eq!(entry, None, "past the bytes the segment counts");
    let elsewhere = tempfile::tempdir().unwrap();
    let entry = local_index_entry(
        elsewhere.path().to_str().unwrap(),
        &segment,
        &Wanted::reading_from(7, u64::MAX),
        &WalStorage::default(),
    )
    .await;
    assert_eq!(entry, None, "no index");
}
