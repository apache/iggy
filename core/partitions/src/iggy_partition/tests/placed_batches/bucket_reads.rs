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

/// Stores in `store`, and notes the files of `directory` at each put.
#[derive(Clone)]
struct DirectoryAtPut {
    store: Rc<iggy_object_store::MemoryStore>,
    directory: std::path::PathBuf,
    files: Rc<std::cell::RefCell<Vec<Vec<std::ffi::OsString>>>>,
}

fn files_of(directory: &Path) -> Vec<std::ffi::OsString> {
    let mut files: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    files.sort();
    files
}

impl iggy_object_store::ObjectStore for DirectoryAtPut {
    async fn put(
        &self,
        key: &str,
        body: iggy_object_store::PutBody,
        options: &iggy_object_store::PutOptions,
    ) -> Result<iggy_object_store::PutOutcome, iggy_object_store::ObjectStoreError> {
        self.files.borrow_mut().push(files_of(&self.directory));
        self.store.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<iggy_object_store::ObjectRange, iggy_object_store::ObjectStoreError> {
        self.store.get_range(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<iggy_object_store::ObjectMeta, iggy_object_store::ObjectStoreError> {
        self.store.head(key).await
    }

    async fn delete(
        &self,
        keys: &[String],
    ) -> Result<iggy_object_store::DeleteOutcome, iggy_object_store::ObjectStoreError> {
        self.store.delete(keys).await
    }

    async fn list(
        &self,
        request: &iggy_object_store::ListRequest<'_>,
    ) -> Result<iggy_object_store::ListPage, iggy_object_store::ObjectStoreError> {
        self.store.list(request).await
    }
}

/// The segment goes to the store from memory. A copy on the disk would be
/// written, synced and read back for nothing.
#[compio::test]
async fn given_committed_placed_batches_when_rewriting_should_write_no_file_of_its_own() {
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let before = files_of(directory.path());
    let watched = DirectoryAtPut {
        store: Rc::clone(&store),
        directory: directory.path().to_owned(),
        files: Rc::default(),
    };
    let writer = crate::ExecutorLongTermWriter::new(
        iggy_object_store::InlineTierExecutor::new(watched.clone()),
        super::remote_poll::layout(),
    );
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::AsOp(100),
    ))
    .await
    .unwrap();

    let outcome = writer.write(rewrite, scope).await;

    assert!(partition.finish_segment_rewrite(id, outcome).is_some());
    assert_eq!(*watched.files.borrow(), [before.clone(), before.clone()]);
    assert_eq!(files_of(directory.path()), before);
}

/// Reads `store`, and counts the reads.
struct CountedStore {
    store: Rc<iggy_object_store::MemoryStore>,
    reads: std::cell::Cell<usize>,
}

impl crate::RemoteObjects for CountedStore {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: std::ops::Range<u64>,
    ) -> futures::future::LocalBoxFuture<
        'a,
        Result<iggy_object_store::ObjectRange, iggy_object_store::ObjectStoreError>,
    > {
        self.reads.set(self.reads.get() + 1);
        crate::RemoteObjects::get_range(&*self.store, key, range)
    }
}

/// The batches of one poll sit back to back in one fresh object, so the
/// poll asks the store once for all of them and not once a batch.
#[compio::test]
async fn given_batches_of_one_fresh_object_when_polling_them_should_ask_the_store_once() {
    let (whole, placed, object) = whole_and_placed(RECEIVER_OPS);
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;
    let (_directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;
    let counted = Rc::new(CountedStore {
        store: Box::pin(store_with(object)).await,
        reads: std::cell::Cell::new(0),
    });
    partition.set_remote_segments(Rc::new(
        crate::RemoteSegments::new(
            Rc::clone(&counted) as Rc<dyn crate::RemoteObjects>,
            super::remote_poll::layout(),
        )
        .with_cache(Rc::new(NoStore), &read_cache(64 * 1024 * 1024)),
    ));

    let polled = Box::pin(super::remote_poll::polled_all(&mut partition)).await;

    assert_eq!(polled, expected);
    const { assert!(RECEIVER_OPS > 2, "the poll reads several batches") };
    assert_eq!(counted.reads.get(), 1);
}

/// A cache that keeps nothing fetched still lets a poll take its batches of
/// one fresh object from one read.
#[compio::test]
async fn given_a_cache_that_keeps_nothing_fetched_when_polling_batches_of_one_fresh_object_should_ask_the_store_once()
 {
    let (_whole, placed, object) = whole_and_placed(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;
    let counted = Rc::new(CountedStore {
        store: Box::pin(store_with(object)).await,
        reads: std::cell::Cell::new(0),
    });
    let remote = crate::RemoteSegments::new(
        Rc::clone(&counted) as Rc<dyn crate::RemoteObjects>,
        super::remote_poll::layout(),
    )
    .with_cache(Rc::new(NoStore), &read_cache(0));
    partition.set_remote_segments(Rc::new(remote));

    let args = PollingArgs::new(iggy_common::PollingStrategy::offset(0), 10, false);
    let result = partition
        .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
        .execute()
        .await;

    assert_eq!(result.read_error, None);
    assert_eq!(u64::from(result.message_count), RECEIVER_OPS);
    assert_eq!(counted.reads.get(), 1);
}

/// Another cluster reads the partition from the bucket and from nothing
/// else. The manifest and the segments it lists give it every committed
/// message once, in order, as the bytes a partition that kept its batches
/// whole holds. The fresh objects are not among what it reads.
#[compio::test]
async fn given_rewritten_batches_when_reading_the_bucket_alone_should_find_every_committed_message_once()
 {
    let (whole, placed, object) = whole_and_placed(RECEIVER_OPS);
    let expected_log = Box::pin(log_of_whole_batches(&whole)).await;
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed[..3], &store)).await;
    let writer = writer(&store);
    Box::pin(rewrite_pass(&mut partition, &writer, 100))
        .await
        .unwrap();
    Box::pin(publish_manifest(&mut partition, &store)).await;

    // The first three are published, and the other two not yet committed.
    let (manifest, batches, _) = Box::pin(read_from_the_bucket_alone(&store)).await;
    assert_eq!(manifest.floor, Some(2));
    assert_eq!(batches, [(0, 1), (1, 1), (2, 1)]);

    Box::pin(commit_records(&mut partition, 4, &placed[3..])).await;
    // Committed, and not in a long-term segment: the reader does not see
    // them, and what it saw before has not changed.
    let (_, unchanged, _) = Box::pin(read_from_the_bucket_alone(&store)).await;
    assert_eq!(unchanged, batches);

    Box::pin(rewrite_pass(&mut partition, &writer, 102))
        .await
        .unwrap();
    Box::pin(publish_manifest(&mut partition, &store)).await;

    let (manifest, batches, log) = Box::pin(read_from_the_bucket_alone(&store)).await;
    assert_eq!(manifest.segments.len(), 2);
    assert_eq!(manifest.floor, Some(RECEIVER_OPS - 1));
    assert_eq!(
        batches,
        (0..RECEIVER_OPS)
            .map(|offset| (offset, 1))
            .collect::<Vec<_>>()
    );
    assert_eq!(log, expected_log);
}
