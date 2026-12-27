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
use crate::LongTermWriter;
use iggy_object_store::{ObjectStore, PutBody, PutOptions, SegmentObject};

/// A store over a [`SharedStore`] that keeps the key and the options of each
/// put it takes.
struct KeepsPutOptions {
    inner: SharedStore,
    puts: Rc<std::cell::RefCell<Vec<(String, iggy_object_store::PutOptions)>>>,
}

impl iggy_object_store::ObjectStore for KeepsPutOptions {
    async fn put(
        &self,
        key: &str,
        body: iggy_object_store::PutBody,
        options: &iggy_object_store::PutOptions,
    ) -> Result<iggy_object_store::PutOutcome, iggy_object_store::ObjectStoreError> {
        self.puts
            .borrow_mut()
            .push((key.to_owned(), options.clone()));
        self.inner.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<iggy_object_store::ObjectRange, iggy_object_store::ObjectStoreError> {
        self.inner.get_range(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<iggy_object_store::ObjectMeta, iggy_object_store::ObjectStoreError> {
        self.inner.head(key).await
    }

    async fn delete(
        &self,
        keys: &[String],
    ) -> Result<iggy_object_store::DeleteOutcome, iggy_object_store::ObjectStoreError> {
        self.inner.delete(keys).await
    }

    async fn list(
        &self,
        request: &iggy_object_store::ListRequest<'_>,
    ) -> Result<iggy_object_store::ListPage, iggy_object_store::ObjectStoreError> {
        self.inner.list(request).await
    }
}

/// The `.log` of a long-term segment is the one put that may go up in
/// parts, because no producer waits for it. Its `.index` goes whole.
#[compio::test]
async fn given_committed_placed_batches_when_rewriting_should_let_only_the_log_go_up_in_parts() {
    let (_, placed, object) = whole_and_placed(RECEIVER_OPS);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let puts = Rc::default();
    let writer = crate::ExecutorLongTermWriter::new(
        iggy_object_store::InlineTierExecutor::new(KeepsPutOptions {
            inner: SharedStore(Rc::clone(&store)),
            puts: Rc::clone(&puts),
        }),
        super::remote_poll::layout(),
    );
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::AsOp(100),
    ))
    .await
    .unwrap();

    let outcome = crate::LongTermWriter::write(&writer, rewrite, scope).await;

    partition.finish_segment_rewrite(id, outcome).unwrap();
    let parts: Vec<_> = puts
        .borrow()
        .iter()
        .map(|(key, options)| (key.clone(), options.parts))
        .collect();
    let key = |object| long_term_key(0, RECEIVER_OPS - 1, object);
    assert_eq!(
        parts,
        [
            (
                key(iggy_object_store::SegmentObject::Log),
                iggy_object_store::PutParts::Allowed
            ),
            (
                key(iggy_object_store::SegmentObject::Index),
                iggy_object_store::PutParts::Whole
            ),
        ]
    );
}

/// A reader of the bucket gets the partition's log without a placement or a
/// fresh object: the long-term segment is the `.log` of a partition that
/// kept the same batches whole.
#[compio::test]
async fn given_committed_placed_batches_when_rewriting_should_store_the_segment_a_partition_of_whole_batches_holds()
 {
    let (whole, placed, object) = whole_and_placed(RECEIVER_OPS);
    let expected_log = Box::pin(log_of_whole_batches(&whole)).await;
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let writer = writer(&store);
    assert_eq!(partition.long_term_floor(), None);

    let segment = Box::pin(rewrite_pass(&mut partition, &writer, 100))
        .await
        .unwrap();

    assert_eq!(
        (segment.start_offset, segment.end_offset),
        (0, RECEIVER_OPS - 1)
    );
    assert_eq!(segment.size, expected_log.len() as u64);
    assert_eq!(segment.crc32c, crc32c::crc32c(&expected_log));
    assert_eq!(segment.hash, *blake3::hash(&expected_log).as_bytes());
    assert_eq!(
        Box::pin(object_bytes(
            &store,
            &long_term_key(0, RECEIVER_OPS - 1, iggy_object_store::SegmentObject::Log)
        ))
        .await,
        expected_log
    );
    let index = Box::pin(object_bytes(
        &store,
        &long_term_key(0, RECEIVER_OPS - 1, iggy_object_store::SegmentObject::Index),
    ))
    .await;
    assert_eq!(index.len(), crate::iggy_index::IGGY_INDEX_SIZE);
    assert_eq!(partition.long_term_floor(), Some(RECEIVER_OPS - 1));
    assert_eq!(partition.long_term_segments(), [segment]);
    assert_eq!(partition.unpublished_segment(), None);
    // Nothing is left above the floor.
    assert!(partition.begin_segment_rewrite().is_none());
}

#[compio::test]
async fn given_batches_committed_after_a_rewrite_when_rewriting_again_should_continue_at_the_floor()
{
    let (_whole, placed, object) = whole_and_placed(4);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed[..3], &store)).await;
    let writer = writer(&store);
    let first = Box::pin(rewrite_pass(&mut partition, &writer, 100))
        .await
        .unwrap();
    assert_eq!((first.start_offset, first.end_offset), (0, 2));

    Box::pin(commit_records(&mut partition, 4, &placed[3..])).await;
    let second = Box::pin(rewrite_pass(&mut partition, &writer, 102))
        .await
        .unwrap();

    assert_eq!((second.start_offset, second.end_offset), (3, 3));
    assert_eq!(partition.long_term_segments(), [first, second]);
}

/// The segment is stored, and its command has yet to commit. The primary
/// rewrites nothing until it does, and keeps the segment to send again.
#[compio::test]
async fn given_a_stored_segment_whose_command_is_not_committed_when_a_pass_runs_should_wait_for_it()
{
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(2);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let writer = writer(&store);
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::AsOp(100),
    ))
    .await
    .unwrap();
    assert!(partition.begin_segment_rewrite().is_none(), "one at a time");
    let outcome = writer.write(rewrite, scope).await;

    let segment = partition.finish_segment_rewrite(id, outcome).unwrap();

    assert_eq!(partition.unpublished_segment(), Some(segment));
    assert!(partition.begin_segment_rewrite().is_none());
    assert_eq!(partition.long_term_floor(), None);
}

#[compio::test]
async fn given_a_backup_when_a_pass_runs_should_rewrite_nothing() {
    let (_whole, placed, _object) = whole_and_placed(2);
    let (_directory, mut partition) = Box::pin(placing_partition()).await;
    partition.register_builtin_state_machines().unwrap();
    Box::pin(commit_records(&mut partition, 1, &placed)).await;
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(!partition.consensus.is_primary());

    assert!(partition.begin_segment_rewrite().is_none());
}

#[compio::test]
async fn given_a_partition_of_whole_batches_when_a_pass_runs_should_rewrite_nothing() {
    let config = repair_config();
    let (_directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 1)).await;
    Box::pin(commit_records(&mut partition, 1, &segment_records(2))).await;

    assert!(partition.begin_segment_rewrite().is_none());
}

/// The fresh object is gone, so the batches cannot be read. Nothing is
/// stored, and the next pass tries again.
#[compio::test]
async fn given_batches_that_cannot_be_read_when_rewriting_should_store_nothing_and_try_again() {
    use crate::LongTermWriter;
    let (_whole, placed, _object) = whole_and_placed(2);
    let store = Rc::new(iggy_object_store::MemoryStore::new());
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let writer = writer(&store);
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::AsOp(100),
    ))
    .await
    .unwrap();

    let outcome = writer.write(rewrite, scope).await;

    assert!(matches!(outcome, Ok(Err(crate::RewriteError::Read(_)))));
    assert_eq!(partition.finish_segment_rewrite(id, outcome), None);
    assert_eq!(store.keys(), Vec::<String>::new());
    assert!(partition.begin_segment_rewrite().is_some());
}

/// What a primary leaves behind when it loses primacy between storing a
/// segment and committing it: the segment of `placed` in `store`, and no
/// record of it anywhere.
async fn store_segment_of_a_deposed_primary(
    placed: &[Vec<u8>],
    store: &Rc<iggy_object_store::MemoryStore>,
) {
    use crate::LongTermWriter;
    let (_directory, mut partition) = Box::pin(placing_primary_with(placed, store)).await;
    let (_, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::AsOp(100),
    ))
    .await
    .unwrap();
    writer(store).write(rewrite, scope).await.unwrap().unwrap();
}

/// A key names where its segment ends, so the segment a deposed primary
/// left from the same offset is another object. The primary stores its own
/// in one pass, and the other one stays in the store with nothing naming it.
#[compio::test]
async fn given_a_segment_another_primary_stored_from_the_same_offset_when_rewriting_should_store_its_own_and_list_only_that_one()
 {
    use iggy_object_store::SegmentObject;
    let (whole, placed, object) = whole_and_placed(4);
    let expected_log = Box::pin(log_of_whole_batches(&whole)).await;
    let store = Box::pin(store_with(object)).await;
    Box::pin(store_segment_of_a_deposed_primary(&placed[..2], &store)).await;
    let orphan = Box::pin(object_bytes(
        &store,
        &long_term_key(0, 1, SegmentObject::Log),
    ))
    .await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;

    let segment = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();

    assert_eq!((segment.start_offset, segment.end_offset), (0, 3));
    assert_eq!(partition.long_term_segments(), [segment]);
    assert_eq!(partition.long_term_floor(), Some(3));
    assert_eq!(
        Box::pin(object_bytes(
            &store,
            &long_term_key(0, 3, SegmentObject::Log)
        ))
        .await,
        expected_log
    );
    assert_eq!(
        Box::pin(object_bytes(
            &store,
            &long_term_key(0, 1, SegmentObject::Log)
        ))
        .await,
        orphan
    );
    assert_eq!(long_term_logs(&store), 2);
    let polled = Box::pin(super::remote_poll::polled_all(&mut partition)).await;
    assert_eq!(polled, Box::pin(polls_of_whole_batches(&whole)).await);
}

/// A segment another primary stored that ends where this one does holds the
/// same bytes under the same key. The rewrite takes it as stored and puts
/// nothing in its place.
#[compio::test]
async fn given_a_segment_another_primary_stored_with_the_same_offsets_when_rewriting_should_take_it_as_its_own()
 {
    let (_whole, placed, object) = whole_and_placed(2);
    let store = Box::pin(store_with(object)).await;
    Box::pin(store_segment_of_a_deposed_primary(&placed, &store)).await;
    let keys = store.keys();
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;

    let segment = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();

    assert_eq!((segment.start_offset, segment.end_offset), (0, 1));
    assert_eq!(store.keys(), keys);
    assert_eq!(long_term_logs(&store), 1);
}

/// Another object under the offsets that the first rewrite of `placed`
/// plans, as the bucket of a retired cluster holds one whose batches the
/// recovery adopted under new timestamps.
async fn store_with_another_segment_up_to(
    object: bytes::Bytes,
    end_offset: u64,
) -> Rc<iggy_object_store::MemoryStore> {
    let store = Box::pin(store_with(object)).await;
    store
        .put(
            &long_term_key(0, end_offset, SegmentObject::Log),
            PutBody::from_bytes(bytes::Bytes::from_static(b"other bytes")),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    store
}

/// The primary finds another object under the key it planned. Batches that
/// commit later end the segment elsewhere, so the floor follows them in the
/// same view.
#[compio::test]
async fn given_another_object_under_the_planned_offsets_when_later_batches_commit_should_move_the_floor()
 {
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with_another_segment_up_to(object, 1)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed[..2], &store)).await;
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::AsOp(100),
    ))
    .await
    .unwrap();
    let outcome = writer(&store).write(rewrite, scope).await;
    assert!(matches!(
        outcome,
        Ok(Err(crate::RewriteError::Upload(
            crate::UploadError::Diverged { .. }
        )))
    ));
    assert_eq!(partition.finish_segment_rewrite(id, outcome), None);

    Box::pin(commit_records(&mut partition, 3, &placed[2..])).await;
    for op in [200, 300, 400] {
        let _: Option<iggy_object_store::ManifestSegment> =
            Box::pin(rewrite_pass(&mut partition, &writer(&store), op)).await;
    }

    assert_eq!(partition.long_term_floor(), Some(2));
}

/// Nothing commits after the primary found another object under the key it
/// planned. The floor reaches the last committed offset all the same.
#[compio::test]
async fn given_another_object_under_the_planned_offsets_when_nothing_else_commits_should_move_the_floor()
 {
    let (_whole, placed, object) = whole_and_placed(2);
    let store = Box::pin(store_with_another_segment_up_to(object, 1)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;

    for op in [100, 200, 300] {
        let _: Option<iggy_object_store::ManifestSegment> =
            Box::pin(rewrite_pass(&mut partition, &writer(&store), op)).await;
    }

    assert_eq!(partition.long_term_floor(), Some(1));
}

/// One batch makes one segment, and the store holds other bytes under its
/// key. A plan that named it again would commit a registration per pass.
#[compio::test]
async fn given_another_object_under_the_only_key_when_planning_again_should_register_nothing_until_a_batch_commits()
 {
    let (_whole, placed, object) = whole_and_placed(2);
    let store = Box::pin(store_with_another_segment_up_to(object, 0)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed[..1], &store)).await;
    assert_eq!(
        Box::pin(rewrite_pass(&mut partition, &writer(&store), 100)).await,
        None
    );

    let Some(crate::RewriteStart::Plan(id, plan)) = partition.begin_segment_rewrite() else {
        panic!("the pass after the refused put plans again");
    };
    let outcome = plan.run().await;
    assert!(matches!(
        outcome,
        Err(crate::RewriteError::KeysTaken {
            start_offset: 0,
            up_to: 0
        })
    ));
    assert_eq!(
        partition.finish_segment_plan(id, outcome, IggyTimestamp::now()),
        None
    );

    Box::pin(commit_records(&mut partition, 2, &placed[1..])).await;
    let _: Option<iggy_object_store::ManifestSegment> =
        Box::pin(rewrite_pass(&mut partition, &writer(&store), 200)).await;
    assert_eq!(partition.long_term_floor(), Some(1));
}
