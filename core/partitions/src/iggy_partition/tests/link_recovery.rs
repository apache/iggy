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

//! An empty tiered partition that installs what a recovery took of a
//! `geo_link` partition: the store's segments and the tail a peer held.

use super::linked_append::origin_batch;
use super::linked_gap_files::{linked_primary_on_disk, poll_from};
use super::linked_gap_tiered::{LOCAL, REMOTE, bounds_and_flags, locations, tiered_origin};
use super::remote_poll::{attach, layout};
use super::segment_chain::PREFIX;
use super::*;
use crate::link_recovery::{
    LinkRecoveryPlan, StoredRecoveryPlan, TailPage, TailPageWriter, cut_into_segments,
    page_batches, walk_stored_segments,
};
use crate::segment_chain::object_prefix;
use bytes::Bytes;
use iggy_common::PollingStrategy;
use iggy_object_store::{
    DeleteOutcome, KeyLayout, ListPage, ListRequest, MemoryStore, ObjectMeta, ObjectRange,
    ObjectStore, ObjectStoreError, PutBody, PutOptions, PutOutcome, SegmentKey, SegmentObject,
};
use std::cell::Cell;
use std::ops::Range;

#[compio::test]
async fn given_stored_segments_and_a_tail_in_pages_when_an_empty_partition_installs_the_plan_should_read_the_whole_log_and_go_on_after_it()
 {
    let store = Rc::new(MemoryStore::new());
    let origin_root = tempfile::tempdir().unwrap();
    let (_, origin) = Box::pin(tiered_origin(origin_root.path(), &store, 2)).await;
    drop(origin);
    let walk = Box::pin(walk_stored_segments(&*store, &layout(), PREFIX, None))
        .await
        .unwrap();
    assert_eq!(walk.end(), 202);
    assert_eq!(walk.stopped_at, None);

    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    partition.set_linked(false);
    partition.register_builtin_state_machines().unwrap();
    attach(&mut partition, store.clone());
    assert_eq!(
        object_prefix(partition.namespace(), partition.created_revision()),
        PREFIX
    );
    let batches = [
        origin_batch(202, 3),
        origin_batch(205, 2),
        origin_batch(207, 1),
    ];
    let tail = Box::pin(tail_in_pages(&store, 202, &batches, batches[0].len())).await;
    assert_eq!(tail.len(), 3, "one page per batch");
    let plan = LinkRecoveryPlan {
        retired_cluster_uid: RETIRED,
        attempt: ATTEMPT,
        prefix: PREFIX,
        trim_point: None,
        segments: walk.segments,
        tail,
    };
    assert_eq!(
        LinkRecoveryPlan::decode(&plan.encode().unwrap()),
        Ok(plan.clone())
    );
    assert_eq!(plan.cutover(), 208);

    Box::pin(partition.install_link_recovery_plan(&config, &plan, page_reader(&store, &plan)))
        .await
        .unwrap();
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert!(partition.fatal().is_none());
    assert_eq!(
        bounds_and_flags(&partition),
        [
            (100, 104, true),
            (200, 201, true),
            (202, 204, false),
            (205, 206, false),
            (207, 207, false)
        ]
    );
    assert_eq!(locations(&partition), [REMOTE, REMOTE, LOCAL, LOCAL, LOCAL]);
    assert_eq!(partition.tiered_floor(), Some(201));
    assert_eq!(partition.offset.load(Ordering::Acquire), 207);
    assert_eq!(
        poll_from(&mut partition, PollingStrategy::offset(0)).await,
        (Some(207), 13)
    );
    assert_eq!(
        poll_from(&mut partition, PollingStrategy::offset(204)).await,
        (Some(207), 4)
    );
}

#[compio::test]
async fn given_a_trimmed_segment_still_in_the_store_when_walking_above_the_trim_point_should_leave_it_out()
 {
    let store = Rc::new(MemoryStore::new());
    let origin_root = tempfile::tempdir().unwrap();
    let (_, origin) = Box::pin(tiered_origin(origin_root.path(), &store, 2)).await;
    drop(origin);

    let walk = Box::pin(walk_stored_segments(&*store, &layout(), PREFIX, Some(104)))
        .await
        .unwrap();

    let walked: Vec<(u64, u64)> = walk
        .segments
        .iter()
        .map(|segment| (segment.start_offset, segment.end_offset))
        .collect();
    assert_eq!(walked, [(200, 201)]);
    assert_eq!(walk.stopped_at, None);
}

#[compio::test]
async fn given_retention_that_removed_every_segment_when_an_empty_partition_installs_the_plan_should_go_on_above_the_trim_point()
 {
    let store = Rc::new(MemoryStore::new());
    let origin_root = tempfile::tempdir().unwrap();
    let (_, origin) = Box::pin(tiered_origin(origin_root.path(), &store, 2)).await;
    drop(origin);
    let walk = Box::pin(walk_stored_segments(&*store, &layout(), PREFIX, Some(201)))
        .await
        .unwrap();
    assert_eq!(walk.segments, []);
    assert_eq!(walk.end(), 202);

    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    partition.set_linked(false);
    partition.register_builtin_state_machines().unwrap();
    attach(&mut partition, store.clone());
    let batches = [origin_batch(202, 3)];
    let tail = Box::pin(tail_in_pages(&store, walk.end(), &batches, usize::MAX)).await;
    let plan = LinkRecoveryPlan {
        retired_cluster_uid: RETIRED,
        attempt: ATTEMPT,
        prefix: PREFIX,
        trim_point: walk.trim_point,
        segments: walk.segments,
        tail,
    };
    assert_eq!(
        LinkRecoveryPlan::decode(&plan.encode().unwrap()),
        Ok(plan.clone())
    );
    assert_eq!(plan.cutover(), 205);

    Box::pin(partition.install_link_recovery_plan(&config, &plan, page_reader(&store, &plan)))
        .await
        .unwrap();
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert!(partition.fatal().is_none());
    assert_eq!(bounds_and_flags(&partition), [(202, 204, false)]);
    assert_eq!(partition.tiered_floor(), Some(201));
    assert_eq!(partition.offset.load(Ordering::Acquire), 204);
}

#[compio::test]
async fn given_retention_that_removed_every_segment_and_no_tail_when_installing_should_start_the_partition_above_the_trim_point()
 {
    let plan = LinkRecoveryPlan {
        retired_cluster_uid: RETIRED,
        attempt: ATTEMPT,
        prefix: PREFIX,
        trim_point: Some(201),
        segments: Vec::new(),
        tail: Vec::new(),
    };
    assert!(plan.holds_anything());
    assert_eq!(plan.cutover(), 202);
    let store = Rc::new(MemoryStore::new());
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    partition.set_linked(false);
    partition.register_builtin_state_machines().unwrap();
    attach(&mut partition, store.clone());

    Box::pin(partition.install_link_recovery_plan(&config, &plan, page_reader(&store, &plan)))
        .await
        .unwrap();
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert!(partition.fatal().is_none());
    assert_eq!(partition.tiered_floor(), Some(201));
    assert_eq!(partition.offset.load(Ordering::Acquire), 201);
}

#[compio::test]
async fn given_a_tail_page_that_changed_in_the_store_when_installing_should_refuse_the_plan() {
    let store = Rc::new(MemoryStore::new());
    let tail = Box::pin(tail_in_pages(&store, 0, &[origin_batch(0, 2)], usize::MAX)).await;
    let plan = LinkRecoveryPlan {
        retired_cluster_uid: RETIRED,
        attempt: ATTEMPT,
        prefix: PREFIX,
        trim_point: None,
        segments: Vec::new(),
        tail,
    };
    let key = layout().recovery_tail_key(SUCCESSOR, ATTEMPT, 0);
    let mut changed = store
        .get_range(&key, 0..plan.tail[0].len)
        .await
        .unwrap()
        .bytes
        .to_vec();
    let last = changed.len() - 1;
    changed[last] ^= 1;
    store
        .put(
            &key,
            PutBody::from_bytes(Bytes::from(changed)),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    partition.set_linked(false);

    let refused =
        Box::pin(partition.install_link_recovery_plan(&config, &plan, page_reader(&store, &plan)))
            .await;

    assert!(
        matches!(
            refused,
            Err(crate::origin_recovery::RecoveryInstallError::LinkPlan(_))
        ),
        "{refused:?}"
    );
}

#[compio::test]
async fn given_a_head_the_store_throttles_when_walking_should_ask_again_and_never_take_the_store_as_ending_there()
 {
    let store = Rc::new(MemoryStore::new());
    let origin_root = tempfile::tempdir().unwrap();
    let (_, origin) = Box::pin(tiered_origin(origin_root.path(), &store, 2)).await;
    drop(origin);
    let second = segment_log_key(&layout(), 200);

    let recovers = ThrottledHeads::new(store.clone(), second.clone(), 2);
    let walk = Box::pin(walk_stored_segments(&recovers, &layout(), PREFIX, None))
        .await
        .unwrap();
    assert_eq!(walk.end(), 202);
    assert_eq!(walk.stopped_at, None);

    let stays_throttled = ThrottledHeads::new(store, second, u32::MAX);
    let failed = Box::pin(walk_stored_segments(
        &stays_throttled,
        &layout(),
        PREFIX,
        None,
    ))
    .await;
    assert!(
        matches!(failed, Err(ObjectStoreError::Throttled(_))),
        "{failed:?}"
    );
}

#[compio::test]
async fn given_two_successors_that_store_plans_of_one_partition_when_the_loser_writes_last_should_leave_the_winners_plan_whole()
 {
    let store = Rc::new(MemoryStore::new());
    let winners = origin_batch(0, 2);
    let mut stored = Vec::new();
    for (successor, attempt, batch) in [
        (SUCCESSOR, ATTEMPT, winners.clone()),
        (SUCCESSOR + 1, ATTEMPT, origin_batch(0, 3)),
    ] {
        let mut pages = TailPageWriter::new((successor, attempt), PREFIX, 0);
        pages.push(&*store, &layout(), &batch).await.unwrap();
        let plan = LinkRecoveryPlan {
            retired_cluster_uid: RETIRED,
            attempt,
            prefix: PREFIX,
            trim_point: None,
            segments: Vec::new(),
            tail: pages.finish(&*store, &layout()).await.unwrap(),
        };
        plan.store(&*store, &layout(), successor).await.unwrap();
        stored.push(plan);
    }

    let read = StoredRecoveryPlan::read(&*store, &layout(), (SUCCESSOR, RETIRED), &PREFIX)
        .await
        .unwrap();
    assert_eq!(read, Some(StoredRecoveryPlan::Linked(stored[0].clone())));
    let page = stored[0].tail[0]
        .read(&*store, &layout(), (SUCCESSOR, ATTEMPT, 0))
        .await
        .unwrap();
    assert_eq!(page, winners);
}

#[compio::test]
async fn given_a_plan_of_another_partition_when_installed_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    partition.set_linked(false);
    let plan = LinkRecoveryPlan {
        retired_cluster_uid: RETIRED,
        attempt: ATTEMPT,
        prefix: iggy_object_store::ObjectPrefix {
            partition_id: PREFIX.partition_id + 1,
            ..PREFIX
        },
        trim_point: None,
        segments: Vec::new(),
        tail: Vec::new(),
    };

    let refused = Box::pin(
        partition.install_link_recovery_plan(&config, &plan, |_| async {
            Err::<Bytes, String>("no page is read".to_owned())
        }),
    )
    .await;

    assert!(matches!(
        refused,
        Err(crate::origin_recovery::RecoveryInstallError::OtherPartition { .. })
    ));
}

#[test]
fn given_a_page_of_batches_when_cut_into_segments_should_cut_only_between_batches() {
    let batches = [origin_batch(0, 2), origin_batch(2, 1), origin_batch(3, 4)];
    let bytes = batches.concat();
    let page = TailPage {
        first_offset: 0,
        end_offset: 7,
        len: bytes.len() as u64,
        crc32c: crc32c::crc32c(&bytes),
    };
    let read = page_batches(&bytes, &page, PREFIX.partition_id).unwrap();
    let two = batches[0].len() + batches[1].len();

    assert_eq!(
        cut_into_segments(&read, two as u64),
        [(0, (0, two)), (3, (two, bytes.len()))]
    );
    assert_eq!(cut_into_segments(&read, 1).len(), 3);
    assert_eq!(cut_into_segments(&read, u64::MAX), [(0, (0, bytes.len()))]);
    let short = TailPage {
        end_offset: 8,
        ..page
    };
    assert!(page_batches(&bytes, &short, PREFIX.partition_id).is_err());
}

#[compio::test]
async fn given_a_batch_that_does_not_continue_the_tail_when_writing_pages_should_refuse_it() {
    let mut linked = origin_batch(0, 1);
    iggy_binary_protocol::linked::mark_linked(
        &mut linked,
        iggy_binary_protocol::linked::LinkedStart::Next,
    )
    .unwrap();
    let mut changed = origin_batch(0, 1);
    let last = changed.len() - 1;
    changed[last] ^= 1;
    let store = MemoryStore::new();
    for (case, batches) in [
        ("above the store's end", vec![origin_batch(1, 1)]),
        (
            "a gap between batches",
            vec![origin_batch(0, 1), origin_batch(2, 1)],
        ),
        ("a linked batch", vec![linked]),
        ("a changed byte", vec![changed]),
        ("a cut batch", vec![origin_batch(0, 2)[..300].to_vec()]),
    ] {
        let mut pages = TailPageWriter::new((SUCCESSOR, ATTEMPT), PREFIX, 0);
        let (last, before) = batches.split_last().unwrap();
        for batch in before {
            pages.push(&store, &layout(), batch).await.unwrap();
        }
        assert!(
            matches!(
                pages.push(&store, &layout(), last).await,
                Err(ObjectStoreError::InvalidRequest(_))
            ),
            "{case}"
        );
    }
    let mut of_another = TailPageWriter::new(
        (SUCCESSOR, ATTEMPT),
        iggy_object_store::ObjectPrefix {
            partition_id: PREFIX.partition_id + 1,
            ..PREFIX
        },
        0,
    );
    assert!(
        of_another
            .push(&store, &layout(), &origin_batch(0, 1))
            .await
            .is_err()
    );
}

#[compio::test]
async fn given_stored_tail_pages_when_discarded_should_delete_every_one() {
    let store = MemoryStore::new();
    let batches: Vec<Vec<u8>> = (0..3).map(|offset| origin_batch(offset, 1)).collect();
    let mut pages =
        TailPageWriter::new((SUCCESSOR, ATTEMPT), PREFIX, 0).with_page_bytes(batches[0].len());
    for batch in &batches {
        pages.push(&store, &layout(), batch).await.unwrap();
    }
    assert_eq!(store.len(), 2, "each full page went to the store");

    pages.discard(&store, &layout()).await.unwrap();

    assert!(store.is_empty(), "{:?}", store.keys());
}

const RETIRED: u128 = 0x0a0a;
const SUCCESSOR: u128 = 0x0b0b;
const ATTEMPT: u128 = 0x0c0c;

/// The pages of a tail of `batches` from `store_end` on, of at most
/// `page_bytes` each, stored in `store`.
async fn tail_in_pages(
    store: &Rc<MemoryStore>,
    store_end: u64,
    batches: &[Vec<u8>],
    page_bytes: usize,
) -> Vec<TailPage> {
    let mut pages =
        TailPageWriter::new((SUCCESSOR, ATTEMPT), PREFIX, store_end).with_page_bytes(page_bytes);
    for batch in batches {
        pages.push(&**store, &layout(), batch).await.unwrap();
    }
    pages.finish(&**store, &layout()).await.unwrap()
}

fn page_reader(
    store: &Rc<MemoryStore>,
    plan: &LinkRecoveryPlan,
) -> impl FnMut(usize) -> futures::future::LocalBoxFuture<'static, Result<Bytes, String>> + use<> {
    let store = Rc::clone(store);
    let pages = plan.tail.clone();
    let attempt = plan.attempt;
    move |index| {
        let store = Rc::clone(&store);
        let page = pages[index];
        Box::pin(async move {
            page.read(&*store, &layout(), (SUCCESSOR, attempt, index))
                .await
                .map_err(|error| error.to_string())
        })
    }
}

fn segment_log_key(layout: &KeyLayout, start: u64) -> String {
    layout.segment_key(&SegmentKey {
        prefix: PREFIX,
        start_offset: start,
        object: SegmentObject::Log,
    })
}

/// A store that throttles the first `throttled` HEADs of `key`.
struct ThrottledHeads {
    store: Rc<MemoryStore>,
    key: String,
    throttled: Cell<u32>,
}

impl ThrottledHeads {
    const fn new(store: Rc<MemoryStore>, key: String, throttled: u32) -> Self {
        Self {
            store,
            key,
            throttled: Cell::new(throttled),
        }
    }
}

impl ObjectStore for ThrottledHeads {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        ObjectStore::put(&*self.store, key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        ObjectStore::get_range(&*self.store, key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        let left = self.throttled.get();
        if key == self.key && left > 0 {
            self.throttled.set(left - 1);
            return Err(ObjectStoreError::Throttled("slow down".to_owned()));
        }
        ObjectStore::head(&*self.store, key).await
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        ObjectStore::delete(&*self.store, keys).await
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        ObjectStore::list(&*self.store, request).await
    }
}
