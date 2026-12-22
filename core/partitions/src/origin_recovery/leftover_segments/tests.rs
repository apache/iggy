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

use std::cell::Cell;
use std::ops::Range;
use std::time::Duration;

use iggy_object_store::{
    DeleteOutcome, ListPage, MemoryStore, ObjectRange, PutBody, PutOptions, PutOutcome,
    SEGMENT_HASH_LEN, UserMetadata,
};

use super::*;

const PREFIX: ObjectPrefix = ObjectPrefix {
    stream_id: 1,
    topic_id: 2,
    partition_id: 0,
    created_revision: 7,
};
const NOW: u64 = 1_700_000_000_000_000;
const LOG: &[u8] = b"the batches of a segment";

fn layout() -> KeyLayout {
    KeyLayout::new("iggy").unwrap()
}

fn key(start_offset: u64, end_offset: u64, object: SegmentObject) -> String {
    layout().long_term_key(&LongTermKey {
        prefix: PREFIX,
        start_offset,
        end_offset,
        object,
    })
}

fn listed(start_offset: u64, end_offset: u64) -> ManifestSegment {
    ManifestSegment {
        start_offset,
        end_offset,
        start_timestamp: NOW + start_offset,
        end_timestamp: NOW + end_offset,
        max_timestamp: NOW + end_offset,
        size: LOG.len() as u64,
        crc32c: crc32c::crc32c(LOG),
        hash: [3; SEGMENT_HASH_LEN],
    }
}

/// The manifest of the retired cluster, which lists one segment up to
/// offset 9.
fn manifest() -> PartitionManifest {
    PartitionManifest {
        prefix: PREFIX,
        published_at: NOW,
        writer: ManifestWriter::default(),
        floor: Some(9),
        trim_point: None,
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: true,
        segments: vec![listed(0, 9)],
    }
}

fn metadata(start_offset: u64, end_offset: u64) -> SegmentMetadata {
    SegmentMetadata {
        start_offset,
        end_offset,
        start_timestamp: NOW + start_offset,
        end_timestamp: NOW + end_offset,
        max_timestamp: NOW + end_offset,
        size: LOG.len() as u64,
        hash: [3; SEGMENT_HASH_LEN],
        starts_after_gap: false,
    }
}

async fn put_log(store: &MemoryStore, offsets: (u64, u64), metadata: UserMetadata) {
    let options = PutOptions {
        metadata,
        ..PutOptions::default()
    };
    let _: PutOutcome = store
        .put(
            &key(offsets.0, offsets.1, SegmentObject::Log),
            PutBody::from_bytes(LOG),
            &options,
        )
        .await
        .unwrap();
}

async fn put_index(store: &MemoryStore, offsets: (u64, u64), len: usize) {
    let _: PutOutcome = store
        .put(
            &key(offsets.0, offsets.1, SegmentObject::Index),
            PutBody::from_bytes(vec![0; len]),
            &PutOptions::default(),
        )
        .await
        .unwrap();
}

/// A store with both objects of each of `segments`.
async fn store_with(segments: &[(u64, u64)]) -> MemoryStore {
    let store = MemoryStore::new();
    for &(start, end) in segments {
        put_log(&store, (start, end), (&metadata(start, end)).into()).await;
        put_index(&store, (start, end), IGGY_INDEX_SIZE).await;
    }
    store
}

/// A claim of the root from before every object of the test.
fn claimed_before() -> SystemTime {
    SystemTime::now() - Duration::from_mins(1)
}

async fn take<S: ObjectStore>(store: &S, manifest: Option<PartitionManifest>) -> PublishedSegments {
    take_leftover_segments((store, &layout()), claimed_before(), PREFIX, manifest)
        .await
        .unwrap()
}

/// The offsets of the segments the manifest lists at the end.
fn published(taken: &PublishedSegments) -> Vec<(u64, u64)> {
    taken.manifest.as_ref().map_or_else(Vec::new, |manifest| {
        assert_eq!(
            manifest.floor,
            manifest.segments.last().map(|segment| segment.end_offset)
        );
        manifest
            .segments
            .iter()
            .map(|segment| (segment.start_offset, segment.end_offset))
            .collect()
    })
}

fn left(taken: &PublishedSegments) -> Vec<(u64, u64, LeftReason)> {
    taken
        .left
        .iter()
        .map(|left| (left.start_offset, left.end_offset, left.reason.clone()))
        .collect()
}

#[compio::test]
async fn given_segments_that_continue_the_manifest_when_taking_should_add_them_and_keep_the_rest_of_it()
 {
    let store = store_with(&[(0, 9), (10, 14), (15, 15)]).await;
    let keys = store.keys();

    let taken = take(&store, Some(manifest())).await;

    let expected = PartitionManifest {
        floor: Some(15),
        segments: vec![listed(0, 9), listed(10, 14), listed(15, 15)],
        ..manifest()
    };
    assert_eq!(taken.manifest, Some(expected));
    assert_eq!(taken.taken_back, 2);
    assert_eq!(taken.left, []);
    assert_eq!(store.keys(), keys);
}

#[compio::test]
async fn given_no_manifest_when_taking_should_publish_the_segments_from_the_first_offset_on() {
    let from_zero = take(&store_with(&[(0, 4), (5, 7)]).await, None).await;
    let above_zero = take(&store_with(&[(5, 7)]).await, None).await;

    assert_eq!(published(&from_zero), [(0, 4), (5, 7)]);
    let decoded = PartitionManifest::decode(&from_zero.manifest.unwrap().encode()).unwrap();
    assert!(decoded.segments_keyed_by_both_offsets);
    assert_eq!(above_zero.manifest, None);
    assert_eq!(left(&above_zero), [(5, 7, LeftReason::PastGap)]);
}

#[compio::test]
async fn given_a_segment_without_a_whole_index_when_taking_should_stop_below_it_and_delete_nothing()
{
    for index_len in [None, Some(0), Some(IGGY_INDEX_SIZE + 1)] {
        let store = store_with(&[(10, 14), (20, 24)]).await;
        put_log(&store, (15, 19), (&metadata(15, 19)).into()).await;
        if let Some(len) = index_len {
            put_index(&store, (15, 19), len).await;
        }
        let keys = store.keys();

        let taken = take(&store, Some(manifest())).await;

        assert_eq!(published(&taken), [(0, 9), (10, 14)]);
        assert_eq!(
            left(&taken),
            [
                (15, 19, LeftReason::Incomplete),
                (20, 24, LeftReason::PastGap)
            ]
        );
        assert_eq!(store.keys(), keys);
    }
}

#[compio::test]
async fn given_a_segment_that_spans_the_floor_when_taking_should_leave_it() {
    let store = store_with(&[(5, 14)]).await;

    let taken = take(&store, Some(manifest())).await;

    assert_eq!(taken.manifest, Some(manifest()));
    assert_eq!(left(&taken), [(5, 14, LeftReason::Overlaps)]);
}

#[compio::test]
async fn given_several_segments_from_one_offset_when_taking_should_take_the_run_that_reaches_furthest()
 {
    let nested = take(&store_with(&[(10, 12), (10, 14)]).await, Some(manifest())).await;
    let crossing = take(
        &store_with(&[(10, 12), (10, 14), (13, 20)]).await,
        Some(manifest()),
    )
    .await;

    assert_eq!(published(&nested), [(0, 9), (10, 14)]);
    assert_eq!(left(&nested), [(10, 12, LeftReason::Overlaps)]);
    assert_eq!(published(&crossing), [(0, 9), (10, 12), (13, 20)]);
    assert_eq!(left(&crossing), [(10, 14, LeftReason::Overlaps)]);
}

/// A cluster that recovered the root itself did not take the segment, so the
/// offsets may hold other messages in its own history.
#[compio::test]
async fn given_a_segment_no_newer_than_the_claim_when_taking_should_leave_it() {
    let store = store_with(&[(10, 14)]).await;
    let written = store
        .head(&key(10, 14, SegmentObject::Log))
        .await
        .unwrap()
        .last_modified;

    let taken = take_leftover_segments((&store, &layout()), written, PREFIX, Some(manifest()))
        .await
        .unwrap();

    assert_eq!(taken.manifest, Some(manifest()));
    assert_eq!(left(&taken), [(10, 14, LeftReason::EarlierCluster)]);
}

#[compio::test]
async fn given_a_log_its_metadata_does_not_describe_when_taking_should_leave_it() {
    let other_size = SegmentMetadata {
        size: 1,
        ..metadata(10, 14)
    };
    let after_gap = SegmentMetadata {
        starts_after_gap: true,
        ..metadata(10, 14)
    };
    for metadata in [
        UserMetadata::default(),
        (&metadata(10, 13)).into(),
        (&other_size).into(),
        (&after_gap).into(),
    ] {
        let store = MemoryStore::new();
        put_log(&store, (10, 14), metadata).await;
        put_index(&store, (10, 14), IGGY_INDEX_SIZE).await;

        let taken = take(&store, Some(manifest())).await;

        assert_eq!(taken.manifest, Some(manifest()));
        assert!(
            matches!(left(&taken).as_slice(), [(10, 14, LeftReason::Metadata(_))]),
            "{taken:?}"
        );
    }
}

/// The gap flag is reported on its own, with the reason naming it, not as an
/// offset or size mismatch that the object does not have.
#[compio::test]
async fn given_a_log_its_metadata_marks_as_after_a_gap_when_taking_should_name_the_gap() {
    let after_gap = SegmentMetadata {
        starts_after_gap: true,
        ..metadata(10, 14)
    };
    let store = MemoryStore::new();
    put_log(&store, (10, 14), (&after_gap).into()).await;
    put_index(&store, (10, 14), IGGY_INDEX_SIZE).await;

    let taken = take(&store, Some(manifest())).await;

    let reasons = left(&taken);
    let [(10, 14, LeftReason::Metadata(reason))] = reasons.as_slice() else {
        panic!("{taken:?}");
    };
    assert!(reason.contains("gap"), "{reason}");
}

#[compio::test]
async fn given_a_log_with_room_for_one_more_segment_when_taking_should_leave_the_rest() {
    let mut full = manifest();
    let most = LONG_TERM_SEGMENTS_MAX as u64;
    full.segments = (0..most - 1).map(|offset| listed(offset, offset)).collect();
    full.floor = Some(most - 2);
    let store = store_with(&[(most - 1, most - 1), (most, most)]).await;

    let taken = take(&store, Some(full)).await;

    assert_eq!(taken.taken_back, 1);
    assert_eq!(taken.manifest.as_ref().unwrap().floor, Some(most - 1));
    assert_eq!(left(&taken), [(most, most, LeftReason::LogFull)]);
}

/// A store whose next `failures` HEADs fail.
struct FailingHeads {
    inner: MemoryStore,
    failures: Cell<u32>,
}

impl ObjectStore for FailingHeads {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        self.inner.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        self.inner.get_range(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        if let Some(failures) = self.failures.get().checked_sub(1) {
            self.failures.set(failures);
            return Err(ObjectStoreError::Throttled("slow down".to_owned()));
        }
        self.inner.head(key).await
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        self.inner.delete(keys).await
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        self.inner.list(request).await
    }
}

#[compio::test]
async fn given_a_head_that_fails_when_taking_should_ask_again_and_never_plan_without_the_segment() {
    let recovers = FailingHeads {
        inner: store_with(&[(10, 14)]).await,
        failures: Cell::new(2),
    };
    assert_eq!(
        published(&take(&recovers, Some(manifest())).await),
        [(0, 9), (10, 14)]
    );

    let stays = FailingHeads {
        failures: Cell::new(u32::MAX),
        ..recovers
    };
    let failed = take_leftover_segments(
        (&stays, &layout()),
        claimed_before(),
        PREFIX,
        Some(manifest()),
    )
    .await;
    assert!(
        matches!(failed, Err(ObjectStoreError::Throttled(_))),
        "{failed:?}"
    );
}
