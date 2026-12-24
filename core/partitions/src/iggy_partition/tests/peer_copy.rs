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

//! A follower whose cluster keeps a copy of the origin's segments in its own
//! store. Polls that start in a segment the copy holds read the copy, and
//! the others read the origin's store.

use super::peer_log::{ORIGIN_ROOT, follower, origin_in, plan, polled};
use super::segment_chain::PREFIX;
use super::*;
use crate::{PeerCopyReads, RemoteObjects, RemoteSegments};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::PollingStrategy;
use iggy_object_store::{
    FsStore, KeyLayout, ObjectRange, ObjectStore, ObjectStoreError, PartitionManifest, PutBody,
    PutOptions, RecordingStore, SegmentKey, SegmentObject,
};
use std::ops::Range;

/// The store of an origin whose region is down: every read fails.
struct Unreachable;

impl RemoteObjects for Unreachable {
    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async {
            Err(ObjectStoreError::Unavailable(
                "the region is down".to_owned(),
            ))
        }
        .boxed_local()
    }
}

fn copy_layout() -> KeyLayout {
    KeyLayout::new("dc-b")
        .unwrap()
        .peer_copy_root(ORIGIN_ROOT)
        .unwrap()
}

/// Copy the objects of the origin's first segment from `origin` into
/// `copy`, under the copy root, and return the copy manifest that lists it.
async fn copy_first_segment(
    origin: &FsStore,
    copy: &FsStore,
    manifest: &PartitionManifest,
) -> PartitionManifest {
    let first = manifest.segments[0];
    for object in SegmentObject::ALL {
        let key = SegmentKey {
            prefix: PREFIX,
            start_offset: first.start_offset,
            object,
        };
        let bytes = ObjectStore::get_range(
            origin,
            &KeyLayout::new(ORIGIN_ROOT).unwrap().segment_key(&key),
            0..u64::MAX,
        )
        .await
        .unwrap()
        .bytes;
        copy.put(
            &copy_layout().segment_key(&key),
            PutBody::from_bytes(bytes),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    }
    PartitionManifest {
        floor: Some(first.end_offset),
        segments: vec![first],
        ..manifest.clone()
    }
}

fn copy_reads(
    copy: &tempfile::TempDir,
    copied: &PartitionManifest,
    exposed: &[(u64, u64)],
) -> PeerCopyReads {
    PeerCopyReads::new(
        Rc::new(RemoteSegments::new(
            Rc::new(FsStore::new(copy.path())),
            copy_layout(),
        )),
        copied,
        exposed.iter().copied(),
    )
}

#[compio::test]
async fn given_a_copy_of_the_first_segment_when_the_origin_is_down_should_serve_it_at_the_same_offsets_and_nothing_past_it()
 {
    let bucket = tempfile::tempdir().unwrap();
    let store = FsStore::new(bucket.path());
    let (_origin_directory, mut origin, manifest) = Box::pin(origin_in(&store)).await;
    let copy = tempfile::tempdir().unwrap();
    let copied = copy_first_segment(&store, &FsStore::new(copy.path()), &manifest).await;
    let (_directory, mut follower) = follower(Rc::new(Unreachable));
    let _ = follower.apply_peer_manifest(&manifest).unwrap();
    follower.set_peer_copy(Some(copy_reads(&copy, &copied, &[])));

    let from_copy = Box::pin(polled(&mut follower, PollingStrategy::offset(0), 10)).await;
    let original = Box::pin(polled(&mut origin, PollingStrategy::offset(0), 2)).await;
    assert_eq!(from_copy, original, "the copy ends with its first segment");
    assert_eq!(from_copy.0, Some(1));

    let past_copy = plan(&mut follower, PollingStrategy::offset(2), 10)
        .execute()
        .await;
    assert_eq!(past_copy.read_error, None);
    assert_eq!(
        past_copy.message_count, 0,
        "a segment the copy lacks is not served yet"
    );

    follower.set_peer_copy(None);
    let without_copy = plan(&mut follower, PollingStrategy::offset(0), 10)
        .execute()
        .await;
    assert!(without_copy.read_error.is_some(), "nothing reads the copy");
}

#[compio::test]
async fn given_a_copy_of_the_first_segment_when_the_origin_answers_should_serve_the_rest_only_once_exposed_and_never_read_the_origin_before()
 {
    let bucket = tempfile::tempdir().unwrap();
    let store = FsStore::new(bucket.path());
    let (_origin_directory, mut origin, manifest) = Box::pin(origin_in(&store)).await;
    let copy = tempfile::tempdir().unwrap();
    let copied = copy_first_segment(&store, &FsStore::new(copy.path()), &manifest).await;
    let peer = Rc::new(RecordingStore::new(FsStore::new(bucket.path())));
    let calls = peer.calls();
    let (_directory, mut follower) = follower(peer);
    let _ = follower.apply_peer_manifest(&manifest).unwrap();
    follower.set_peer_copy(Some(copy_reads(&copy, &copied, &[])));

    let (last, _, _) = Box::pin(polled(&mut follower, PollingStrategy::offset(0), 10)).await;
    let held = Box::pin(polled(&mut follower, PollingStrategy::offset(2), 10)).await;

    assert_eq!(last, Some(1));
    assert_eq!(held.1, 0, "the second segment is not copied yet");
    assert_eq!(calls.all(), [], "nothing read the origin's store");

    let second = manifest.segments[1];
    follower.set_peer_copy(Some(copy_reads(
        &copy,
        &copied,
        &[(second.start_offset, second.end_offset)],
    )));
    let mut read = Box::pin(polled(&mut follower, PollingStrategy::offset(0), 10))
        .await
        .2;
    read.extend(
        Box::pin(polled(&mut follower, PollingStrategy::offset(2), 10))
            .await
            .2,
    );

    let original = Box::pin(polled(&mut origin, PollingStrategy::offset(0), 4)).await;
    assert_eq!(read, original.2);
    assert!(
        !calls.all().is_empty(),
        "the exposed segment came from the origin"
    );
}

#[compio::test]
async fn given_missing_copy_and_exposed_segments_when_polled_should_request_refresh_only_for_the_origin()
 {
    let bucket = tempfile::tempdir().unwrap();
    let (_origin_directory, _origin, manifest) =
        Box::pin(origin_in(&FsStore::new(bucket.path()))).await;
    let empty = tempfile::tempdir().unwrap();
    let (_directory, mut follower) = follower(Rc::new(FsStore::new(empty.path())));
    let _ = follower.apply_peer_manifest(&manifest).unwrap();
    let second = manifest.segments[1];
    let copied = PartitionManifest {
        floor: Some(manifest.segments[0].end_offset),
        segments: vec![manifest.segments[0]],
        ..manifest
    };
    follower.set_peer_copy(Some(copy_reads(
        &empty,
        &copied,
        &[(second.start_offset, second.end_offset)],
    )));
    for (offset, origin) in [(0, false), (second.start_offset, true)] {
        let read = plan(&mut follower, PollingStrategy::offset(offset), 1)
            .execute()
            .await;
        assert_eq!(read.read_error, Some(IggyError::TieredReadFailed));
        assert_eq!(
            read.missing_remote_segment()
                .map(|segment| segment.start_offset),
            origin.then_some(offset),
            "offset {offset}"
        );
    }
}

#[compio::test]
async fn given_a_missing_local_copy_when_switching_to_the_origin_should_not_reuse_the_cached_copy_fault()
 {
    let bucket = tempfile::tempdir().unwrap();
    let (_origin_directory, mut origin, manifest) =
        Box::pin(origin_in(&FsStore::new(bucket.path()))).await;
    let empty = tempfile::tempdir().unwrap();
    let (_directory, mut follower) = follower(Rc::new(FsStore::new(bucket.path())));
    let _ = follower.apply_peer_manifest(&manifest).unwrap();
    let copied = PartitionManifest {
        floor: Some(manifest.segments[0].end_offset),
        segments: vec![manifest.segments[0]],
        ..manifest
    };
    follower.set_peer_copy(Some(copy_reads(&empty, &copied, &[])));

    let copy_miss = plan(&mut follower, PollingStrategy::offset(0), 1)
        .execute()
        .await;
    assert_eq!(copy_miss.read_error, Some(IggyError::TieredReadFailed));
    assert!(copy_miss.missing_remote_segment().is_none());

    // Immediately after switching off the broken local copy, the origin store
    // serves the segment without inheriting the cached local-copy failure.
    follower.set_peer_copy(None);
    let (_, count, messages) = Box::pin(polled(&mut follower, PollingStrategy::offset(0), 2)).await;
    let (_, _, expected) = Box::pin(polled(&mut origin, PollingStrategy::offset(0), 2)).await;
    assert_eq!(count, 2);
    assert_eq!(messages, expected);
}
