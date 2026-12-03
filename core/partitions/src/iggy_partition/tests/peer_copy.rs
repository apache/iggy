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
    PutOptions, SegmentKey, SegmentObject,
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

fn copy_reads(copy: &tempfile::TempDir, copied: &PartitionManifest) -> PeerCopyReads {
    PeerCopyReads::new(
        Rc::new(RemoteSegments::new(
            Rc::new(FsStore::new(copy.path())),
            copy_layout(),
        )),
        copied,
    )
}

#[compio::test]
async fn given_a_copy_of_the_first_segment_when_the_origin_is_down_should_serve_it_at_the_same_offsets_and_refuse_the_rest()
 {
    let bucket = tempfile::tempdir().unwrap();
    let store = FsStore::new(bucket.path());
    let (_origin_directory, mut origin, manifest) = Box::pin(origin_in(&store)).await;
    let copy = tempfile::tempdir().unwrap();
    let copied = copy_first_segment(&store, &FsStore::new(copy.path()), &manifest).await;
    let (_directory, mut follower) = follower(Rc::new(Unreachable));
    let _ = follower.apply_peer_manifest(&manifest).unwrap();
    follower.set_peer_copy(Some(copy_reads(&copy, &copied)));

    let from_copy = Box::pin(polled(&mut follower, PollingStrategy::offset(0), 10)).await;
    let original = Box::pin(polled(&mut origin, PollingStrategy::offset(0), 2)).await;
    assert_eq!(from_copy, original, "the copy ends with its first segment");
    assert_eq!(from_copy.0, Some(1));

    let past_copy = plan(&mut follower, PollingStrategy::offset(2), 10)
        .execute()
        .await;
    assert!(
        past_copy.read_error.is_some(),
        "a segment only the origin holds waits for the origin"
    );

    follower.set_peer_copy(None);
    let without_copy = plan(&mut follower, PollingStrategy::offset(0), 10)
        .execute()
        .await;
    assert!(without_copy.read_error.is_some(), "nothing reads the copy");
}

#[compio::test]
async fn given_a_copy_of_the_first_segment_when_the_origin_answers_should_read_the_rest_from_the_origin()
 {
    let bucket = tempfile::tempdir().unwrap();
    let store = FsStore::new(bucket.path());
    let (_origin_directory, mut origin, manifest) = Box::pin(origin_in(&store)).await;
    let copy = tempfile::tempdir().unwrap();
    let copied = copy_first_segment(&store, &FsStore::new(copy.path()), &manifest).await;
    let (_directory, mut follower) = follower(Rc::new(FsStore::new(bucket.path())));
    let _ = follower.apply_peer_manifest(&manifest).unwrap();
    follower.set_peer_copy(Some(copy_reads(&copy, &copied)));

    let mut read = Vec::new();
    let mut next = 0;
    while next <= manifest.floor.unwrap() {
        let (last, _, bytes) =
            Box::pin(polled(&mut follower, PollingStrategy::offset(next), 10)).await;
        read.extend(bytes);
        next = last.unwrap() + 1;
    }

    let original = Box::pin(polled(&mut origin, PollingStrategy::offset(0), 4)).await;
    assert_eq!(read, original.2);
}
