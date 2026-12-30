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
use crate::inspection::{RemoteMismatch, verify_remote_segments};
use iggy_object_store::{FsStore, ReadOnlyStore};

#[compio::test]
async fn given_only_the_index_is_missing_when_installing_should_replace_overlapping_local_bytes() {
    let (_directory, mut origin, memory) = Box::pin(tiered_origin_with_store()).await;
    assert_eq!(locations(&origin)[2], SegmentLocation::Local);
    let bucket = tempfile::tempdir().unwrap();
    let store = Rc::new(Box::pin(copy_store_to_filesystem(&memory, bucket.path())).await);
    let index_key = object_key(4, SegmentObject::Index);
    assert!(
        store
            .delete(std::slice::from_ref(&index_key))
            .await
            .unwrap()
            .is_complete()
    );
    attach(&mut origin, store.clone());
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [6]);

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(commit_records(&mut receiver, 1, &segment_records(5))).await;
    let log = config.get_messages_path(1, 1, 0, 0);
    assert_eq!(receiver.log.active_segment().end_offset, 4);
    assert!(Path::new(&log).exists());
    attach(&mut receiver, store.clone());

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    assert!(!Path::new(&log).exists());
    assert_eq!(locations(&receiver)[2], SegmentLocation::Remote);
    assert_eq!(extents(&receiver), extents(&origin));
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(4), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(4), 1));

    let records = [receiver.sealed_segment_record(4).unwrap()];
    let layout = layout();
    let inspection_store = Rc::new(ReadOnlyStore::new(FsStore::foreign(bucket.path())));
    let check = || verify_remote_segments(&inspection_store, &layout, PREFIX, &records);
    let index_path = bucket.path().join(&index_key);
    let log_path = bucket.path().join(object_key(4, SegmentObject::Log));
    let before = std::fs::read(&log_path).unwrap();
    assert_eq!(check().await.unwrap(), 1);
    assert!(!index_path.exists());
    assert_eq!(std::fs::read(&log_path).unwrap(), before);

    let mut damaged = before;
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&log_path, damaged).unwrap();
    assert!(matches!(
        check().await,
        Err(RemoteMismatch::IndexRebuild {
            start_offset: 4,
            ..
        })
    ));
    assert!(!index_path.exists());
}

#[compio::test]
async fn given_an_equal_length_remote_body_change_when_inspecting_should_refuse_the_segment() {
    let (_directory, origin, memory) = Box::pin(tiered_origin_with_store()).await;
    let bucket = tempfile::tempdir().unwrap();
    drop(Box::pin(copy_store_to_filesystem(&memory, bucket.path())).await);
    let store = Rc::new(ReadOnlyStore::new(FsStore::foreign(bucket.path())));
    let start_offset = ORIGIN_SEALED[2];
    let records = [origin.sealed_segment_record(start_offset).unwrap()];
    let layout = layout();
    let inspect = || verify_remote_segments(&store, &layout, PREFIX, &records);
    assert_eq!(inspect().await.unwrap(), 1);

    for object in [SegmentObject::Log, SegmentObject::Index] {
        let key = object_key(start_offset, object);
        let path = bucket.path().join(&key);
        let meta = ObjectStore::head(&*store, &key).await.unwrap();
        let original = std::fs::read(&path).unwrap();
        let mut changed = original.clone();
        *changed.last_mut().unwrap() ^= 1;
        std::fs::write(&path, &changed).unwrap();

        let held = ObjectStore::head(&*store, &key).await.unwrap();
        assert_eq!(held.size, meta.size);
        assert_eq!(held.crc32c, meta.crc32c);
        assert_eq!(held.etag, meta.etag);
        assert_eq!(held.metadata, meta.metadata);
        let RemoteMismatch::IndexedVerification {
            start_offset: refused,
            source: ObjectStoreError::Malformed(reason),
        } = inspect().await.unwrap_err()
        else {
            panic!("expected a malformed body for {key}");
        };
        assert_eq!(refused, start_offset);
        assert!(reason.contains(key.as_str()), "{reason}");
        assert_eq!(std::fs::read(&path).unwrap(), changed);

        std::fs::write(&path, original).unwrap();
        assert_eq!(inspect().await.unwrap(), 1);
    }
}
