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

/// Keep the first entry's offset and timestamp, but point it at batch 1.
async fn stale_entry(store: &MemoryStore) -> IggyIndex {
    let first = stored_batch(store, 0).await;
    let second = stored_batch(store, first.batch_length).await;
    assert_eq!((first.base_offset, second.base_offset), (0, 1));
    IggyIndex::new(first.base_offset, first.base_timestamp, first.batch_length)
}

#[compio::test]
async fn given_a_stale_local_index_when_polling_remote_should_retry_without_skipping_a_batch() {
    for remote_index_present in [true, false] {
        let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
        let entry = stale_entry(&store).await;
        if !remote_index_present {
            assert!(
                store
                    .delete(&[object_key(0, SegmentObject::Index)])
                    .await
                    .unwrap()
                    .is_complete()
            );
        }
        attach(&mut partition, store);
        Box::pin(evict_sealed(&mut partition, directory.path())).await;
        let path = index_path(directory.path(), 0);
        std::fs::write(&path, IggyIndexCache::serialize(&entry)).unwrap();
        let strategy = PollingStrategy::offset(0);
        let first = plan(&mut partition, strategy);
        assert!(first.reads_remote());
        // Exercise both the resident cache and the file-backed interval.
        let first = if remote_index_present {
            first.execute().await
        } else {
            first.execute_with_limit(1, usize::MAX).await
        };
        assert_eq!(first.message_count(), 0);
        assert_eq!(first.last_matching_offset(), None);
        assert!(first.fragments.is_empty());
        assert_eq!(first.read_error, Some(IggyError::TransientNotAccepted));

        let retry = plan(&mut partition, strategy).execute().await;
        assert_eq!(u64::from(retry.message_count()), RECEIVER_OPS);
        assert_eq!(accepted(&mut partition, retry), local[0]);
        let repaired = IggyIndexReader::new(path.to_str().unwrap()).await.unwrap();
        assert_eq!(
            repaired.load_first().await.unwrap(),
            Some(IggyIndex {
                position: 0,
                ..entry
            })
        );
    }
}

#[compio::test]
async fn given_a_stale_local_index_and_a_damaged_log_when_rebuilding_should_preserve_the_fault() {
    let (directory, mut partition, store, _) = Box::pin(uploaded_partition()).await;
    let entry = stale_entry(&store).await;
    attach(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let log = object_key(0, SegmentObject::Log);
    let mut damaged = ObjectStore::get_range(&*store, &log, 0..u64::MAX)
        .await
        .unwrap()
        .bytes
        .to_vec();
    // The hinted position still names batch 1. Batch 0 has a bad checksum.
    damaged[usize::try_from(entry.position).unwrap() - 1] ^= 1;
    replace_bytes(&store, &log, damaged).await;
    assert!(
        store
            .delete(&[object_key(0, SegmentObject::Index)])
            .await
            .unwrap()
            .is_complete()
    );

    let path = index_path(directory.path(), 0);
    let stale = IggyIndexCache::serialize(&entry);
    std::fs::write(&path, &stale).unwrap();
    let strategy = PollingStrategy::offset(0);
    assert_eq!(
        Box::pin(failed(&mut partition, strategy)).await,
        IggyError::TransientNotAccepted
    );
    for _ in 0..2 {
        assert_eq!(
            Box::pin(failed(&mut partition, strategy)).await,
            IggyError::TieredReadFailed
        );
    }
    assert_eq!(std::fs::read(path).unwrap(), stale);
}

/// Hold the first log GET with the stale entry until another reader has repaired the index.
struct HoldFirstRead {
    store: Rc<MemoryStore>,
    release: RefCell<Option<oneshot::Receiver<()>>>,
}
impl RemoteObjects for HoldFirstRead {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move {
            let release = self.release.borrow_mut().take();
            if let Some(release) = release {
                assert_eq!(key, object_key(0, SegmentObject::Log));
                release.await.unwrap();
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
async fn given_a_poll_using_the_old_entry_when_another_poll_repairs_it_should_retry() {
    let (directory, mut partition, store, local) = Box::pin(uploaded_partition()).await;
    let entry = stale_entry(&store).await;
    attach(&mut partition, store.clone());
    Box::pin(evict_sealed(&mut partition, directory.path())).await;
    let (release, gate) = oneshot::channel();
    let objects = Rc::new(HoldFirstRead {
        store,
        release: RefCell::new(Some(gate)),
    });
    attach(&mut partition, objects.clone());
    std::fs::write(
        index_path(directory.path(), 0),
        IggyIndexCache::serialize(&entry),
    )
    .unwrap();

    let strategy = PollingStrategy::offset(0);
    let mut older = Box::pin(plan(&mut partition, strategy).execute());
    while objects.release.borrow().is_some() {
        assert!(futures::poll!(older.as_mut()).is_pending());
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
        Box::pin(failed(&mut partition, strategy)).await,
        IggyError::TransientNotAccepted
    );
    assert_eq!(Box::pin(polled(&mut partition, strategy)).await, local[0]);

    release.send(()).unwrap();
    let late = older.await;
    assert_eq!(late.message_count(), 0);
    assert_eq!(late.read_error, Some(IggyError::TransientNotAccepted));
    assert_eq!(Box::pin(polled(&mut partition, strategy)).await, local[0]);
}
