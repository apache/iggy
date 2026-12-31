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

use std::ops::Range;

use futures::StreamExt;
use iggy_object_store::{DeleteOutcome, ListPage, ListRequest, ObjectMeta, ObjectRange, PutMode};
use journal::partition_journal::PREPARE_BYTES_MAX;
use tempfile::TempDir;

use super::*;

/// The middle batch spans a put piece. A stride of two leaves its entry out
/// and places the second hint beyond the first piece the store can take.
async fn sparse_upload() -> (TempDir, SegmentUpload, [IggyIndex; 2]) {
    let (directory, mut partition) = Box::pin(tiered_partition(&[], 0)).await;
    let mut records = segment_records(4);
    records[1] =
        build_segment_record_with_payload(partition.namespace(), 0, Bytes::from(vec![7; 2 << 20]));
    assert!(size_of::<PrepareHeader>() + records[1].len() <= PREPARE_BYTES_MAX);
    let size = IggyByteSize::from(
        records[..3]
            .iter()
            .map(|record| record.len() as u64)
            .sum::<u64>(),
    );
    partition.runtime_options.segment_size = Some(size);
    partition.log.active_segment_mut().max_size = size;
    Box::pin(commit_records(&mut partition, 1, &records)).await;
    let next = partition.next_segment_upload().unwrap();
    assert_eq!((next.record.start_offset, next.record.end_offset), (0, 2));
    let log = std::fs::read(&next.log_path).unwrap();
    let first = BatchHeader::decode(&log).unwrap();
    let middle = BatchHeader::decode(&log[first.total_size()..]).unwrap();
    let third_at = first.total_size() + middle.total_size();
    let third = BatchHeader::decode(&log[third_at..]).unwrap();
    assert_eq!(third_at + third.total_size(), log.len());
    let entries = [
        IggyIndex::new(first.base_offset, first.base_timestamp, 0),
        IggyIndex::new(third.base_offset, third.base_timestamp, third_at as u64),
    ];
    (directory, next, entries)
}

fn index_bytes(entries: [IggyIndex; 2]) -> Vec<u8> {
    entries.iter().flat_map(IggyIndexCache::serialize).collect()
}

#[compio::test]
async fn given_sparse_local_hints_when_uploading_should_bind_only_exact_batch_entries() {
    let (_directory, next, [first, third]) = Box::pin(sparse_upload()).await;
    let store = MemoryStore::new();
    for wrong in [
        IggyIndex {
            position: third.position + 1,
            ..third
        },
        IggyIndex {
            offset: third.offset - 1,
            ..third
        },
        IggyIndex {
            timestamp: third.timestamp - 1,
            ..third
        },
    ] {
        std::fs::write(&next.index_path, index_bytes([first, wrong])).unwrap();
        let failure = upload(&store, &next).await.unwrap_err();
        assert!(
            matches!(failure, UploadError::MediaFault { .. }),
            "{wrong:?}: {failure}"
        );
        assert!(store.is_empty(), "{wrong:?}");
    }

    let valid = index_bytes([first, third]);
    std::fs::write(&next.index_path, &valid).unwrap();
    upload(&store, &next).await.unwrap();
    assert_eq!(
        object(&store, &key(0, SegmentObject::Log)).await,
        std::fs::read(&next.log_path).unwrap()
    );
    let index_key = key(0, SegmentObject::Index);
    assert_eq!(object(&store, &index_key).await, valid);
    assert_eq!(
        SegmentMetadata::try_from(&store.head(&index_key).await.unwrap().metadata).unwrap(),
        SegmentMetadata::from(&next.record)
    );
}

#[compio::test]
async fn given_an_index_starting_at_the_second_batch_when_uploading_should_allow_identical_entries()
{
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let log = std::fs::read(&next.log_path).unwrap();
    let first = BatchHeader::decode(&log).unwrap();
    let second = BatchHeader::decode(&log[first.total_size()..]).unwrap();
    let entry = IggyIndex::new(
        second.base_offset,
        second.base_timestamp,
        first.batch_length,
    );

    for wrong in [
        IggyIndex {
            offset: entry.offset + 1,
            ..entry
        },
        IggyIndex {
            timestamp: entry.timestamp + 1,
            ..entry
        },
    ] {
        let store = MemoryStore::new();
        std::fs::write(&next.index_path, index_bytes([entry, wrong])).unwrap();
        assert!(matches!(
            upload(&store, &next).await,
            Err(UploadError::MediaFault { .. })
        ));
        assert!(store.is_empty());
    }

    for copies in [1, 1025] {
        let store = MemoryStore::new();
        let valid = IggyIndexCache::serialize(&entry).repeat(copies);
        std::fs::write(&next.index_path, &valid).unwrap();
        upload(&store, &next).await.unwrap();
        // A retry verifies the existing pair, including repeated historical hints.
        upload(&store, &next).await.unwrap();
        let key = key(next.record.start_offset, SegmentObject::Index);
        assert_eq!(object(&store, &key).await, valid);
        assert_eq!(
            SegmentMetadata::try_from(&store.head(&key).await.unwrap().metadata).unwrap(),
            SegmentMetadata::from(&next.record)
        );
    }
}

/// `MemoryStore` checks `IfAbsent` after consuming the body. This provider can
/// instead refuse the existing log before it polls the body or after one piece.
struct ExistingLog {
    inner: MemoryStore,
    log_key: String,
    take_first_piece: bool,
    refusals: Cell<usize>,
    unreadable_index: Option<String>,
}

impl ObjectStore for ExistingLog {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        if key == self.log_key {
            assert_eq!(options.mode, PutMode::IfAbsent);
            if self.take_first_piece {
                let len = body.len();
                let piece = body.into_pieces().next().await.unwrap().unwrap();
                assert!(!piece.is_empty() && (piece.len() as u64) < len);
            }
            self.refusals.set(self.refusals.get() + 1);
            return Err(ObjectStoreError::PreconditionFailed {
                key: key.to_owned(),
            });
        }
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
        if self.unreadable_index.as_deref() == Some(key) {
            return Err(ObjectStoreError::Auth("index HEAD returned 403".to_owned()));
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
async fn given_an_early_log_precondition_failure_when_repairing_a_hint_should_check_the_unread_batches_once()
 {
    let (_directory, next, [first, third]) = Box::pin(sparse_upload()).await;
    let index_key = key(0, SegmentObject::Index);
    let valid = index_bytes([first, third]);
    let wrong = index_bytes([
        first,
        IggyIndex::new(third.offset, third.timestamp - 1, third.position),
    ]);
    let binding = SegmentMetadata::from(&next.record);
    let scope = iggy_object_store::TierScope::new();
    for take_first_piece in [false, true] {
        for legacy in [false, true] {
            let pace = Rc::new(RecordingPace::default());
            let uploader = uploader(ExistingLog {
                inner: MemoryStore::new(),
                log_key: key(0, SegmentObject::Log),
                take_first_piece,
                refusals: Cell::new(0),
                unreadable_index: None,
            })
            .with_pace(pace.clone());
            let store = uploader.executor().store();
            std::fs::write(&next.index_path, &valid).unwrap();
            upload(&store.inner, &next).await.unwrap();
            if legacy {
                put(&store.inner, &index_key, valid[..IGGY_INDEX_SIZE].to_vec()).await;
            } else {
                let deleted = store
                    .inner
                    .delete(std::slice::from_ref(&index_key))
                    .await
                    .unwrap();
                assert!(deleted.failed.is_empty());
            }
            let original = store.head(&index_key).await.ok();
            assert_eq!(original.is_some(), legacy);
            let retry = || {
                uploader.upload(
                    next.clone(),
                    scope.token(),
                    crate::WalStorage::new(next.disk_io),
                )
            };

            std::fs::write(&next.index_path, &wrong).unwrap();
            let failure = retry().await.unwrap().unwrap_err();
            assert!(
                matches!(failure, UploadError::MediaFault { .. }),
                "{failure}"
            );
            assert_eq!(store.refusals.get(), 1);
            assert_eq!(store.head(&index_key).await.ok(), original);

            pace.asked.borrow_mut().clear();
            std::fs::write(&next.index_path, &valid).unwrap();
            retry().await.unwrap().unwrap();
            assert_eq!(store.refusals.get(), 2);
            let asked = pace.asked.take();
            assert!(asked.len() > 1);
            assert_eq!(asked.iter().sum::<u64>(), next.record.size);
            assert_eq!(object(&store.inner, &index_key).await, valid);
            assert_eq!(
                SegmentMetadata::try_from(&store.head(&index_key).await.unwrap().metadata).unwrap(),
                binding
            );
        }
    }
}

#[compio::test]
async fn given_a_forbidden_index_head_when_uploading_should_create_only_if_absent() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let index_key = key(next.record.start_offset, SegmentObject::Index);
    let store = ExistingLog {
        inner: MemoryStore::new(),
        log_key: key(next.record.start_offset, SegmentObject::Log),
        take_first_piece: false,
        refusals: Cell::new(0),
        unreadable_index: Some(index_key.clone()),
    };
    upload(&store.inner, &next).await.unwrap();
    let deleted = store
        .inner
        .delete(std::slice::from_ref(&index_key))
        .await
        .unwrap();
    assert!(deleted.failed.is_empty());

    upload_segment(&store, &layout(), &next).await.unwrap();
    assert_eq!(
        object(&store.inner, &index_key).await,
        std::fs::read(&next.index_path).unwrap()
    );

    let before = store.inner.head(&index_key).await.unwrap();
    let error = upload_segment(&store, &layout(), &next).await.unwrap_err();
    assert!(
        matches!(error, UploadError::Store(ObjectStoreError::Contended { key }) if key == index_key)
    );
    assert_eq!(store.inner.head(&index_key).await.unwrap(), before);
}
