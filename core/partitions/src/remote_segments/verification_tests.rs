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

use super::tests::{START_OFFSET, entries, log};
use super::*;
use crate::handover::HandoverCutError;
use crate::segment_chain::HashSource;
use bytes::Bytes;
use iggy_object_store::{
    FsStore, InlineTierExecutor, MemoryStore, PutBody, PutOptions, RecordingStore, StoreCall,
    TierJobHandle,
};

async fn store_segment(
    store: &impl ObjectStore,
    layout: &KeyLayout,
    start_offset: u64,
) -> (SegmentRecord, [String; 2]) {
    let body = Bytes::from(crate::iggy_partition::tests::build_segment_record(
        IggyNamespace::new(1, 2, 3),
        start_offset,
    ));
    let record = SegmentRecord {
        start_offset,
        end_offset: start_offset,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        size: body.len() as u64,
        incarnation: 1,
        hash: *blake3::hash(&body).as_bytes(),
        crc32c: crc32c::crc32c(&body),
        source: HashSource::CommitPath,
        starts_after_gap: false,
    };
    let keys = [SegmentObject::Log, SegmentObject::Index].map(|object| {
        layout.segment_key(&SegmentKey {
            prefix: log().key.prefix,
            start_offset,
            object,
        })
    });
    let index = Bytes::from(entries(&[[start_offset, 0, 0]]));
    for (key, bytes) in keys.iter().zip([body, index]) {
        store
            .put(key, PutBody::from_bytes(bytes), &PutOptions::default())
            .await
            .unwrap();
    }
    (record, keys)
}

struct RecordingExecutor<S> {
    inline: InlineTierExecutor<S>,
    classes: Rc<RefCell<Vec<TierJobClass>>>,
}

impl<S: ObjectStore + 'static> TierExecutor for RecordingExecutor<S> {
    type Store = S;

    fn verification_read_budget(&self, size: u64) -> Duration {
        self.inline.verification_read_budget(size)
    }

    fn submit<T, F, Fut>(&self, request: TierJobRequest, job: F) -> TierJobHandle<T>
    where
        T: 'static,
        F: FnOnce(Rc<Self::Store>) -> Fut + 'static,
        Fut: Future<Output = T> + 'static,
    {
        self.classes.borrow_mut().push(request.class());
        self.inline.submit(request, job)
    }
}

async fn with_damaged_filesystem_log(
    classes: &Rc<RefCell<Vec<TierJobClass>>>,
) -> (tempfile::TempDir, RemoteSegments, Vec<SegmentRecord>) {
    let directory = tempfile::tempdir().unwrap();
    let executor = InlineTierExecutor::new(FsStore::new(directory.path()));
    let layout = KeyLayout::new("iggy").unwrap();
    let (first, _) = store_segment(executor.store(), &layout, START_OFFSET).await;
    let (damaged, [key, _]) = store_segment(executor.store(), &layout, START_OFFSET + 1).await;
    let (last, _) = store_segment(executor.store(), &layout, START_OFFSET + 2).await;

    let path = directory.path().join(&key);
    let mut object = std::fs::read(&path).unwrap();
    *object.last_mut().unwrap() ^= 1;
    std::fs::write(path, object).unwrap();
    let meta = ObjectStore::head(executor.store(), &key).await.unwrap();
    assert!(is_recorded_log(&meta, &damaged), "plain HEAD still matches");

    let remote = RemoteSegments::new(
        Rc::new(ExecutorObjects::new(RecordingExecutor {
            inline: executor,
            classes: Rc::clone(classes),
        })),
        layout,
    );
    (directory, remote, vec![first, damaged, last])
}

#[compio::test]
async fn given_a_damaged_filesystem_log_when_offering_should_end_the_stored_front_before_it() {
    let classes = Rc::default();
    let (_directory, remote, records) = with_damaged_filesystem_log(&classes).await;
    let first_offset = records[0].start_offset;
    let checks: Vec<_> = records.into_iter().map(|record| (record, None)).collect();
    assert_eq!(
        remote
            .stored_front(log().key.prefix, &checks, &WalStorage::default())
            .await
            .into_iter()
            .map(|version| version.start_offset)
            .collect::<Vec<_>>(),
        [first_offset]
    );
    assert_eq!(*classes.borrow(), [TierJobClass::SegmentVerification; 2]);
}

#[compio::test]
async fn given_a_damaged_filesystem_log_when_checking_handoff_should_report_its_offset() {
    let classes = Rc::default();
    let (_directory, remote, records) = with_damaged_filesystem_log(&classes).await;
    let damaged = records[1];

    assert_eq!(
        remote
            .check_handover(
                log().key.prefix,
                &records,
                &mut HandoverVersions::default(),
                false
            )
            .await,
        Some(damaged.start_offset)
    );
    assert_eq!(*classes.borrow(), [TierJobClass::SegmentVerification; 2]);
}

#[compio::test]
async fn given_an_unusable_filesystem_index_when_checking_a_cut_should_refuse_the_segment() {
    let directory = tempfile::tempdir().unwrap();
    let store = FsStore::new(directory.path());
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, [_, index]) = store_segment(&store, &layout, START_OFFSET).await;
    let remote = RemoteSegments::new(Rc::new(FsStore::new(directory.path())), layout);
    let prefix = log().key.prefix;
    let mut versions = HandoverVersions::default();

    for (timestamp, position) in [(0, record.size), (0, record.size - 1), (1, 0)] {
        let bad = entries(&[[START_OFFSET, timestamp, position]]);
        store
            .put(&index, PutBody::from_bytes(bad), &PutOptions::default())
            .await
            .unwrap();
        for cut in [false, true] {
            assert_eq!(
                remote
                    .check_handover(prefix, &[record], &mut versions, cut)
                    .await,
                Some(START_OFFSET)
            );
        }
        assert!(versions.segments.is_empty());
    }
}

#[cfg(unix)]
#[compio::test]
async fn given_a_verified_filesystem_pair_when_waiting_should_only_rescan_on_change_or_for_cut() {
    let directory = tempfile::tempdir().unwrap();
    let store = FsStore::new(directory.path());
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, [_, index_key]) = store_segment(&store, &layout, START_OFFSET).await;
    let (added, _) = store_segment(&store, &layout, START_OFFSET + 1).await;
    let classes = Rc::new(RefCell::new(Vec::new()));
    let remote = RemoteSegments::new(
        Rc::new(ExecutorObjects::new(RecordingExecutor {
            inline: InlineTierExecutor::new(FsStore::new(directory.path())),
            classes: Rc::clone(&classes),
        })),
        layout,
    );
    let prefix = log().key.prefix;
    let mut versions = HandoverVersions::default();
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut versions, false)
            .await,
        None
    );
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut versions, false)
            .await,
        None
    );
    assert_eq!(
        *classes.borrow(),
        [
            TierJobClass::SegmentVerification,
            TierJobClass::SegmentVersion
        ]
    );

    // Rewrite the same index bytes: only the filesystem version changes.
    let path = directory.path().join(index_key);
    let replacement = directory.path().join("replacement");
    std::fs::copy(&path, &replacement).unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut versions, false)
            .await,
        None
    );
    assert_eq!(
        &classes.borrow()[2..],
        [
            TierJobClass::SegmentVersion,
            TierJobClass::SegmentVerification
        ]
    );
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut HandoverVersions::default(), true)
            .await,
        None
    );
    assert_eq!(
        classes.borrow().last(),
        Some(&TierJobClass::SegmentVerification)
    );

    classes.borrow_mut().clear();
    assert_eq!(
        remote
            .check_handover(prefix, &[record, added], &mut versions, false)
            .await,
        None
    );
    assert_eq!(
        *classes.borrow(),
        [
            TierJobClass::SegmentVersion,
            TierJobClass::SegmentVerification
        ]
    );
    classes.borrow_mut().clear();
    assert_eq!(
        remote
            .recheck_handover(
                prefix,
                &[record, added],
                &mut versions,
                Duration::from_secs(5)
            )
            .await,
        Ok(())
    );
    assert_eq!(*classes.borrow(), [TierJobClass::SegmentVersion; 2]);
    assert_eq!(
        remote
            .recheck_handover(prefix, &[record, added], &mut versions, Duration::ZERO)
            .await,
        Err(HandoverCutError::Retry)
    );
    classes.borrow_mut().clear();
    let records = [record, added];
    assert_eq!(
        remote
            .check_handover(prefix, &records, &mut versions, true)
            .await,
        None
    );
    assert!(
        classes.borrow().is_empty(),
        "a timeout must retain both body checks"
    );

    std::fs::copy(&path, &replacement).unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    assert_eq!(
        remote
            .recheck_handover(prefix, &records, &mut versions, Duration::from_secs(5))
            .await,
        Err(HandoverCutError::Retry)
    );
    classes.borrow_mut().clear();
    assert_eq!(
        remote
            .check_handover(prefix, &records, &mut versions, true)
            .await,
        None
    );
    assert_eq!(
        *classes.borrow(),
        [TierJobClass::SegmentVerification],
        "only the changed pair needs a body scan"
    );
    assert_eq!(
        remote
            .recheck_handover(prefix, &records, &mut versions, Duration::from_secs(5))
            .await,
        Ok(())
    );

    versions.segments.reserve(64);
    let capacity = versions.segments.capacity();
    assert_eq!(versions.segments.len(), 2);
    assert_eq!(
        remote
            .check_handover(prefix, &[added], &mut versions, false)
            .await,
        None
    );
    assert!(versions.segments.contains_key(&added.start_offset));
    assert!(!versions.segments.contains_key(&record.start_offset));
    assert_eq!(versions.segments.capacity(), capacity);
}

#[compio::test]
async fn given_filesystem_replacements_when_validating_should_match_split_headers_without_range_jobs()
 {
    let directory = tempfile::tempdir().unwrap();
    let store = RecordingStore::new(FsStore::new(directory.path()));
    let calls = store.calls();
    let layout = KeyLayout::new("iggy").unwrap();
    let (mut record, [log_key, index_key]) = store_segment(&store, &layout, START_OFFSET).await;
    let position = 1024 * 1024 - BATCH_HEADER_SIZE / 2;
    let mut body = vec![0; position + BATCH_HEADER_SIZE];
    let mut first = BatchHeader::new(0, 0, position as u64, 1);
    first.base_offset = START_OFFSET;
    first.base_timestamp = 1;
    first.encode_into(&mut body);
    let mut last = BatchHeader::new(0, 0, BATCH_HEADER_SIZE as u64, 1);
    last.base_offset = START_OFFSET + 1;
    last.base_timestamp = 2;
    last.encode_into(&mut body[position..]);
    record.end_offset = last.base_offset;
    record.size = body.len() as u64;
    record.crc32c = crc32c::crc32c(&body);
    let index = |timestamp| {
        PutBody::from_bytes(entries(&[
            [START_OFFSET, 1, 0],
            [START_OFFSET + 1, timestamp, position as u64],
        ]))
    };
    store
        .put(&log_key, PutBody::from_bytes(body), &PutOptions::default())
        .await
        .unwrap();
    store
        .put(&index_key, index(2), &PutOptions::default())
        .await
        .unwrap();
    let executor = InlineTierExecutor::new(store);
    let classes = Rc::new(RefCell::new(Vec::new()));
    let remote = RemoteSegments::new(
        Rc::new(ExecutorObjects::new(RecordingExecutor {
            inline: executor,
            classes: Rc::clone(&classes),
        })),
        layout,
    );
    let prefix = log().key.prefix;
    let versions = remote
        .validate_replacements(prefix, std::iter::once(&record))
        .await
        .unwrap();
    assert_eq!(*classes.borrow(), [TierJobClass::SegmentVerification]);
    assert_eq!(
        &calls.all()[4..],
        [
            StoreCall::Head {
                key: log_key.clone()
            },
            StoreCall::Head {
                key: index_key.clone()
            },
        ]
    );

    let store = FsStore::new(directory.path());
    store
        .put(&index_key, index(3), &PutOptions::default())
        .await
        .unwrap();
    assert_eq!(
        remote
            .recheck_replacements(prefix, START_OFFSET, versions)
            .await,
        Err(START_OFFSET)
    );
    assert_eq!(
        remote
            .validate_replacements(prefix, std::iter::once(&record))
            .await
            .unwrap_err(),
        START_OFFSET
    );
    assert_eq!(
        *classes.borrow(),
        [
            TierJobClass::SegmentVerification,
            TierJobClass::SegmentVersion,
            TierJobClass::SegmentVerification
        ]
    );

    store
        .put(&index_key, index(2), &PutOptions::default())
        .await
        .unwrap();
    let file = directory.path().join(log_key);
    let mut bytes = std::fs::read(&file).unwrap();
    let payload_byte = bytes.len() - usize::try_from(record.size).unwrap() + BATCH_HEADER_SIZE;
    bytes[payload_byte] ^= 1;
    std::fs::write(file, bytes).unwrap();
    assert_eq!(
        remote
            .validate_replacements(prefix, std::iter::once(&record))
            .await
            .unwrap_err(),
        START_OFFSET
    );
}

#[derive(Default)]
struct PendingHeads {
    classes: RefCell<Vec<TierJobClass>>,
}

impl RemoteObjects for PendingHeads {
    fn job_capacity(&self, class: TierJobClass) -> usize {
        if class == TierJobClass::Delete {
            2
        } else {
            assert_eq!(class, TierJobClass::SegmentVerification);
            1
        }
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        panic!("the first HEAD pair has not completed");
    }

    fn eviction_heads<'a>(
        &'a self,
        _log_key: &'a str,
        _index_key: &'a str,
        _size: u64,
        _scope: TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(ObjectMeta, ObjectMeta), ObjectStoreError>> {
        self.classes.borrow_mut().push(TierJobClass::Delete);
        future::pending().boxed_local()
    }

    fn transfer_heads<'a>(
        &'a self,
        _log_key: &'a str,
        _index_key: &'a str,
        _size: u64,
        _scope: TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(ObjectMeta, ObjectMeta), ObjectStoreError>> {
        self.classes
            .borrow_mut()
            .push(TierJobClass::SegmentVerification);
        future::pending().boxed_local()
    }
}

#[compio::test]
async fn given_queued_head_pairs_when_checking_a_batch_should_start_only_configured_capacity() {
    let layout = KeyLayout::new("iggy").unwrap();
    let store = MemoryStore::new();
    let (record, _) = store_segment(&store, &layout, START_OFFSET).await;
    let records = [record; 3];
    let objects = Rc::new(PendingHeads::default());
    let remote = RemoteSegments::new(objects.clone(), layout);
    let prefix = log().key.prefix;

    let mut replacements = Box::pin(remote.validate_replacements(prefix, records.iter()));
    assert!(futures::poll!(replacements.as_mut()).is_pending());
    assert_eq!(*objects.classes.borrow(), [TierJobClass::Delete; 2]);
    drop(replacements);

    objects.classes.borrow_mut().clear();
    let segments = records.map(|record| (record, None));
    let storage = WalStorage::default();
    let mut offer = std::pin::pin!(remote.stored_front(prefix, &segments, &storage));
    assert!(futures::poll!(offer.as_mut()).is_pending());
    assert_eq!(
        *objects.classes.borrow(),
        [TierJobClass::SegmentVerification]
    );
}

#[compio::test]
async fn given_a_local_offer_log_should_sample_remote_and_fall_back_if_local_changes() {
    let store = Rc::new(RecordingStore::new(MemoryStore::new()));
    let calls = store.calls();
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, [log_key, _]) = store_segment(&*store, &layout, START_OFFSET).await;
    let local = tempfile::NamedTempFile::new().unwrap();
    let body = ObjectStore::get_range(&*store, &log_key, 0..record.size)
        .await
        .unwrap()
        .bytes;
    std::fs::write(local.path(), body).unwrap();

    let prefix = log().key.prefix;
    let remote = RemoteSegments::new(store, layout);
    let storage = WalStorage::default();
    let segments = [(record, Some(local.path().to_str().unwrap().to_owned()))];
    for expected in [0..1, 0..record.size] {
        let before = calls.all().len();
        let checked = remote.stored_front(prefix, &segments, &storage).await;
        assert_eq!(checked.len(), 1);
        let all = calls.all();
        let log_reads: Vec<_> = all[before..]
            .iter()
            .filter_map(|call| {
                if let StoreCall::GetRange { key, range } = call
                    && key == &log_key
                {
                    Some(range.clone())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(log_reads, [expected]);
        std::fs::write(local.path(), vec![0; usize::try_from(record.size).unwrap()]).unwrap();
    }
}

#[compio::test]
async fn given_independent_handover_checks_should_share_only_equal_versions() {
    let store = Rc::new(MemoryStore::new());
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, _) = store_segment(&*store, &layout, START_OFFSET).await;
    let remote = RemoteSegments::new(store, layout);
    let prefix = log().key.prefix;
    let mut readiness = HandoverVersions::default();
    let mut cut = HandoverVersions::default();
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut readiness, false)
            .await,
        None
    );
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut cut, true)
            .await,
        None
    );
    let original = &readiness.segments[&START_OFFSET].1;
    assert!(!Rc::ptr_eq(&cut.segments[&START_OFFSET].1, original));
    cut.share_verified_versions(&readiness);
    assert!(Rc::ptr_eq(&cut.segments[&START_OFFSET].1, original));

    let (checked, version) = cut.segments.get_mut(&START_OFFSET).unwrap();
    let mut changed_log = version.log.clone();
    assert!(
        changed_log
            .metadata
            .insert("extra".to_owned(), "changed".to_owned())
            .is_none()
    );
    *version = Rc::new(ReplacementVersion {
        start_offset: checked.start_offset,
        log: changed_log,
        index: version.index.clone(),
    });
    cut.share_verified_versions(&readiness);
    assert!(!Rc::ptr_eq(&cut.segments[&START_OFFSET].1, original));
}

#[compio::test]
async fn given_a_verified_remote_pair_when_probing_again_should_only_recheck_its_versions() {
    let store = RecordingStore::new(MemoryStore::new());
    let calls = store.calls();
    let classes = Rc::default();
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, keys) = store_segment(&store, &layout, START_OFFSET).await;
    let remote = RemoteSegments::new(
        Rc::new(ExecutorObjects::new(RecordingExecutor {
            inline: InlineTierExecutor::new(store),
            classes: Rc::clone(&classes),
        })),
        layout,
    );
    let prefix = log().key.prefix;
    let mut versions = HandoverVersions::default();
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut versions, false)
            .await,
        None
    );
    assert_eq!(
        *classes.borrow(),
        [
            TierJobClass::SegmentVerification,
            TierJobClass::SegmentVerification,
            TierJobClass::SegmentVerification,
            TierJobClass::SegmentVersion,
        ]
    );
    let checked = calls.all().len();
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut versions, false)
            .await,
        None
    );
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut versions, true)
            .await,
        None
    );
    assert_eq!(
        remote
            .recheck_handover(prefix, &[record], &mut versions, Duration::from_secs(5))
            .await,
        Ok(())
    );
    let heads = keys.map(|key| StoreCall::Head { key });
    assert_eq!(&calls.all()[checked..], [heads.clone(), heads].concat());
}

#[compio::test]
async fn given_either_remote_object_replaced_before_cut_should_require_a_new_proof() {
    let store = Rc::new(RecordingStore::new(MemoryStore::new()));
    let calls = store.calls();
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, keys) = store_segment(&*store, &layout, START_OFFSET).await;
    let remote = RemoteSegments::new(store.clone(), layout);
    let prefix = log().key.prefix;
    let heads = keys.clone().map(|key| StoreCall::Head { key });
    for key in keys {
        let mut versions = HandoverVersions::default();
        let before_cut = calls.all().len();
        assert_eq!(
            remote
                .check_handover(prefix, &[record], &mut versions, true)
                .await,
            None
        );
        assert_eq!(
            calls.all()[before_cut..]
                .iter()
                .filter(|call| matches!(call, StoreCall::Head { .. }))
                .cloned()
                .collect::<Vec<_>>(),
            heads
        );
        let object = ObjectStore::get_range(&*store, &key, 0..record.size)
            .await
            .unwrap();
        store
            .put(
                &key,
                PutBody::from_bytes(object.bytes),
                &PutOptions::default(),
            )
            .await
            .unwrap();
        let before_recheck = calls.all().len();
        assert_eq!(
            remote
                .recheck_handover(prefix, &[record], &mut versions, Duration::from_secs(5))
                .await,
            Err(HandoverCutError::Retry)
        );
        assert_eq!(&calls.all()[before_recheck..], &heads);
        assert!(versions.segments.is_empty());
        assert_eq!(
            remote
                .check_handover(prefix, &[record], &mut versions, true)
                .await,
            None
        );
        assert_eq!(
            remote
                .recheck_handover(prefix, &[record], &mut versions, Duration::from_secs(5))
                .await,
            Ok(())
        );
    }
}

#[compio::test]
async fn given_a_missing_index_when_checking_a_cut_should_defer_the_version_recheck() {
    let store = Rc::new(RecordingStore::new(MemoryStore::new()));
    let calls = store.calls();
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, [log_key, index_key]) = store_segment(&*store, &layout, START_OFFSET).await;
    assert!(
        store
            .delete(std::slice::from_ref(&index_key))
            .await
            .unwrap()
            .is_complete()
    );
    let remote = RemoteSegments::new(store.clone(), layout);
    let prefix = log().key.prefix;
    let mut versions = HandoverVersions::default();
    let before = calls.all().len();
    assert_eq!(
        remote
            .check_handover(prefix, &[record], &mut versions, true)
            .await,
        None
    );
    assert_eq!(
        &calls.all()[before..],
        [
            StoreCall::Head {
                key: log_key.clone()
            },
            StoreCall::Head {
                key: index_key.clone()
            },
            StoreCall::Head {
                key: log_key.clone()
            },
            StoreCall::GetRange {
                key: log_key,
                range: 0..record.size
            },
        ]
    );
    let budget = Duration::from_secs(5);
    assert_eq!(
        remote
            .recheck_handover(prefix, &[record], &mut versions, budget)
            .await,
        Ok(())
    );
    store
        .put(
            &index_key,
            PutBody::from_bytes(entries(&[[START_OFFSET, 0, 0]])),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        remote
            .recheck_handover(prefix, &[record], &mut versions, budget)
            .await,
        Err(HandoverCutError::Retry)
    );
    assert!(versions.segments.is_empty());
}

#[compio::test]
async fn given_several_pairs_replaced_before_cut_should_invalidate_them_in_one_pass() {
    let store = Rc::new(MemoryStore::new());
    let layout = KeyLayout::new("iggy").unwrap();
    let (first, [log_key, _]) = store_segment(&*store, &layout, START_OFFSET).await;
    let (second, [_, index_key]) = store_segment(&*store, &layout, START_OFFSET + 2).await;
    let remote = RemoteSegments::new(store.clone(), layout);
    let prefix = log().key.prefix;
    let records = [first, second];
    let mut versions = HandoverVersions::default();
    assert_eq!(
        remote
            .check_handover(prefix, &records, &mut versions, true)
            .await,
        None
    );
    for key in [log_key, index_key] {
        store
            .put(&key, PutBody::from_bytes(vec![0]), &PutOptions::default())
            .await
            .unwrap();
    }
    assert_eq!(
        remote
            .recheck_handover(prefix, &records, &mut versions, Duration::from_secs(5))
            .await,
        Err(HandoverCutError::Retry)
    );
    assert!(versions.segments.is_empty());
}

#[compio::test]
async fn given_a_failed_range_when_verifying_a_segment_should_identify_the_failed_check() {
    let store = Rc::new(MemoryStore::new());
    let layout = KeyLayout::new("iggy").unwrap();
    let (record, [log_key, index_key]) = store_segment(&*store, &layout, START_OFFSET).await;
    let log = ObjectStore::head(&*store, &log_key).await.unwrap();
    let index = ObjectStore::head(&*store, &index_key).await.unwrap();
    let local = tempfile::NamedTempFile::new().unwrap();
    let body = ObjectStore::get_range(&*store, &log_key, 0..record.size)
        .await
        .unwrap();
    std::fs::write(local.path(), &body.bytes).unwrap();
    let storage = WalStorage::default();
    let eviction = SegmentVerification::Eviction(Some((local.path().to_str().unwrap(), &storage)));
    let remote = RemoteSegments::new(store.clone(), layout);

    for (verification, failed_key, expected_stage) in [
        (eviction, &log_key, "reading the remote log sample"),
        (
            SegmentVerification::Offer(None),
            &log_key,
            "reading the remote log range",
        ),
        (
            SegmentVerification::Offer(None),
            &index_key,
            "reading the remote index range",
        ),
    ] {
        let index_read = Cell::new(false);
        let (stage, error) = remote
            .check_ranges(
                verification,
                (&log_key, &log),
                (&index_key, &index),
                &record,
                async |key, range| {
                    if key == failed_key {
                        return Err(ObjectStoreError::Transport("connection reset".to_owned()));
                    }
                    let object = ObjectStore::get_range(&*store, key, range).await?;
                    if key == index_key {
                        index_read.set(true);
                    }
                    Ok(object)
                },
            )
            .await
            .unwrap_err();
        assert_eq!(stage, expected_stage);
        assert!(matches!(error, ObjectStoreError::Transport(_)));
        if matches!(verification, SegmentVerification::Eviction(_)) {
            assert!(index_read.get());
        }
    }
}

#[compio::test]
async fn given_an_index_inside_a_payload_when_confirming_a_remote_pair_should_refuse_it() {
    let store = Rc::new(MemoryStore::new());
    let layout = KeyLayout::new("iggy").unwrap();
    let (mut record, [log_key, index_key]) = store_segment(&*store, &layout, START_OFFSET).await;
    let mut body = vec![0; 3 * BATCH_HEADER_SIZE];
    let mut first = BatchHeader::new(0, 0, (2 * BATCH_HEADER_SIZE) as u64, 1);
    first.base_offset = START_OFFSET;
    first.encode_into(&mut body);
    let mut second = BatchHeader::new(0, 0, BATCH_HEADER_SIZE as u64, 1);
    second.base_offset = START_OFFSET + 1;
    second.base_timestamp = 7;
    second.encode_into(&mut body[BATCH_HEADER_SIZE..]);
    second.encode_into(&mut body[2 * BATCH_HEADER_SIZE..]);
    record.end_offset = second.base_offset;
    record.size = body.len() as u64;
    record.crc32c = crc32c::crc32c(&body);
    record.hash = *blake3::hash(&body).as_bytes();
    let local = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(local.path(), &body).unwrap();
    store
        .put(&log_key, PutBody::from_bytes(body), &PutOptions::default())
        .await
        .unwrap();
    let remote = RemoteSegments::new(store.clone(), layout);
    let prefix = log().key.prefix;
    for (offset, timestamp, position) in [
        (second.base_offset, 7, BATCH_HEADER_SIZE),
        (first.base_offset, 7, 2 * BATCH_HEADER_SIZE),
        (second.base_offset, 8, 2 * BATCH_HEADER_SIZE),
    ] {
        let bad = entries(&[[offset, timestamp, position as u64]]);
        store
            .put(&index_key, PutBody::from_bytes(bad), &PutOptions::default())
            .await
            .unwrap();
        assert!(
            !remote
                .confirms_eviction(
                    prefix,
                    &record,
                    Some((local.path().to_str().unwrap(), &WalStorage::default()))
                )
                .await
        );
        let offered = remote
            .stored_front(
                prefix,
                &[(record, Some(local.path().to_str().unwrap().to_owned()))],
                &WalStorage::default(),
            )
            .await;
        assert_eq!(offered.len(), 0);
        assert_eq!(
            remote
                .check_handover(prefix, &[record], &mut HandoverVersions::default(), true)
                .await,
            Some(START_OFFSET)
        );
        assert_eq!(
            remote
                .validate_replacements(prefix, std::iter::once(&record))
                .await
                .unwrap_err(),
            START_OFFSET
        );
    }
}

#[derive(Default)]
struct StalledVerification {
    scopes: RefCell<Vec<TierScopeToken>>,
    progress: RefCell<Option<VerificationProgress>>,
}

impl RemoteObjects for StalledVerification {
    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        panic!("this check must use the provider's verification");
    }

    fn indexed_segment_heads<'a>(
        &'a self,
        _log_key: &'a str,
        _index_key: &'a str,
        _record: &SegmentRecord,
        progress: VerificationProgress,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<(ObjectMeta, ObjectMeta)>, ObjectStoreError>> {
        self.scopes.borrow_mut().push(scope);
        *self.progress.borrow_mut() = Some(progress);
        future::pending().boxed_local()
    }

    fn verification_read_budget(&self, _size: u64) -> Duration {
        Duration::from_secs(2)
    }
}

#[derive(Default)]
struct ExpiringRuntime(RefCell<Vec<(Duration, oneshot::Sender<()>)>>);

impl ReadRuntime for ExpiringRuntime {
    fn now(&self) -> Instant {
        CompioRuntime.now()
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'_, ()> {
        let (expire, timer) = oneshot::channel();
        self.0.borrow_mut().push((duration, expire));
        timer.map(drop).boxed_local()
    }

    fn spawn(&self, _future: LocalBoxFuture<'static, ()>) {
        panic!("this check must not spawn its own task");
    }
}

#[compio::test]
async fn given_a_slow_indexed_scan_when_checking_handoff_should_extend_only_while_it_advances() {
    let objects = Rc::new(StalledVerification::default());
    let runtime = Rc::new(ExpiringRuntime::default());
    let layout = KeyLayout::new("iggy").unwrap();
    let store = MemoryStore::new();
    let (first, _) = store_segment(&store, &layout, START_OFFSET).await;
    let (second, _) = store_segment(&store, &layout, START_OFFSET + 1).await;
    let remote = RemoteSegments::new(objects.clone(), layout).with_runtime(runtime.clone());

    let records = [first, second];
    let mut versions = HandoverVersions::default();
    let mut checking =
        Box::pin(remote.check_handover(log().key.prefix, &records, &mut versions, false));
    assert!(futures::poll!(checking.as_mut()).is_pending());
    assert_eq!(objects.scopes.borrow().len(), 1);
    let progress = objects.progress.borrow().clone().unwrap();
    for end in [1, 2, 3] {
        progress.read_through(end);
        let (window, expire) = runtime.0.borrow_mut().pop().unwrap();
        assert_eq!(window, STORED_SEGMENT_HEAD_TIMEOUT + Duration::from_secs(2));
        expire.send(()).unwrap();
        assert!(futures::poll!(checking.as_mut()).is_pending());
        assert_eq!(objects.scopes.borrow().len(), 1);
    }
    // An attempt re-reading bytes already verified has made no net progress.
    progress.read_through(2);
    let (budget, expire) = runtime.0.borrow_mut().pop().unwrap();
    assert_eq!(budget, STORED_SEGMENT_HEAD_TIMEOUT + Duration::from_secs(2));

    expire.send(()).unwrap();
    assert_eq!(checking.await, Some(START_OFFSET));
    assert!(runtime.0.borrow().is_empty());
    let scopes = objects.scopes.borrow();
    assert_eq!(scopes.len(), 1);
    assert!(scopes[0].is_cancelled());
}
