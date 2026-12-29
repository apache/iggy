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

use super::eviction::{
    KEEP_NOTHING, chain_records, evict, reboot, reboot_at, reboot_with, store_for_eviction,
    tiered_partition_on_disk,
};
use super::floor_eviction::apply;
use super::linked_append::hand_over;
use super::migration_import::{client_send, commit_all, fence_import, import_partition};
use super::remote_poll::{attach, layout, polled_all};
use super::segment_chain::{PREFIX, tiered_partition};
use super::*;
use crate::iggy_index::IGGY_INDEX_SIZE;
use crate::state_transfer::ChunkHasher;
use crate::tiered_floor::{ADVANCE_TIERED_FLOOR, AdvanceTieredFloor};
use crate::{
    Divergence, ExecutorUploader, LinkedGap, LocalEnvelope, SegmentLocation, SegmentUpload,
    SegmentUploader, StoredSegment, UploadDemand, UploadError, UploadPace, upload_segment,
};
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_common::{IggyExpiry, IggyTimestamp};
use iggy_object_store::{
    FsStore, InlineTierExecutor, MemoryStore, ObjectStore, ObjectStoreError, PutBody, PutMode,
    PutOptions, PutOutcome, RecordingStore, SegmentKey, SegmentMetadata, SegmentObject, StoreCall,
    TierJobCancelled, UserMetadata,
};
use server_common::disk_io::{BLOCK_SIZE, DataFile, DiskIo, direct_test_supported};
use std::cell::{Cell, RefCell};
use std::time::Duration;

mod local_index;

fn key(start_offset: u64, object: SegmentObject) -> String {
    layout().segment_key(&SegmentKey {
        prefix: PREFIX,
        start_offset,
        object,
    })
}

async fn object(store: &MemoryStore, key: &str) -> Vec<u8> {
    store
        .get_range(key, 0..u64::MAX)
        .await
        .unwrap()
        .bytes
        .to_vec()
}

async fn put(store: &impl ObjectStore, key: &str, bytes: Vec<u8>) {
    store
        .put(key, PutBody::from_bytes(bytes), &PutOptions::default())
        .await
        .unwrap();
}

async fn upload(store: &MemoryStore, upload: &SegmentUpload) -> Result<StoredSegment, UploadError> {
    upload_segment(store, &layout(), upload).await
}

fn flip_last_byte(path: &str) {
    let mut bytes = std::fs::read(path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(path, bytes).unwrap();
}

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_an_injected_read_fault_when_uploading_a_healthy_segment_should_leave_the_store_empty()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (upload, scope, _) = partition.begin_segment_upload().unwrap();
    let uploader = uploader(MemoryStore::new());
    for path in [&upload.index_path, &upload.log_path] {
        let storage = crate::WalStorage::Injected(Rc::new(FailingPathStorage(path.into())));
        let result = uploader
            .upload(upload.clone(), scope.clone(), storage)
            .await;
        assert!(matches!(result, Ok(Err(UploadError::Io(_)))), "{result:?}");
        assert!(uploader.executor().store().is_empty());
    }
}

#[compio::test]
async fn given_direct_io_when_uploading_a_padded_sealed_segment_should_send_only_the_recorded_bytes()
 {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    if !direct_test_supported(directory.path()).await {
        return;
    }
    partition.set_disk_io(DiskIo::Direct);
    let next = partition.next_segment_upload().unwrap();
    let expected = std::fs::read(&next.log_path).unwrap();
    let file = compio::fs::OpenOptions::new()
        .write(true)
        .open(&next.log_path)
        .await
        .unwrap();
    let padded = next.record.size.next_multiple_of(BLOCK_SIZE as u64);
    assert!(padded > next.record.size);
    file.set_len(padded).await.unwrap();
    file.sync_all().await.unwrap();
    DiskIo::Direct.drop_cached(&file).await.unwrap();

    let store = MemoryStore::new();
    upload(&store, &next).await.unwrap();
    let log_key = key(next.record.start_offset, SegmentObject::Log);
    assert_eq!(object(&store, &log_key).await, expected);
    let data = DataFile::open(&next.log_path, DiskIo::Direct)
        .await
        .unwrap();
    assert_eq!(data.cached_pages().unwrap(), 0);
}

#[compio::test]
async fn given_sealed_segments_when_the_primary_uploads_should_store_each_oldest_first() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let store = MemoryStore::new();
    let mut uploaded = Vec::new();

    while let Some(next) = partition.next_segment_upload() {
        upload(&store, &next).await.unwrap();
        let log_key = key(next.record.start_offset, SegmentObject::Log);
        assert_eq!(
            object(&store, &log_key).await,
            std::fs::read(&next.log_path).unwrap()
        );
        assert_eq!(
            object(&store, &key(next.record.start_offset, SegmentObject::Index)).await,
            std::fs::read(&next.index_path).unwrap()
        );
        let held = store.head(&log_key).await.unwrap();
        assert_eq!(held.crc32c, Some(next.record.crc32c));
        let metadata = SegmentMetadata::try_from(&held.metadata).unwrap();
        assert_eq!(
            (
                metadata.start_offset,
                metadata.end_offset,
                metadata.size,
                metadata.hash
            ),
            (
                next.record.start_offset,
                next.record.end_offset,
                next.record.size,
                next.record.hash
            )
        );
        uploaded.push(partition.note_segment_uploaded(&next.record));
    }

    // The active segment is not sealed, so it stays out. The second segment
    // has no advance while the first one's has not moved the floor.
    let advances: Vec<_> = uploaded
        .iter()
        .map(|advance| advance.map(|advance| (advance.start, advance.up_to)))
        .collect();
    assert_eq!(advances, [Some((0, 1)), None]);
    assert_eq!(store.len(), 4);
    assert_eq!(
        partition
            .log
            .segments()
            .iter()
            .map(|segment| segment.location)
            .collect::<Vec<_>>(),
        [
            SegmentLocation::Uploaded,
            SegmentLocation::Uploaded,
            SegmentLocation::Local
        ]
    );
}

#[compio::test]
async fn given_an_upload_and_its_advance_when_the_segment_is_evicted_should_poll_the_same_bytes() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let local = Box::pin(polled_all(&mut partition)).await;
    let store = Rc::new(MemoryStore::new());
    attach(&mut partition, store.clone());
    partition.set_local_envelope(Some(KEEP_NOTHING));

    let mut op = 100;
    while let Some(next) = partition.next_segment_upload() {
        upload(&store, &next).await.unwrap();
        let advance = partition.note_segment_uploaded(&next.record).unwrap();
        Box::pin(apply(&mut partition, op, advance)).await;
        op += 1;
    }

    assert_eq!(partition.tiered_floor(), Some(3));
    assert_eq!(
        partition
            .log
            .segments()
            .iter()
            .filter(|segment| segment.location == SegmentLocation::Remote)
            .count(),
        2
    );
    assert_eq!(Box::pin(polled_all(&mut partition)).await, local);
}

#[compio::test]
async fn given_a_damaged_log_when_uploading_should_fail_and_leave_no_object() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let store = MemoryStore::new();
    let next = partition.next_segment_upload().unwrap();
    flip_last_byte(&next.log_path);

    assert!(matches!(
        upload(&store, &next).await,
        Err(UploadError::MediaFault {
            start_offset: 0,
            ..
        })
    ));
    assert!(store.is_empty());
}

const BATCH_LENGTH_OFFSET: usize = 32;

fn batch_length(log: &[u8], batch_at: usize) -> u64 {
    let at = batch_at + BATCH_LENGTH_OFFSET;
    u64::from_le_bytes(log[at..at + 8].try_into().unwrap())
}

/// A length that reaches past the segment cannot be waited for: the bytes up
/// to it are the rest of the file.
#[compio::test]
async fn given_a_batch_length_beyond_the_segment_when_uploading_should_fail_at_its_header() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let store = MemoryStore::new();
    let next = partition.next_segment_upload().unwrap();
    let log = std::fs::read(&next.log_path).unwrap();
    let second_at = usize::try_from(batch_length(&log, 0)).unwrap();
    assert!((second_at as u64) < next.record.size, "two batches");

    for (batch_at, length) in [
        (0, next.record.size + 1),
        (second_at, next.record.size - second_at as u64 + 1),
        (second_at, u64::MAX),
    ] {
        let mut damaged = log.clone();
        let at = batch_at + BATCH_LENGTH_OFFSET;
        damaged[at..at + 8].copy_from_slice(&length.to_le_bytes());
        std::fs::write(&next.log_path, damaged).unwrap();

        let failure = upload(&store, &next).await.unwrap_err();

        assert!(
            matches!(
                failure,
                UploadError::MediaFault {
                    reason: "a batch is longer than a batch can be",
                    ..
                }
            ),
            "{failure}"
        );
    }
    assert!(store.is_empty());
}

/// Batches that each match their checksum can still be other batches than
/// the ones consensus committed, which only the recorded hash shows.
#[compio::test]
async fn given_a_log_of_valid_batches_that_is_not_the_recorded_one_when_uploading_should_fail() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let store = MemoryStore::new();
    let recorded = partition.next_segment_upload().unwrap();

    for other in [
        SegmentUpload {
            record: crate::segment_chain::SegmentRecord {
                hash: [1; 32],
                ..recorded.record
            },
            ..recorded.clone()
        },
        SegmentUpload {
            record: crate::segment_chain::SegmentRecord {
                crc32c: !recorded.record.crc32c,
                ..recorded.record
            },
            ..recorded.clone()
        },
    ] {
        let failure = upload(&store, &other).await.unwrap_err();
        assert!(
            matches!(
                failure,
                UploadError::MediaFault {
                    reason: "its bytes hash to something else",
                    ..
                }
            ),
            "{failure}"
        );
    }
    assert!(store.is_empty());
}

/// A record hashed from disk matches whatever the disk held, so only the
/// batch checksums can tell that the bytes are not what was committed.
#[compio::test]
async fn given_a_log_damaged_before_its_hash_from_disk_when_uploading_should_fail_on_its_batch() {
    let config = repair_config();
    let (directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    let batch_len = build_segment_record(partition.namespace(), 0).len() as u64;
    let segment_size = IggyByteSize::from(BATCHES_PER_SEGMENT * batch_len);
    partition.runtime_options.segment_size = Some(segment_size);
    partition.log.active_segment_mut().max_size = segment_size;
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    Box::pin(commit_records(
        &mut partition,
        1,
        &segment_records(RECEIVER_OPS),
    ))
    .await;
    flip_last_byte(
        &directory
            .path()
            .join(format!("{:020}.log", 0))
            .to_string_lossy(),
    );
    partition.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    let store = MemoryStore::new();
    let next = partition.next_segment_upload().unwrap();

    let failure = upload(&store, &next).await.unwrap_err();

    assert!(
        matches!(
            failure,
            UploadError::MediaFault {
                reason: "a batch does not match its checksum",
                ..
            }
        ),
        "{failure}"
    );
    assert!(!failure.is_transient());
    assert!(store.is_empty());
}

#[compio::test]
async fn given_an_index_that_does_not_describe_the_segment_when_uploading_should_send_nothing() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let index = std::fs::read(&next.index_path).unwrap();
    let mut past_the_segment = index.clone();
    let position = past_the_segment.len() - 8;
    past_the_segment[position..].copy_from_slice(&next.record.size.to_le_bytes());

    for damaged in [
        index[..index.len() - 1].to_vec(),
        Vec::new(),
        past_the_segment,
    ] {
        std::fs::write(&next.index_path, damaged).unwrap();
        let store = MemoryStore::new();
        assert!(matches!(
            upload(&store, &next).await,
            Err(UploadError::MediaFault { .. })
        ));
        assert!(store.is_empty());
    }
}

#[compio::test]
async fn given_objects_in_the_store_when_uploading_should_accept_its_own_and_refuse_others() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let log_key = key(0, SegmentObject::Log);
    let index_key = key(0, SegmentObject::Index);

    // A retry, or a new primary repeating the upload, meets its own objects.
    let store = MemoryStore::new();
    upload(&store, &next).await.unwrap();
    upload(&store, &next).await.unwrap();

    // Whole entries alone cannot identify the log behind a legacy hint.
    let store = MemoryStore::new();
    put(&store, &index_key, vec![0; IGGY_INDEX_SIZE * 3]).await;
    upload(&store, &next).await.unwrap();
    let expected = std::fs::read(&next.index_path).unwrap();
    assert_eq!(object(&store, &index_key).await, expected);
    let hint = store.head(&index_key).await.unwrap();
    assert_eq!(
        SegmentMetadata::try_from(&hint.metadata).unwrap(),
        SegmentMetadata::from(&next.record)
    );

    // A replica may use a different index stride for the same log.
    let sparse = expected[..IGGY_INDEX_SIZE].to_vec();
    store
        .put(
            &index_key,
            PutBody::from_bytes(sparse.clone()),
            &PutOptions {
                metadata: hint.metadata,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let before = store.head(&index_key).await.unwrap();
    upload(&store, &next).await.unwrap();
    assert_eq!(store.head(&index_key).await.unwrap(), before);
    assert_eq!(object(&store, &index_key).await, sparse);

    let store = MemoryStore::new();
    put(&store, &index_key, vec![0; IGGY_INDEX_SIZE + 1]).await;
    let failure = upload(&store, &next).await.unwrap_err();
    let divergence = Divergence::IndexEntries {
        stored: IGGY_INDEX_SIZE as u64 + 1,
    };
    assert!(
        matches!(&failure, UploadError::Diverged { key, divergence: held }
            if *key == index_key && *held == divergence),
        "{failure}"
    );
    assert_eq!(
        failure.to_string(),
        format!("the store holds a different object under {index_key:?}: {divergence}")
    );

    // Other bytes under the log key, of the same size or not, are a divergence.
    let log = std::fs::read(&next.log_path).unwrap();
    let mut same_size = log.clone();
    same_size[0] ^= 0xff;
    for other in [same_size, log[..log.len() - 1].to_vec()] {
        let store = MemoryStore::new();
        put(&store, &log_key, other.clone()).await;
        let failure = upload(&store, &next).await.unwrap_err();
        assert!(
            matches!(&failure, UploadError::Diverged { key, .. } if *key == log_key),
            "{failure}"
        );
        assert!(!failure.is_transient());
        assert_eq!(object(&store, &log_key).await, other);
        assert_eq!(store.len(), 1, "the index did not follow a refused log");
    }

    // The same bytes under metadata that describes the segment otherwise are
    // a divergence too, except for the largest timestamp, which replicas can
    // recover otherwise.
    let recorded = SegmentMetadata::from(&next.record);
    let described = [
        (
            "max_timestamp",
            SegmentMetadata {
                max_timestamp: recorded.max_timestamp + 1,
                ..recorded
            },
        ),
        (
            "size",
            SegmentMetadata {
                size: recorded.size + 1,
                ..recorded
            },
        ),
        (
            "start_timestamp",
            SegmentMetadata {
                start_timestamp: recorded.start_timestamp + 1,
                ..recorded
            },
        ),
        (
            "end_timestamp",
            SegmentMetadata {
                end_timestamp: recorded.end_timestamp + 1,
                ..recorded
            },
        ),
        (
            "starts_after_gap",
            SegmentMetadata {
                starts_after_gap: !recorded.starts_after_gap,
                ..recorded
            },
        ),
    ];
    let recorded_log = log[..usize::try_from(next.record.size).unwrap()].to_vec();
    for (field, metadata) in described {
        let store = MemoryStore::new();
        let options = PutOptions {
            metadata: UserMetadata::from(&metadata),
            crc32c: Some(next.record.crc32c),
            ..PutOptions::default()
        };
        store
            .put(
                &log_key,
                PutBody::from_bytes(recorded_log.clone()),
                &options,
            )
            .await
            .unwrap();

        let outcome = upload(&store, &next).await;

        if field == "max_timestamp" {
            assert!(outcome.is_ok(), "{field}: {outcome:?}");
            // A reader takes the index only under the metadata of its log.
            let index = store.head(&index_key).await.unwrap();
            assert_eq!(SegmentMetadata::try_from(&index.metadata), Ok(metadata));
        } else {
            assert!(
                matches!(
                    &outcome,
                    Err(UploadError::Diverged {
                        key,
                        divergence: Divergence::Metadata,
                    }) if *key == log_key
                ),
                "{field}: {outcome:?}"
            );
        }
    }
}

#[compio::test]
async fn given_a_fresh_upload_when_storing_both_objects_should_confirm_the_log_after_publishing_its_hint()
 {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let store = RecordingStore::new(MemoryStore::new());

    upload_segment(&store, &layout(), &next).await.unwrap();

    let log = key(0, SegmentObject::Log);
    let index = key(0, SegmentObject::Index);
    assert!(matches!(store.calls().all().as_slice(), [
        StoreCall::Put { key: put_log, .. }, StoreCall::Head { key: head_index },
        StoreCall::Put { key: put_index, .. }, StoreCall::Head { key: head_log },
    ] if [put_log, head_log] == [&log; 2] && [head_index, put_index] == [&index; 2]));
}

#[compio::test]
async fn given_a_stale_bound_index_when_uploading_should_replace_it_and_advance_the_floor() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let uploader = uploader(RecordingStore::new(MemoryStore::new()));
    let store = uploader.executor().store();
    let (next, scope, attempt) = partition.begin_segment_upload().unwrap();
    upload_segment(store, &layout(), &next).await.unwrap();
    let log_key = key(next.record.start_offset, SegmentObject::Log);
    let index_key = key(next.record.start_offset, SegmentObject::Index);
    let log = store.head(&log_key).await.unwrap();
    let stale = store_stale_bound_index(store, &next).await;
    let before = store.calls().all().len();

    let outcome = uploader
        .upload(next.clone(), scope, partition.storage())
        .await;
    assert!(matches!(&outcome, Ok(Ok(_))), "{outcome:?}");
    let advance = partition
        .finish_segment_upload(attempt, &next.record, &outcome)
        .unwrap();
    assert_eq!((advance.start, advance.up_to), (0, 1));
    Box::pin(apply(&mut partition, 100, advance)).await;
    assert_eq!(partition.tiered_floor(), Some(1));

    let calls = store.calls().all();
    let calls = &calls[before..];
    let repair = calls
        .iter()
        .position(|call| {
            matches!(call, StoreCall::Put { key, mode: PutMode::IfMatch(etag) }
            if key == &index_key && etag == &stale.etag)
        })
        .expect("missing conditional index repair");
    let pair_read = calls[..repair]
        .iter()
        .position(|call| matches!(call, StoreCall::GetRange { key, .. } if key == &index_key))
        .expect("missing stale index read");
    assert!(
        calls[pair_read + 1..repair].iter().any(|call| {
            matches!(call, StoreCall::GetRange { key, range }
            if key == &log_key && *range == (0..next.record.size))
        }),
        "missing independent full log read: {calls:?}"
    );
    assert!(
        calls[repair + 1..]
            .iter()
            .any(|call| { matches!(call, StoreCall::Head { key } if key == &log_key) }),
        "missing log confirmation after the repair: {calls:?}"
    );
    assert_eq!(store.head(&log_key).await.unwrap(), log);
    let expected = std::fs::read(&next.index_path).unwrap();
    assert_eq!(
        store
            .get_range(&index_key, 0..u64::MAX)
            .await
            .unwrap()
            .bytes
            .as_ref(),
        expected
    );
}

async fn store_stale_bound_index(
    store: &impl ObjectStore,
    upload: &SegmentUpload,
) -> iggy_object_store::ObjectMeta {
    let log = std::fs::read(&upload.log_path).unwrap();
    let position = BatchHeader::decode(&log).unwrap().total_size();
    let second = BatchHeader::decode(&log[position..]).unwrap();
    let stale = IggyIndexCache::serialize(&IggyIndex::new(
        second.base_offset,
        second.base_timestamp ^ 1,
        position as u64,
    ));
    let index_key = key(upload.record.start_offset, SegmentObject::Index);
    let _put = store
        .put(
            &index_key,
            PutBody::from_bytes(stale),
            &PutOptions {
                metadata: iggy_object_store::UserMetadata::from(&SegmentMetadata::from(
                    &upload.record,
                )),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    store.head(&index_key).await.unwrap()
}

#[compio::test]
async fn given_a_matching_sparse_index_when_uploading_should_accept_it_without_replacing_it() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (next, scope, attempt) = partition.begin_segment_upload().unwrap();
    let log = std::fs::read(&next.log_path).unwrap();
    let position = BatchHeader::decode(&log).unwrap().total_size();
    let second = BatchHeader::decode(&log[position..]).unwrap();
    let log_key = key(next.record.start_offset, SegmentObject::Log);
    let index_key = key(next.record.start_offset, SegmentObject::Index);
    let sparse = IggyIndexCache::serialize(&IggyIndex::new(
        second.base_offset,
        second.base_timestamp,
        position as u64,
    ));
    assert_ne!(sparse, std::fs::read(&next.index_path).unwrap());

    let uploader = uploader(RecordingStore::new(MemoryStore::new()));
    let store = uploader.executor().store();
    let binding = PutOptions {
        metadata: iggy_object_store::UserMetadata::from(&SegmentMetadata::from(&next.record)),
        ..PutOptions::default()
    };
    upload_segment(store, &layout(), &next).await.unwrap();
    let _put = store
        .put(&index_key, PutBody::from_bytes(sparse.clone()), &binding)
        .await
        .unwrap();
    let outcome = uploader
        .upload(next.clone(), scope, partition.storage())
        .await;
    let advance = partition
        .finish_segment_upload(attempt, &next.record, &outcome)
        .unwrap();
    assert_eq!((advance.start, advance.up_to), (0, 1));

    let calls = store.calls().all();
    let verification = calls
        .rsplit(|call| matches!(call, StoreCall::Put { .. }))
        .next()
        .unwrap();
    assert!(matches!(verification, [
        StoreCall::Head { key: initial_log }, StoreCall::Head { key: binding_index },
        StoreCall::GetRange { key: read_log, range: log_range },
        StoreCall::GetRange { key: read_index, range: index_range },
        StoreCall::Head { key: final_log }, StoreCall::Head { key: final_index },
    ] if [initial_log, read_log, final_log] == [&log_key; 3]
        && [binding_index, read_index, final_index] == [&index_key; 3]
        && *log_range == (0..next.record.size) && *index_range == (0..sparse.len() as u64)));
    assert_eq!(
        store
            .get_range(&index_key, 0..sparse.len() as u64)
            .await
            .unwrap()
            .bytes
            .as_ref(),
        sparse
    );
}

#[compio::test]
async fn given_a_damaged_filesystem_log_when_retrying_an_upload_should_refuse_the_stored_pair() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let bucket = tempfile::tempdir().unwrap();
    let store = RecordingStore::new(FsStore::new(bucket.path()));
    upload_segment(&store, &layout(), &next).await.unwrap();
    upload_segment(&store, &layout(), &next).await.unwrap();
    let log_key = key(next.record.start_offset, SegmentObject::Log);
    let held = store.head(&log_key).await.unwrap();
    // The stored CRC in the file header survives an in-place change to the body.
    flip_last_byte(bucket.path().join(&log_key).to_str().unwrap());
    assert_eq!(store.head(&log_key).await.unwrap().crc32c, held.crc32c);

    assert!(matches!(
        upload_segment(&store, &layout(), &next).await,
        Err(UploadError::Store(ObjectStoreError::Malformed(_)))
    ));
    assert!(
        !store
            .calls()
            .all()
            .iter()
            .any(|call| matches!(call, StoreCall::GetRange { .. }))
    );
}

#[compio::test]
async fn given_a_stale_hint_and_a_damaged_remote_log_when_uploading_should_keep_the_hint() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let bucket = tempfile::tempdir().unwrap();
    let store = RecordingStore::new(FsStore::new(bucket.path()));
    upload_segment(&store, &layout(), &next).await.unwrap();
    let log_key = key(next.record.start_offset, SegmentObject::Log);
    let index_key = key(next.record.start_offset, SegmentObject::Index);
    let stale = store_stale_bound_index(&store, &next).await;
    flip_last_byte(bucket.path().join(&log_key).to_str().unwrap());
    let before = store.calls().mutations().len();

    assert!(matches!(
        upload_segment(&store, &layout(), &next).await,
        Err(UploadError::Diverged { key, divergence: Divergence::Hash }) if key == log_key
    ));
    assert_eq!(store.head(&index_key).await.unwrap(), stale);
    assert_eq!(
        store.calls().mutations()[before..],
        [StoreCall::Put {
            key: log_key,
            mode: PutMode::IfAbsent,
        }]
    );
}

#[compio::test]
async fn given_a_stale_bound_index_in_a_filesystem_store_when_uploading_should_replace_it() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();
    let bucket = tempfile::tempdir().unwrap();
    let store = RecordingStore::new(FsStore::new(bucket.path()));
    upload_segment(&store, &layout(), &next).await.unwrap();
    let index_key = key(next.record.start_offset, SegmentObject::Index);
    let stale = store_stale_bound_index(&store, &next).await;

    upload_segment(&store, &layout(), &next).await.unwrap();

    assert_eq!(
        store.calls().mutations().last(),
        Some(&StoreCall::Put {
            key: index_key.clone(),
            mode: PutMode::IfMatch(stale.etag),
        })
    );
    let repaired = store.get_range(&index_key, 0..u64::MAX).await.unwrap();
    assert_eq!(
        repaired.bytes.as_ref(),
        std::fs::read(&next.index_path).unwrap()
    );
}

#[compio::test]
async fn given_a_segment_that_cannot_upload_when_asking_for_the_next_should_not_skip_past_it() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let contradicting = AdvanceTieredFloor {
        start: 0,
        up_to: 1,
        hash: [9; 32],
    };
    Box::pin(apply(&mut partition, 100, contradicting)).await;
    // The floor passed the first segment, so the second is next.
    assert_eq!(
        partition.next_segment_upload().unwrap().record.start_offset,
        2
    );

    // A segment above the floor that an advance contradicted blocks the rest.
    let contradicting = AdvanceTieredFloor {
        start: 0,
        up_to: 2,
        hash: [9; 32],
    };
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.next_segment_upload().unwrap();
    assert_eq!(first.record.start_offset, 0);
    partition.note_segment_uploaded(&first.record);
    assert_eq!(
        partition.next_segment_upload().unwrap().record.start_offset,
        2
    );
    Box::pin(apply(&mut partition, 100, contradicting)).await;
    assert_eq!(partition.tiered_floor(), Some(2));
    assert_eq!(partition.next_segment_upload(), None);
}

/// A store that refuses every put, and keeps the CRC32C the last one came
/// with.
#[derive(Default)]
struct Refusing {
    crc32c: std::cell::Cell<Option<u32>>,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the store refuses every call at once and never waits"
)]
impl ObjectStore for Refusing {
    async fn put(
        &self,
        _: &str,
        _: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        self.crc32c.set(options.crc32c);
        Err(ObjectStoreError::Unavailable("503".to_owned()))
    }

    async fn get_range(
        &self,
        key: &str,
        _: std::ops::Range<u64>,
    ) -> Result<iggy_object_store::ObjectRange, ObjectStoreError> {
        Err(ObjectStoreError::NotFound {
            key: key.to_owned(),
        })
    }

    async fn head(&self, key: &str) -> Result<iggy_object_store::ObjectMeta, ObjectStoreError> {
        Err(ObjectStoreError::NotFound {
            key: key.to_owned(),
        })
    }

    async fn delete(
        &self,
        _: &[String],
    ) -> Result<iggy_object_store::DeleteOutcome, ObjectStoreError> {
        Err(ObjectStoreError::Unavailable("503".to_owned()))
    }

    async fn list(
        &self,
        _: &iggy_object_store::ListRequest<'_>,
    ) -> Result<iggy_object_store::ListPage, ObjectStoreError> {
        Err(ObjectStoreError::Unavailable("503".to_owned()))
    }
}

#[compio::test]
async fn given_a_store_outage_when_uploading_should_report_a_failure_worth_a_retry() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let next = partition.next_segment_upload().unwrap();

    let store = Refusing::default();
    let failure = upload_segment(&store, &layout(), &next).await.unwrap_err();

    assert!(matches!(failure, UploadError::Store(_)), "{failure}");
    assert!(failure.is_transient());
    // The store is told what the bytes must hash to, so bytes that changed
    // after the check are refused there.
    assert_eq!(store.crc32c.get(), Some(next.record.crc32c));
}

fn uploader<S: ObjectStore + 'static>(store: S) -> crate::ExecutorUploader<InlineTierExecutor<S>> {
    crate::ExecutorUploader::new(InlineTierExecutor::new(store), layout())
}

fn local_starts(partition: &IggyPartition<IggyMessageBus>) -> Vec<u64> {
    partition
        .log
        .segments()
        .iter()
        .filter(|segment| segment.sealed && segment.location == SegmentLocation::Local)
        .map(|segment| segment.start_offset)
        .collect()
}

#[compio::test]
async fn given_a_primary_when_uploads_run_should_keep_one_in_flight_and_yield_each_advance() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    assert!(partition.consensus.is_primary(), "the fixture is a primary");
    let uploader = uploader(MemoryStore::new());

    let (first, scope, attempt) = partition.begin_segment_upload().unwrap();
    assert_eq!(first.record.start_offset, 0);
    assert!(
        partition.begin_segment_upload().is_none(),
        "one upload at a time"
    );
    let outcome = uploader
        .upload(first.clone(), scope, partition.storage())
        .await;
    assert!(matches!(
        outcome,
        Ok(Ok(StoredSegment {
            larger_max_timestamp: None
        }))
    ));

    let advance = partition
        .finish_segment_upload(attempt, &first.record, &outcome)
        .unwrap();
    assert_eq!((advance.start, advance.up_to), (0, 1));
    assert_eq!(advance.hash, first.record.hash);
    // A result that arrives twice is not an upload this partition waits for.
    assert_eq!(
        partition.finish_segment_upload(attempt, &first.record, &outcome),
        None
    );

    assert!(
        partition.begin_segment_upload().is_none(),
        "the next upload waits for the first advance"
    );
    Box::pin(apply(&mut partition, 100, advance)).await;
    let (second, _scope, _attempt) = partition.begin_segment_upload().unwrap();
    assert_eq!(second.record.start_offset, 2);
}

#[compio::test]
async fn given_an_upload_that_fails_when_it_finishes_should_offer_the_segment_again() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let uploader = uploader(Refusing::default());

    let (first, scope, attempt) = partition.begin_segment_upload().unwrap();
    let outcome = uploader
        .upload(first.clone(), scope, partition.storage())
        .await;
    assert!(matches!(&outcome, Ok(Err(failure)) if failure.is_transient()));

    assert_eq!(
        partition.finish_segment_upload(attempt, &first.record, &outcome),
        None
    );
    assert_eq!(local_starts(&partition), [0, 2]);
    let (again, _scope, _attempt) = partition.begin_segment_upload().unwrap();
    assert_eq!(again, first);
}

#[compio::test]
async fn given_a_cancelled_upload_when_its_result_arrives_should_not_advance() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first, scope, attempt) = partition.begin_segment_upload().unwrap();

    partition.cancel_segment_upload();

    assert!(scope.is_cancelled());
    assert_eq!(
        partition.finish_segment_upload(attempt, &first.record, &Ok(Ok(StoredSegment::default()))),
        None
    );
    assert_eq!(local_starts(&partition), [0, 2]);

    // A job submitted under the cancelled scope does not end as an upload.
    let outcome = uploader(MemoryStore::new())
        .upload(first, scope, partition.storage())
        .await;
    assert!(outcome.is_err());
}

#[compio::test]
async fn given_a_replica_that_lost_primacy_when_scanned_should_cancel_its_upload_and_start_none() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first, scope, attempt) = partition.begin_segment_upload().unwrap();

    // The next view's primary is another replica.
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(!partition.consensus.is_primary());

    assert!(partition.begin_segment_upload().is_none());
    assert!(
        scope.is_cancelled(),
        "the scan stops the demoted replica's job"
    );
    assert_eq!(
        partition.finish_segment_upload(attempt, &first.record, &Ok(Ok(StoredSegment::default()))),
        None
    );
    assert_eq!(local_starts(&partition), [0, 2]);
}

#[compio::test]
async fn given_an_upload_that_ends_after_primacy_moved_when_it_finishes_should_not_advance() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first, _scope, attempt) = partition.begin_segment_upload().unwrap();
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);

    // No scan ran in between, so the result is still the awaited one.
    assert_eq!(
        partition.finish_segment_upload(attempt, &first.record, &Ok(Ok(StoredSegment::default()))),
        None
    );
    assert_eq!(local_starts(&partition), [0, 2]);
}

/// Make the fixture's primary, of three, the primary of view 3. The log of
/// that view ends with `advance`, which the primary of view 1 prepared and
/// the other replicas committed. This replica holds it but has not applied
/// it.
async fn lead_behind_view_start(
    partition: &mut IggyPartition<IggyMessageBus>,
    advance: AdvanceTieredFloor,
) {
    const BACKUP_VIEW: u32 = 1;
    const LEADING_VIEW: u32 = 3;
    partition.register_builtin_state_machines().unwrap();
    let head = partition.consensus.sequencer().current_sequence();
    let op = head + 1;
    let parent = partition.consensus.last_prepare_checksum();
    let incarnation = partition.created_revision();
    let prepare = command_prepare_of(op, parent, ADVANCE_TIERED_FLOOR.0, &advance.encode())
        .transmute_header(|mut header, next: &mut PrepareHeader| {
            header.view = BACKUP_VIEW;
            header.replica = 1;
            header.commit = head;
            header.timestamp = op;
            header.partition_incarnation = incarnation;
            header.checksum = header.identity_checksum();
            *next = header;
        });
    partition.consensus.set_view(BACKUP_VIEW);
    partition.consensus.set_log_view(BACKUP_VIEW);
    Box::pin(partition.on_replicate(prepare.clone())).await;
    assert_eq!(partition.consensus.sequencer().current_sequence(), op);

    let suffix = bytemuck::bytes_of(prepare.header()).to_vec();
    let size = size_of::<iggy_binary_protocol::DoViewChangeHeader>() + suffix.len();
    let mut dvc = Message::<iggy_binary_protocol::GenericHeader>::new(size);
    dvc.as_mut_slice()[size_of::<iggy_binary_protocol::DoViewChangeHeader>()..]
        .copy_from_slice(&suffix);
    let group = partition.consensus.group();
    let dvc = dvc.transmute_header(|_, header: &mut iggy_binary_protocol::DoViewChangeHeader| {
        header.command = Command::DoViewChange;
        header.size = u32::try_from(size).unwrap();
        header.group = group;
        header.cluster = TEST_CLUSTER;
        header.view = LEADING_VIEW;
        header.log_view = BACKUP_VIEW;
        header.replica = 1;
        header.op = op;
        header.commit = op;
        header.present_bitset = 0b1;
    });
    partition.consensus.handle_do_view_change(
        consensus::PlaneKind::Partitions,
        dvc.header(),
        &dvc.as_slice()[size_of::<iggy_binary_protocol::DoViewChangeHeader>()..],
    );
    assert!(partition.consensus.is_primary_elect());
    partition.consensus.settle_view_log_proof();
    let _ = partition
        .consensus
        .start_pending_view(consensus::PlaneKind::Partitions);
    assert!(partition.consensus.is_primary() && partition.consensus.is_normal());
    assert_eq!(partition.consensus.commit_min(), head);
    assert_eq!(partition.consensus.commit_max(), op);
    assert!(!partition.state_machines_current());
}

/// The advance that tells every replica the store holds the segment in
/// `record`, as the primary that stored it builds it.
fn stored_by_another_primary(record: &crate::segment_chain::SegmentRecord) -> AdvanceTieredFloor {
    AdvanceTieredFloor {
        start: record.start_offset,
        up_to: record.end_offset,
        hash: record.hash,
    }
}

/// A primary acts on the floor only once it applied every command committed
/// before its view started: its own floor is stale until then.
#[compio::test]
async fn given_a_primary_behind_its_view_start_when_beginning_an_upload_should_start_none_until_applied()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.sealed_segment_record(0).unwrap();
    Box::pin(lead_behind_view_start(
        &mut partition,
        stored_by_another_primary(&first),
    ))
    .await;

    assert_eq!(
        partition
            .begin_segment_upload()
            .map(|(upload, _, _)| upload.record.start_offset),
        None
    );

    Box::pin(partition.commit_journal(&repair_config())).await;
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
    assert!(partition.state_machines_current());
    assert_eq!(partition.tiered_floor(), Some(first.end_offset));
    let (next, _scope, _attempt) = partition.begin_segment_upload().unwrap();
    assert_eq!(next.record.start_offset, 2);
}

/// The upload ran on while this replica lost primacy and led again, and no
/// pass in between cancelled it.
#[compio::test]
async fn given_a_primary_behind_its_view_start_when_its_upload_finishes_should_not_advance() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first, _scope, attempt) = partition.begin_segment_upload().unwrap();
    Box::pin(lead_behind_view_start(
        &mut partition,
        stored_by_another_primary(&first.record),
    ))
    .await;

    assert_eq!(
        partition.finish_segment_upload(attempt, &first.record, &Ok(Ok(StoredSegment::default()))),
        None
    );
    assert_eq!(local_starts(&partition), [0, 2]);
}

/// The advance of a stored upload was lost, and another primary committed
/// the same one before this replica led again. A timed pass that resends it
/// from the floor held before the view start applies resends a stale one,
/// which the command handler refuses.
#[compio::test]
async fn given_a_stored_upload_when_its_primary_leads_again_behind_the_view_start_should_owe_no_advance()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first, _scope, attempt) = partition.begin_segment_upload().unwrap();
    let lost = partition
        .finish_segment_upload(attempt, &first.record, &Ok(Ok(StoredSegment::default())))
        .unwrap();
    Box::pin(lead_behind_view_start(&mut partition, lost)).await;

    assert_eq!(partition.pending_floor_advance(), None);

    Box::pin(partition.commit_journal(&repair_config())).await;
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
    assert!(partition.state_machines_current());
    assert_eq!(partition.tiered_floor(), Some(first.record.end_offset));
    assert_eq!(partition.pending_floor_advance(), None);
}

fn regain_primacy(partition: &mut IggyPartition<IggyMessageBus>) {
    while !partition.consensus.is_primary() {
        let view = partition.consensus.view() + 1;
        partition.consensus.set_view(view);
    }
}

/// The segment of a cancelled upload is started again, so its first offset
/// names both attempts.
#[compio::test]
async fn given_a_replaced_upload_when_the_cancelled_one_finishes_should_leave_the_replacement_in_flight()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first, cancelled_scope, cancelled) = partition.begin_segment_upload().unwrap();
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(partition.begin_segment_upload().is_none());
    regain_primacy(&mut partition);
    let (again, scope, replacement) = partition.begin_segment_upload().unwrap();
    assert_eq!(again, first);
    assert_ne!(replacement, cancelled);
    assert!(cancelled_scope.is_cancelled());

    for late in [Err(TierJobCancelled), Ok(Ok(StoredSegment::default()))] {
        assert_eq!(
            partition.finish_segment_upload(cancelled, &first.record, &late),
            None
        );
        assert_eq!(partition.segment_upload_attempt(), Some(replacement));
        assert!(!scope.is_cancelled(), "the replacement still runs");
        assert_eq!(local_starts(&partition), [0, 2]);
    }

    let advance = partition
        .finish_segment_upload(
            replacement,
            &again.record,
            &Ok(Ok(StoredSegment::default())),
        )
        .unwrap();
    assert_eq!((advance.start, advance.up_to), (0, 1));
}

/// Advances that do not commit leave the stored segments above the floor,
/// where every search for the next upload would walk them again.
#[compio::test]
async fn given_stored_segments_above_a_floor_that_trails_when_asking_for_the_next_should_start_after_them()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.next_segment_upload().unwrap();

    partition.note_segment_uploaded(&first.record);

    assert_eq!(partition.tiered_floor(), None);
    assert_eq!(
        partition.upload_cursor.map(u64::from),
        Some(first.record.end_offset + 1)
    );
    assert_eq!(partition.slot_after_uploaded(), 1);
    let second = partition.next_segment_upload().unwrap();
    assert_eq!(second.record.start_offset, 2);
    partition.note_segment_uploaded(&second.record);
    assert_eq!(partition.slot_after_uploaded(), 2);
    assert_eq!(partition.next_segment_upload(), None);
}

/// A segment list rebuilt from disk marks every segment local.
#[compio::test]
async fn given_a_stored_segment_that_is_local_again_when_asking_for_the_next_should_offer_it() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.next_segment_upload().unwrap();
    partition.note_segment_uploaded(&first.record);
    assert_eq!(
        partition.next_segment_upload().unwrap().record.start_offset,
        2
    );

    partition.log.segments_mut()[0].location = SegmentLocation::Local;

    assert_eq!(partition.next_segment_upload(), Some(first));
}

#[compio::test]
async fn given_a_segment_stored_out_of_turn_when_asking_for_the_next_should_offer_the_older_one() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.next_segment_upload().unwrap();
    let later = partition.sealed_segment_record(2).unwrap();

    partition.note_segment_uploaded(&later);

    assert_eq!(partition.next_segment_upload(), Some(first));
}

#[compio::test]
async fn given_a_replica_that_lost_primacy_when_it_leads_again_should_search_from_the_floor() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.next_segment_upload().unwrap();
    partition.note_segment_uploaded(&first.record);
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);

    assert!(partition.begin_segment_upload().is_none());

    assert_eq!(partition.upload_cursor, None);
}

#[compio::test]
async fn given_no_uploaded_segment_when_asking_for_the_pending_advance_should_have_none() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;

    assert_eq!(partition.pending_floor_advance(), None);

    // An upload in flight has stored nothing yet.
    let _started = partition.begin_segment_upload().unwrap();
    assert_eq!(partition.pending_floor_advance(), None);
}

#[compio::test]
async fn given_uploaded_segments_when_the_floor_trails_should_owe_the_oldest_advance_until_it_passes()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.next_segment_upload().unwrap().record;
    let first_advance = partition.note_segment_uploaded(&first).unwrap();
    assert_eq!(partition.pending_floor_advance(), Some(first_advance));

    let second = partition.next_segment_upload().unwrap().record;
    partition.note_segment_uploaded(&second);
    assert_eq!(
        partition.pending_floor_advance(),
        Some(first_advance),
        "the oldest uploaded segment goes first"
    );

    Box::pin(apply(&mut partition, 100, first_advance)).await;
    assert_eq!(
        partition.pending_floor_advance(),
        Some(AdvanceTieredFloor {
            start: second.start_offset,
            up_to: second.end_offset,
            hash: second.hash,
        })
    );

    let second_advance = partition.pending_floor_advance().unwrap();
    Box::pin(apply(&mut partition, 101, second_advance)).await;
    assert_eq!(partition.tiered_floor(), Some(second.end_offset));
    assert_eq!(partition.pending_floor_advance(), None);
}

/// An advance carries the hash of one segment. One that also covered an
/// earlier stored segment would move the floor past it unconfirmed, and no
/// replica could ever evict it or anything after it.
#[compio::test]
async fn given_an_uploaded_segment_whose_advance_was_refused_when_a_later_upload_finishes_should_build_no_advance_over_it()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    partition.set_local_envelope(Some(KEEP_NOTHING));
    let first = partition.next_segment_upload().unwrap().record;
    let refused = partition.note_segment_uploaded(&first).unwrap();
    let second = partition.sealed_segment_record(2).unwrap();

    assert_eq!(
        partition
            .begin_segment_upload()
            .map(|(upload, _, _)| upload.record.start_offset),
        None,
        "the next upload waits for the advance the first segment owes"
    );
    assert_eq!(partition.note_segment_uploaded(&second), None);

    assert_eq!(partition.pending_floor_advance(), Some(refused));
    Box::pin(store_for_eviction(
        &mut partition,
        &[first.start_offset, second.start_offset],
    ))
    .await;
    Box::pin(apply(&mut partition, 100, refused)).await;
    let second_advance = partition.pending_floor_advance().unwrap();
    assert_eq!(
        (second_advance.start, second_advance.up_to),
        (second.start_offset, second.end_offset)
    );
    Box::pin(apply(&mut partition, 101, second_advance)).await;

    assert_eq!(
        partition
            .log
            .segments()
            .iter()
            .map(|segment| segment.location)
            .collect::<Vec<_>>(),
        [
            SegmentLocation::Remote,
            SegmentLocation::Remote,
            SegmentLocation::Local
        ]
    );
    let manifest = partition.manifest(IggyTimestamp::now()).unwrap();
    assert_eq!(
        manifest
            .segments
            .iter()
            .map(|segment| segment.start_offset)
            .collect::<Vec<_>>(),
        [first.start_offset, second.start_offset]
    );
}

/// An advance starts right after the floor, so one sent for a segment behind
/// a local one would tell every replica the store holds both.
#[compio::test]
async fn given_a_local_segment_before_an_uploaded_one_when_asking_for_the_pending_advance_should_have_none()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let second = partition.sealed_segment_record(2).unwrap();
    partition.note_segment_uploaded(&second);
    assert_eq!(local_starts(&partition), [0]);

    assert_eq!(partition.pending_floor_advance(), None);
}

/// A segment that an advance contradicted is not in the store as this
/// replica holds it, whatever its location says.
#[compio::test]
async fn given_an_uploaded_segment_an_advance_contradicted_when_asking_for_the_pending_advance_should_have_none()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.next_segment_upload().unwrap().record;
    partition.note_segment_uploaded(&first);
    let second = partition.next_segment_upload().unwrap().record;
    partition.note_segment_uploaded(&second);
    let contradicting = AdvanceTieredFloor {
        start: 0,
        up_to: 2,
        hash: [9; 32],
    };
    Box::pin(apply(&mut partition, 100, contradicting)).await;
    assert_eq!(partition.tiered_floor(), Some(2));

    assert_eq!(partition.pending_floor_advance(), None);
}

/// An executor that runs each job at once and keeps what it was asked for.
pub(super) struct Recording {
    pub(super) store: Rc<MemoryStore>,
    pub(super) requests: std::cell::RefCell<Vec<(iggy_object_store::TierJobClass, u64)>>,
}

impl iggy_object_store::TierExecutor for Recording {
    type Store = MemoryStore;

    fn submit<T, F, Fut>(
        &self,
        request: iggy_object_store::TierJobRequest,
        job: F,
    ) -> iggy_object_store::TierJobHandle<T>
    where
        T: 'static,
        F: FnOnce(Rc<Self::Store>) -> Fut + 'static,
        Fut: Future<Output = T> + 'static,
    {
        self.requests
            .borrow_mut()
            .push((request.class(), request.bytes()));
        let job = job(Rc::clone(&self.store));
        iggy_object_store::TierJobHandle::new(async move { Ok(job.await) })
    }
}

/// The executor caps uploads by their class and their bytes, so an upload has
/// to say both.
#[compio::test]
async fn given_an_upload_when_submitted_should_name_the_upload_class_and_the_segment_size() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first, scope, _attempt) = partition.begin_segment_upload().unwrap();
    let size = first.record.size;
    let uploader = crate::ExecutorUploader::new(
        Recording {
            store: Rc::new(MemoryStore::new()),
            requests: std::cell::RefCell::default(),
        },
        layout(),
    );

    let outcome = uploader.upload(first, scope, partition.storage()).await;

    assert!(matches!(
        outcome,
        Ok(Ok(StoredSegment {
            larger_max_timestamp: None
        }))
    ));
    assert_eq!(
        uploader.executor().requests.take(),
        [(iggy_object_store::TierJobClass::Upload, size)]
    );
}

/// Keeps the bytes of every read it was asked for, and lets each one through
/// at once.
#[derive(Default)]
struct RecordingPace {
    asked: RefCell<Vec<u64>>,
}

impl UploadPace for RecordingPace {
    fn admit(&self, bytes: u64) -> LocalBoxFuture<'static, ()> {
        self.asked.borrow_mut().push(bytes);
        Box::pin(std::future::ready(()))
    }
}

/// Rewrites the segment of `upload` as whole batches that take several reads,
/// and its record to match.
fn lengthen(upload: &mut SegmentUpload) {
    let batches = std::fs::read(&upload.log_path).unwrap();
    let log = batches.repeat((3 << 20) / batches.len() + 1);
    let mut hasher = crate::segment_chain::SegmentHasher::default();
    hasher.update(&log);
    let sums = hasher.finalize();
    upload.record.size = log.len() as u64;
    upload.record.hash = sums.blake3;
    upload.record.crc32c = sums.crc32c;
    std::fs::write(&upload.log_path, log).unwrap();
}

#[compio::test]
async fn given_a_pace_when_uploading_should_ask_it_for_each_byte_of_the_log_once() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (mut next, scope, _attempt) = partition.begin_segment_upload().unwrap();
    lengthen(&mut next);
    let pace = Rc::new(RecordingPace::default());
    let uploader = ExecutorUploader::new(InlineTierExecutor::new(MemoryStore::new()), layout())
        .with_pace(Rc::clone(&pace) as Rc<dyn UploadPace>);

    let outcome = uploader
        .upload(next.clone(), scope, partition.storage())
        .await;

    assert!(
        matches!(
            outcome,
            Ok(Ok(StoredSegment {
                larger_max_timestamp: None
            }))
        ),
        "{outcome:?}"
    );
    let asked = pace.asked.take();
    assert!(asked.len() > 1, "the log takes several reads");
    assert_eq!(asked.iter().sum::<u64>(), next.record.size);
    assert_eq!(
        object(uploader.executor().store(), &key(0, SegmentObject::Log)).await,
        std::fs::read(&next.log_path).unwrap()
    );
}

#[compio::test]
async fn given_direct_io_and_a_pace_when_uploading_should_pace_each_read_and_cache_no_page() {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    if !direct_test_supported(directory.path()).await {
        return;
    }
    partition.set_disk_io(DiskIo::Direct);
    let (mut next, scope, _attempt) = partition.begin_segment_upload().unwrap();
    lengthen(&mut next);
    let file = compio::fs::File::open(&next.log_path).await.unwrap();
    file.sync_all().await.unwrap();
    DiskIo::Direct.drop_cached(&file).await.unwrap();
    let pace = Rc::new(RecordingPace::default());
    let uploader = ExecutorUploader::new(InlineTierExecutor::new(MemoryStore::new()), layout())
        .with_pace(Rc::clone(&pace) as Rc<dyn UploadPace>);

    let outcome = uploader
        .upload(next.clone(), scope, partition.storage())
        .await;

    assert!(
        matches!(
            outcome,
            Ok(Ok(StoredSegment {
                larger_max_timestamp: None
            }))
        ),
        "{outcome:?}"
    );
    let asked = pace.asked.take();
    assert!(asked.len() > 1, "the log takes several reads");
    assert_eq!(asked.iter().sum::<u64>(), next.record.size);
    let log = DataFile::open(&next.log_path, DiskIo::Direct)
        .await
        .unwrap();
    assert_eq!(log.cached_pages().unwrap(), 0);
    assert_eq!(
        object(uploader.executor().store(), &key(0, SegmentObject::Log)).await,
        log.read_vec(0, usize::try_from(next.record.size).unwrap())
            .await
            .unwrap()
    );
}

/// The first pieces are on their way when the last one turns out damaged.
#[compio::test]
async fn given_damage_in_the_last_piece_of_a_log_when_uploading_should_leave_no_object() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let store = MemoryStore::new();
    let mut next = partition.next_segment_upload().unwrap();
    lengthen(&mut next);
    flip_last_byte(&next.log_path);

    let failure = upload(&store, &next).await.unwrap_err();

    assert!(
        matches!(
            failure,
            UploadError::MediaFault {
                start_offset: 0,
                reason: "a batch does not match its checksum",
            }
        ),
        "{failure}"
    );
    assert!(store.is_empty());
}

#[compio::test]
async fn given_a_log_that_ends_early_when_uploading_should_report_the_failed_read() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let store = MemoryStore::new();
    let next = partition.next_segment_upload().unwrap();
    let log = std::fs::read(&next.log_path).unwrap();
    std::fs::write(&next.log_path, &log[..log.len() - 1]).unwrap();

    let failure = upload(&store, &next).await.unwrap_err();

    assert!(
        matches!(&failure, UploadError::Io(error) if error.kind() == std::io::ErrorKind::UnexpectedEof),
        "{failure}"
    );
    assert!(store.is_empty());
}

#[compio::test]
async fn given_an_admission_that_refuses_when_beginning_an_upload_should_start_none_and_ask_its_size()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let size = partition.next_segment_upload().unwrap().record.size;
    let asked = Cell::new(None);

    let refused = partition.begin_segment_upload_if(|bytes| {
        asked.set(Some(bytes));
        false
    });

    assert!(refused.is_none());
    assert_eq!(asked.get(), Some(size));
    let (first, _scope, _attempt) = partition
        .begin_segment_upload()
        .expect("a refusal leaves no upload in flight");
    assert_eq!(first.record.start_offset, 0);
}

/// What the admission gives goes to an upload that starts, so it is not asked
/// about one that cannot.
#[compio::test]
async fn given_an_upload_that_cannot_start_when_beginning_should_not_ask_the_admission() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let _in_flight = partition.begin_segment_upload().unwrap();

    assert!(
        partition
            .begin_segment_upload_if(|_| panic!("an upload is in flight"))
            .is_none()
    );

    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(
        partition
            .begin_segment_upload_if(|_| panic!("a backup uploads nothing"))
            .is_none()
    );
}

#[compio::test]
async fn given_a_primary_whose_segments_sealed_when_asked_should_want_an_upload_once() {
    let (_directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;

    assert!(partition.take_upload_wanted());
    assert!(!partition.take_upload_wanted());
}

/// The next upload waits for the advance of the one before it, so an
/// applied advance has to start it rather than leave it for a timed pass.
#[compio::test]
async fn given_a_primary_when_an_advance_applies_should_want_an_upload() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let _: bool = partition.take_upload_wanted();
    let first = partition.next_segment_upload().unwrap().record;
    let advance = partition.note_segment_uploaded(&first).unwrap();
    assert!(!partition.take_upload_wanted());

    Box::pin(apply(&mut partition, 100, advance)).await;

    assert!(partition.take_upload_wanted());
}

#[compio::test]
async fn given_a_backup_when_a_segment_becomes_uploadable_should_want_no_upload() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    partition.take_upload_wanted();
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);

    partition.want_upload();

    assert!(!partition.take_upload_wanted());
}

#[compio::test]
async fn given_sealed_segments_when_asked_for_the_upload_demand_should_follow_the_newest_fill() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    for (segment, filled_in_secs) in partition.log.segments_mut().iter_mut().zip([100, 10]) {
        segment.size = IggyByteSize::from(1_000);
        segment.start_timestamp = 1_000_000;
        segment.end_timestamp = 1_000_000 + filled_in_secs * 1_000_000;
    }

    let sealed_at = IggyTimestamp::from(partition.log.segments()[1].end_timestamp);
    let demand = |bytes_per_sec| UploadDemand {
        bytes_per_sec,
        segment_bytes: 1_000,
    };
    let twice = "two wait, so twice the rate";
    assert_eq!(partition.upload_demand(sealed_at), demand(200), "{twice}");

    let oldest = partition.sealed_segment_record(0).unwrap();
    partition.note_segment_uploaded(&oldest).unwrap();
    assert_eq!(partition.upload_demand(sealed_at), demand(100));

    let newest = partition.sealed_segment_record(2).unwrap();
    partition.note_segment_uploaded(&newest);
    let same = "the next segment fills as this one did";
    assert_eq!(partition.upload_demand(sealed_at), demand(100), "{same}");

    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    let backup = "a backup uploads nothing";
    assert_eq!(
        partition.upload_demand(sealed_at),
        UploadDemand::default(),
        "{backup}"
    );
}

/// Marks the two sealed segments of the fixture as stored. Their records
/// are taken from the chain, since a fill set in memory no longer matches
/// them, and the upload path offers no record that does not.
fn store_sealed_segments(partition: &mut IggyPartition<IggyMessageBus>) {
    for start_offset in [0, 2] {
        let record = partition.sealed_segment_record(start_offset).unwrap();
        partition.note_segment_uploaded(&record);
    }
}

/// Sets when each sealed segment of the fixture took its first and its last
/// batch, in milliseconds, and its size to 1,200 bytes.
fn set_fills(partition: &mut IggyPartition<IggyMessageBus>, fills: [(u64, u64); 2]) {
    for (segment, (from, to)) in partition.log.segments_mut().iter_mut().zip(fills) {
        segment.size = IggyByteSize::from(1_200);
        segment.start_timestamp = from * 1_000;
        segment.end_timestamp = to * 1_000;
    }
}

#[compio::test]
async fn given_segments_that_fill_within_a_second_when_asked_for_the_demand_should_count_successive_ones()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    store_sealed_segments(&mut partition);
    let mut rate = |fills: [(u64, u64); 2]| {
        set_fills(&mut partition, fills);
        let sealed_at = IggyTimestamp::from(fills[1].1 * 1_000);
        partition.upload_demand(sealed_at).bytes_per_sec
    };

    assert_eq!(rate([(5_000, 5_600), (5_600, 6_200)]), 2_000);
    assert_eq!(rate([(5_000, 5_250), (5_250, 5_500)]), 2_400);
    let quiet = "the time without sends before the newest one does not count";
    assert_eq!(rate([(5_000, 5_250), (95_000, 95_250)]), 1_200, "{quiet}");
    let alone = "the newest one covers a second by itself";
    assert_eq!(rate([(5_000, 5_001), (5_001, 7_001)]), 600, "{alone}");
}

#[compio::test]
async fn given_no_segment_that_waits_when_the_next_seal_is_late_should_lower_the_demand() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    set_fills(&mut partition, [(1_000, 2_000), (2_000, 4_000)]);
    let after = |millis: u64| IggyTimestamp::from((4_000 + millis) * 1_000);
    let demand = |bytes_per_sec, segment_bytes| UploadDemand {
        bytes_per_sec,
        segment_bytes,
    };
    let oldest = partition.sealed_segment_record(0).unwrap();
    partition.note_segment_uploaded(&oldest).unwrap();
    let waits = "a segment waits";
    let late = after(8_000);
    assert_eq!(partition.upload_demand(late), demand(600, 1_200), "{waits}");

    store_sealed_segments(&mut partition);

    assert_eq!(partition.upload_demand(after(2_000)), demand(600, 1_200));
    assert_eq!(partition.upload_demand(after(4_000)), demand(300, 0));
    assert_eq!(partition.upload_demand(late), demand(150, 0));
    let never = after(3_600_000_000);
    assert_eq!(partition.upload_demand(never), UploadDemand::default());
}

#[compio::test]
async fn given_segments_that_wait_when_measuring_the_upload_lag_should_age_the_oldest_until_it_is_stored()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let (first_sent, second_sent) = {
        let segments = partition.log.segments_mut();
        segments[0].max_timestamp = 1_000_000;
        segments[1].max_timestamp = 3_000_000;
        (segments[0].max_timestamp, segments[1].max_timestamp)
    };
    let now = IggyTimestamp::from(second_sent + 4_000_000);
    let lag = |sent| Some(Duration::from_micros(now.as_micros() - sent));

    assert_eq!(partition.upload_lag(now), lag(first_sent));
    assert_eq!(
        partition.upload_lag(IggyTimestamp::from(first_sent - 1)),
        Some(Duration::ZERO),
        "a clock behind the segment is no lag"
    );

    let first = partition.next_segment_upload().unwrap().record;
    partition.note_segment_uploaded(&first);
    assert_eq!(partition.upload_lag(now), lag(second_sent));

    let second = partition.next_segment_upload().unwrap().record;
    partition.note_segment_uploaded(&second);
    assert_eq!(partition.upload_lag(now), None);
}

#[compio::test]
async fn given_a_backup_or_an_unknown_timestamp_when_measuring_the_upload_lag_should_have_none() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let now = IggyTimestamp::from(u64::MAX);
    assert!(partition.upload_lag(now).is_some());

    let sent = std::mem::take(&mut partition.log.segments_mut()[0].max_timestamp);
    assert_eq!(partition.upload_lag(now), None);
    partition.log.segments_mut()[0].max_timestamp = sent;

    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert_eq!(partition.upload_lag(now), None);
}

#[compio::test]
async fn given_a_segment_outside_the_envelope_when_it_is_not_uploaded_should_have_eviction_await_it()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let now = IggyTimestamp::now();
    assert!(
        !partition.eviction_awaits_upload(now),
        "no envelope is resolved yet"
    );

    partition.set_local_envelope(Some(KEEP_NOTHING));
    assert!(partition.eviction_awaits_upload(now));

    let keep_everything = LocalEnvelope {
        age: IggyExpiry::NeverExpire,
        size: None,
    };
    partition.set_local_envelope(Some(keep_everything));
    assert!(!partition.eviction_awaits_upload(now));

    // Both sealed segments together are over a budget of one byte less, and
    // the second alone is within it.
    let sealed_bytes: u64 = partition.log.segments()[..2]
        .iter()
        .map(|segment| segment.size.as_bytes_u64())
        .sum();
    let over_by_the_first = LocalEnvelope {
        age: IggyExpiry::NeverExpire,
        size: Some(sealed_bytes - 1),
    };
    partition.set_local_envelope(Some(over_by_the_first));
    assert!(partition.eviction_awaits_upload(now));

    let first = partition.next_segment_upload().unwrap().record;
    let advance = partition.note_segment_uploaded(&first).unwrap();
    assert!(
        partition.eviction_awaits_upload(now),
        "a stored segment still waits for its floor advance"
    );
    // Without an envelope the advance evicts nothing, so the first segment
    // stays on disk below the floor.
    partition.set_local_envelope(None);
    Box::pin(apply(&mut partition, 100, advance)).await;
    partition.set_local_envelope(Some(over_by_the_first));
    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Uploaded
    );
    assert!(
        !partition.eviction_awaits_upload(now),
        "the segment outside the envelope is below the floor, and the next one is inside"
    );

    partition.set_local_envelope(Some(KEEP_NOTHING));
    assert!(partition.eviction_awaits_upload(now));
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(
        !partition.eviction_awaits_upload(now),
        "a backup uploads nothing"
    );
}

/// A segment that sealed before the chain existed has no record until its
/// `.log` is hashed, so that is when it becomes uploadable.
#[compio::test]
async fn given_segments_sealed_before_tiering_when_their_records_are_hashed_should_want_an_upload()
{
    let config = repair_config();
    let (_directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    let batch_len = build_segment_record(partition.namespace(), 0).len() as u64;
    let segment_size = IggyByteSize::from(BATCHES_PER_SEGMENT * batch_len);
    partition.runtime_options.segment_size = Some(segment_size);
    partition.log.active_segment_mut().max_size = segment_size;
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    Box::pin(commit_records(
        &mut partition,
        1,
        &segment_records(RECEIVER_OPS),
    ))
    .await;
    partition.set_local_envelope(Some(KEEP_NOTHING));
    let now = IggyTimestamp::from(u64::MAX);
    assert!(
        !partition.take_upload_wanted(),
        "a partition without a chain uploads nothing"
    );
    assert_eq!(partition.upload_lag(now), None);
    assert!(!partition.eviction_awaits_upload(now));

    partition.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert!(partition.take_upload_wanted());
    assert!(partition.upload_lag(now).is_some());
    assert!(partition.eviction_awaits_upload(now));
}

/// Uploads every segment the primary offers, oldest first, into an empty
/// store, and applies the advance of each before the next upload starts, as
/// its commit does. Returns the advances. Fails at the first upload that
/// does not succeed.
async fn upload_every_segment(
    partition: &mut IggyPartition<IggyMessageBus>,
) -> Vec<AdvanceTieredFloor> {
    let uploader = uploader(MemoryStore::new());
    let mut advances = Vec::new();
    let mut op = 100;
    while let Some((next, scope, attempt)) = partition.begin_segment_upload() {
        let outcome = uploader
            .upload(next.clone(), scope, partition.storage())
            .await;
        assert!(
            matches!(
                outcome,
                Ok(Ok(StoredSegment {
                    larger_max_timestamp: None
                }))
            ),
            "the upload of segment {} failed: {outcome:?}",
            next.record.start_offset
        );
        let advance = partition
            .finish_segment_upload(attempt, &next.record, &outcome)
            .unwrap();
        Box::pin(apply(partition, op, advance)).await;
        op += 1;
        advances.push(advance);
    }
    advances
}

/// A power loss after a seal synced the second segment's record but not its
/// bytes: boot cuts the segment back to its first batch, where the WAL
/// checkpoint stands, drops the segment planted after it, and seals the
/// shorter segment again. `cut` says whether the power loss cut the segment.
async fn reseal_after_a_power_loss(
    config: &PartitionsConfig,
    partition: IggyPartition<IggyMessageBus>,
    cut: bool,
) -> IggyPartition<IggyMessageBus> {
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let planted = partition.log.active_segment().start_offset;
    drop(partition);
    for extension in ["log", "index"] {
        std::fs::remove_file(directory.join(format!("{planted:020}.{extension}"))).unwrap();
    }
    let mut checkpoint = None;
    if cut {
        let log = directory.join(format!("{:020}.log", 2));
        let bytes = std::fs::read(&log).unwrap();
        let first_batch = batch_length(&bytes, 0);
        std::fs::write(&log, &bytes[..usize::try_from(first_batch).unwrap()]).unwrap();
        // Boot verifies a seal against the bytes the checkpoint covers, and
        // the WAL owns the rest of the cursor's segment.
        checkpoint = Some(journal::partition_journal::SegmentPosition {
            start_offset: 2,
            length: first_batch,
            next_offset: 3,
            first_timestamp: 0,
        });
    }
    let mut partition = Box::pin(reboot_at(config, false, checkpoint)).await;
    assert_eq!(partition.log.active_segment().start_offset, 2);
    Box::pin(partition.rotate_segment(config)).await.unwrap();
    Box::pin(settle_partition_io(&mut partition, config)).await;
    partition
}

#[compio::test]
async fn given_a_sealed_record_a_power_loss_outlived_when_the_shorter_segment_seals_should_upload_it()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let mut partition = Box::pin(reseal_after_a_power_loss(&config, partition, true)).await;
    let segment = partition.log.segments()[1].clone();
    assert_eq!((segment.start_offset, segment.end_offset), (2, 2));

    let advances = Box::pin(upload_every_segment(&mut partition)).await;

    let ends: Vec<_> = advances.iter().map(|advance| advance.up_to).collect();
    assert_eq!(ends, [1, 2]);
    let record = partition.sealed_segment_record(2).unwrap();
    assert_eq!(
        (record.end_offset, record.size),
        (segment.end_offset, segment.size.as_bytes_u64()),
        "the record describes the segment on disk"
    );
    assert_eq!(advances[1].hash, record.hash);
}

#[compio::test]
async fn given_a_sealed_record_that_still_matches_when_the_segment_seals_again_should_keep_it() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let recorded = partition.sealed_segment_record(2).unwrap();
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let records = chain_records(&directory).await;

    let mut partition = Box::pin(reseal_after_a_power_loss(&config, partition, false)).await;

    assert_eq!(partition.sealed_segment_record(2), Some(recorded));
    assert_eq!(
        chain_records(&directory).await,
        records,
        "nothing is hashed again"
    );
    let advances = Box::pin(upload_every_segment(&mut partition)).await;
    let ends: Vec<_> = advances.iter().map(|advance| advance.up_to).collect();
    assert_eq!(ends, [1, 3]);
}

/// A batch of one message that another cluster stored at offset 0, stamped
/// `timestamp` by that cluster's clock.
fn imported_batch(timestamp: u64) -> Vec<u8> {
    let payload = Bytes::from_static(b"imported");
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader {
            payload_length: u32::try_from(payload.len()).unwrap(),
            ..Default::default()
        },
        payload,
        user_headers: None,
    });
    let mut owned =
        SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
    owned.header.base_timestamp = timestamp;
    owned.header.batch_checksum = owned.header.checksum_for_blob(&owned.blob);
    let mut batch = vec![0; COMMAND_HEADER_SIZE];
    owned.header.encode_into(&mut batch);
    batch.extend_from_slice(&owned.blob);
    batch
}

/// An import partition under `root` whose first segment holds a batch
/// imported from a cluster whose clock is `skew_micros` from this one, and
/// then a client batch, sealed by a roll. Tiering is not enabled yet.
async fn imported_then_sent(
    root: &Path,
    skew_micros: i64,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let mut partition = import_partition(test_partition_with_replicas(3));
    partition.register_builtin_state_machines().unwrap();
    partition.set_partition_dir(directory);
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    let source_now = IggyTimestamp::now()
        .as_micros()
        .checked_add_signed(skew_micros)
        .unwrap();
    assert_eq!(
        hand_over(
            &mut partition,
            &imported_batch(source_now),
            LinkedGap::Refuse
        )
        .await,
        Ok(())
    );
    commit_all(&mut partition).await;
    fence_import(&mut partition, 1).await;
    partition
        .on_request(client_send(partition.namespace()), None)
        .await;
    commit_all(&mut partition).await;
    partition.flush_committed_messages(&config).await.unwrap();
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    (config, partition)
}

/// Copies the partition files under `from` to where `to` names them.
fn copy_partition_files(from: &PartitionsConfig, to: &PartitionsConfig) {
    let source = PathBuf::from(from.get_partition_path(1, 1, 0));
    let target = PathBuf::from(to.get_partition_path(1, 1, 0));
    std::fs::create_dir_all(&target).unwrap();
    for entry in std::fs::read_dir(&source).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            std::fs::copy(entry.path(), target.join(entry.file_name())).unwrap();
        }
    }
}

/// Records the sealed segments of `partition`, then returns its upload of
/// the first one.
async fn first_upload(
    partition: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
) -> SegmentUpload {
    partition.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(partition, config)).await;
    let upload = partition.next_segment_upload().unwrap();
    assert_eq!(upload.record.start_offset, 0);
    upload
}

/// Two replicas hold the same bytes of a segment whose last batch is not
/// its newest one: a batch imported from a source whose clock ran ahead,
/// then a client batch stamped by the local clock. One replica rebooted
/// before it recorded the segment. Whichever replica stores the segment
/// first, the other one meets its own bytes in the store.
#[compio::test]
async fn given_an_import_from_a_clock_ahead_when_a_rebooted_replica_repeats_the_upload_should_accept_the_stored_log()
 {
    for durable_segments in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut first) =
            Box::pin(imported_then_sent(&root.path().join("first"), 1_000_000)).await;
        let sealed = first.log.segments()[0].clone();
        assert!(
            sealed.max_timestamp > sealed.end_timestamp,
            "the client batch is older than the imported one"
        );
        let mut second_config = config.clone();
        second_config.path_layout.streams_root =
            root.path().join("second").to_string_lossy().into_owned();
        copy_partition_files(&config, &second_config);
        let mut second = Box::pin(reboot_with(&second_config, durable_segments)).await;
        let store = MemoryStore::new();

        let stored = Box::pin(first_upload(&mut first, &config)).await;
        upload(&store, &stored).await.unwrap();
        let repeated = Box::pin(first_upload(&mut second, &second_config)).await;
        assert_eq!(
            (repeated.record.size, repeated.record.hash),
            (stored.record.size, stored.record.hash),
            "durable segments {durable_segments}"
        );
        let outcome = upload(&store, &repeated).await;

        assert!(
            outcome.is_ok(),
            "durable segments {durable_segments}: {outcome:?}"
        );
        let advance = second.note_segment_uploaded(&repeated.record).unwrap();
        assert_eq!((advance.up_to, advance.hash), (1, stored.record.hash));
    }
}

#[compio::test]
async fn given_an_import_from_a_clock_behind_when_a_rebooted_replica_repeats_the_upload_should_accept_the_stored_log()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut first) =
        Box::pin(imported_then_sent(&root.path().join("first"), -1_000_000)).await;
    let sealed = first.log.segments()[0].clone();
    assert_eq!(sealed.max_timestamp, sealed.end_timestamp);
    let mut second_config = config.clone();
    second_config.path_layout.streams_root =
        root.path().join("second").to_string_lossy().into_owned();
    copy_partition_files(&config, &second_config);
    let mut second = Box::pin(reboot(&second_config)).await;
    let store = MemoryStore::new();

    let stored = Box::pin(first_upload(&mut first, &config)).await;
    upload(&store, &stored).await.unwrap();
    let repeated = Box::pin(first_upload(&mut second, &second_config)).await;
    assert_eq!(repeated.record, stored.record);

    upload(&store, &repeated).await.unwrap();
}

/// A replica that rebooted can record a smaller largest timestamp for bytes
/// that another primary stored with the newest message's. Every replica
/// evicts the segment once its advance applies and keeps only its record, so
/// the primary records the store's value before it sends the advance, or
/// after a restart retention could expire the segment early and a poll from
/// a timestamp could skip its newest messages.
#[compio::test]
async fn given_a_stored_log_with_a_larger_largest_timestamp_when_the_upload_finishes_should_record_it_before_the_advance()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let (next, scope, attempt) = partition.begin_segment_upload().unwrap();
    let record = next.record;
    let stored = SegmentMetadata {
        max_timestamp: record.max_timestamp + 1,
        ..SegmentMetadata::from(&record)
    };
    let store = MemoryStore::new();
    let log = std::fs::read(&next.log_path).unwrap();
    store
        .put(
            &key(record.start_offset, SegmentObject::Log),
            PutBody::from_bytes(log[..usize::try_from(record.size).unwrap()].to_vec()),
            &PutOptions {
                metadata: UserMetadata::from(&stored),
                crc32c: Some(record.crc32c),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let outcome = uploader(store)
        .upload(next, scope, partition.storage())
        .await;

    assert!(
        matches!(
            outcome,
            Ok(Ok(StoredSegment {
                larger_max_timestamp: Some(larger),
            })) if larger == stored.max_timestamp
        ),
        "{outcome:?}"
    );
    assert_eq!(
        partition.finish_segment_upload(attempt, &record, &outcome),
        None,
        "the advance waits for the store's largest timestamp"
    );
    assert_eq!(partition.pending_floor_advance(), None);

    Box::pin(settle_partition_io(&mut partition, &config)).await;

    let raised = crate::segment_chain::SegmentRecord {
        max_timestamp: stored.max_timestamp,
        ..record
    };
    assert_eq!(
        partition.sealed_segment_record(record.start_offset),
        Some(raised)
    );
    assert_eq!(
        partition.log.segments()[0].max_timestamp,
        stored.max_timestamp
    );
    let advance = partition.pending_floor_advance().unwrap();
    assert_eq!(
        (advance.up_to, advance.hash),
        (record.end_offset, record.hash)
    );
    Box::pin(store_for_eviction(&mut partition, &[record.start_offset])).await;
    Box::pin(apply(&mut partition, 100, advance)).await;
    Box::pin(evict(&mut partition, record.end_offset, KEEP_NOTHING)).await;
    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Remote
    );
    drop(partition);

    let rebooted = Box::pin(reboot(&config)).await;
    let front = &rebooted.log.segments()[0];
    assert_eq!(
        (front.location, front.max_timestamp),
        (SegmentLocation::Remote, stored.max_timestamp)
    );
}

/// A follower can hold a segment whose last batch is not its newest one
/// with the last batch's timestamp as the largest, as boot recovered it
/// before 0.10.1-edge.17 and as a transfer from such a replica installs it.
/// Its hash from disk reads every batch header, so the record it keeps when
/// the advance confirms the segment by its hash and evicts it holds the
/// newest message's timestamp, or after a restart retention could expire
/// the segment early and a poll from a timestamp could skip its newest
/// messages.
#[compio::test]
async fn given_a_follower_with_a_smaller_largest_timestamp_when_it_evicts_a_segment_hashed_from_disk_should_keep_the_newest()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut primary) =
        Box::pin(imported_then_sent(&root.path().join("primary"), 1_000_000)).await;
    let sealed = primary.log.segments()[0].clone();
    assert!(sealed.max_timestamp > sealed.end_timestamp);
    let mut follower_config = config.clone();
    follower_config.path_layout.streams_root =
        root.path().join("follower").to_string_lossy().into_owned();
    copy_partition_files(&config, &follower_config);
    let mut follower = Box::pin(reboot(&follower_config)).await;
    let view = follower.consensus.view() + 1;
    follower.consensus.set_view(view);
    follower.log.segments_mut()[0].max_timestamp = sealed.end_timestamp;
    let stored = Box::pin(first_upload(&mut primary, &config)).await;
    let advance = primary.note_segment_uploaded(&stored.record).unwrap();

    follower.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut follower, &follower_config)).await;
    let record = follower.sealed_segment_record(0).unwrap();
    assert_eq!(record.source, crate::segment_chain::HashSource::Disk);
    assert_eq!(
        (record.hash, record.max_timestamp),
        (stored.record.hash, sealed.max_timestamp)
    );
    Box::pin(store_for_eviction(&mut follower, &[record.start_offset])).await;
    Box::pin(apply(&mut follower, 100, advance)).await;
    Box::pin(evict(&mut follower, advance.up_to, KEEP_NOTHING)).await;

    let front = &follower.log.segments()[0];
    assert_eq!(
        (front.location, front.max_timestamp),
        (SegmentLocation::Remote, sealed.max_timestamp)
    );
    drop(follower);
    let rebooted = Box::pin(reboot(&follower_config)).await;
    let front = &rebooted.log.segments()[0];
    assert_eq!(
        (front.location, front.max_timestamp),
        (SegmentLocation::Remote, sealed.max_timestamp)
    );
}
