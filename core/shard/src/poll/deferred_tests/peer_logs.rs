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

use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};

use super::*;

/// The origin's partition incarnation that a follower reads.
const ORIGIN_PREFIX: iggy_object_store::ObjectPrefix = iggy_object_store::ObjectPrefix {
    stream_id: 3,
    topic_id: 1,
    partition_id: 0,
    created_revision: 12,
};

/// A manifest of [`ORIGIN_PREFIX`] that lists `segments`, by first and last
/// offset, above `trim_point`.
fn origin_manifest(
    trim_point: Option<u64>,
    segments: &[(u64, u64)],
) -> iggy_object_store::PartitionManifest {
    let segments: Vec<_> = segments
        .iter()
        .map(
            |&(start_offset, end_offset)| iggy_object_store::ManifestSegment {
                start_offset,
                end_offset,
                start_timestamp: start_offset,
                end_timestamp: end_offset,
                max_timestamp: end_offset,
                size: (end_offset - start_offset + 1) * 64,
                crc32c: 0,
                hash: [0; iggy_object_store::SEGMENT_HASH_LEN],
            },
        )
        .collect();
    iggy_object_store::PartitionManifest {
        prefix: ORIGIN_PREFIX,
        published_at: 1,
        writer: iggy_object_store::ManifestWriter::default(),
        floor: segments
            .last()
            .map(|segment| segment.end_offset)
            .or(trim_point),
        trim_point,
        segments_keyed_by_both_offsets: false,
        may_hold_unpublished_whole_batches: false,
        segments,
    }
}

/// Put in place of the fixture's partition one that follows another
/// cluster's log of two segments, read from a store that holds none of
/// their objects.
fn follow_a_peer(owner: &TestShard, directory: &std::path::Path) {
    follow_a_peer_with(owner, directory, &origin_manifest(None, &[(0, 1), (2, 3)]));
}

/// [`follow_a_peer`] with `manifest` as the first one the partition applies.
fn follow_a_peer_with(
    owner: &TestShard,
    directory: &std::path::Path,
    manifest: &iggy_object_store::PartitionManifest,
) {
    follow_a_peer_in(
        owner,
        directory,
        manifest,
        iggy_object_store::MemoryStore::new(),
    );
}

/// [`follow_a_peer_with`], reading the origin's objects from `store`.
fn follow_a_peer_in(
    owner: &TestShard,
    directory: &std::path::Path,
    manifest: &iggy_object_store::PartitionManifest,
    store: iggy_object_store::MemoryStore,
) {
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace()));
    let consensus = consensus::VsrConsensus::new(
        1,
        0,
        3,
        namespace().inner(),
        owner.bus.clone(),
        consensus::LocalPipeline::new(),
    );
    consensus.init();
    // A primary serves every read only with the lease, also one meant for a
    // replica.
    grant_quorum_lease(&consensus);
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(iggy_common::PartitionStats::default()),
        consensus,
        IggyByteSize::from(1 << 20),
    );
    partition.set_created_revision(CREATED_REVISION);
    partition.set_partition_dir(directory.to_string_lossy().into_owned());
    partition.follow_peer_log("dc-a", ORIGIN_PREFIX).unwrap();
    let _ = partition.apply_peer_manifest(manifest).unwrap();
    partitions.set_peer_remote_segments(vec![(
        "dc-a".to_owned(),
        Rc::new(partitions::RemoteSegments::new(
            Rc::new(store),
            iggy_object_store::KeyLayout::new("dc-a").unwrap(),
        )),
    )]);
    partitions.insert(namespace(), partition);
}

/// A parked poll of the follower whose read of the store failed: the read
/// that its spawned task makes.
async fn parked_failed_read(owner: &TestShard) -> (Receiver<PartitionReadReply>, PollReadResult) {
    let request = request(owner, 4, false, false);
    let (consumer, args) = (request.consumer, request.args.clone());
    let replies = submit(owner, request).await;
    assert_eq!(
        owner.bus.spawned_tasks.borrow().len(),
        1,
        "a read of the store"
    );
    owner.bus.spawned_tasks.borrow_mut().clear();
    let failed = owner
        .plane
        .partitions()
        .build_poll_snapshot(&namespace(), consumer, &args)
        .unwrap()
        .execute()
        .await;
    assert_eq!(
        failed.permanent_read_failure(),
        Some(IggyError::TieredReadFailed)
    );
    (replies, failed)
}

#[compio::test]
async fn given_a_parked_read_of_a_peer_log_when_a_trim_drops_its_segment_should_ask_for_a_retry() {
    let owner = owner(&["seed"]).await;
    let directory = tempfile::tempdir().unwrap();
    follow_a_peer(&owner, directory.path());
    let (replies, failed) = Box::pin(parked_failed_read(&owner)).await;

    let _ = owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .unwrap()
        .apply_peer_manifest(&origin_manifest(Some(1), &[(2, 3)]))
        .unwrap();
    owner.on_deferred_poll_completed(1, failed).await;

    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
}

/// [`origin_manifest`] of an origin that keys its segments by both offsets.
fn keyed_origin_manifest(segments: &[(u64, u64)]) -> iggy_object_store::PartitionManifest {
    iggy_object_store::PartitionManifest {
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: false,
        ..origin_manifest(None, segments)
    }
}

#[compio::test]
async fn given_a_parked_read_of_a_peer_log_when_a_merge_replaces_its_segments_should_ask_for_a_retry()
 {
    let owner = owner(&["seed"]).await;
    let directory = tempfile::tempdir().unwrap();
    follow_a_peer_with(
        &owner,
        directory.path(),
        &keyed_origin_manifest(&[(0, 1), (2, 3)]),
    );
    let (replies, failed) = Box::pin(parked_failed_read(&owner)).await;

    let applied = owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .unwrap()
        .apply_peer_manifest(&keyed_origin_manifest(&[(0, 3)]))
        .unwrap();
    assert_eq!(applied.replaced, 2);
    owner.on_deferred_poll_completed(1, failed).await;

    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
}

#[compio::test]
async fn given_a_parked_read_of_a_peer_log_that_failed_without_a_trim_should_report_the_failure() {
    let owner = owner(&["seed"]).await;
    let directory = tempfile::tempdir().unwrap();
    follow_a_peer(&owner, directory.path());
    let (replies, failed) = Box::pin(parked_failed_read(&owner)).await;

    owner.on_deferred_poll_completed(1, failed).await;

    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(IggyError::TieredReadFailed))
    ));
}

/// One stored batch of `count` messages of `payload_bytes` each, the first at
/// `base_offset`.
fn stored_batch(base_offset: u64, count: usize, payload_bytes: u32) -> Vec<u8> {
    let mut messages = IggyMessages::with_capacity(count);
    for _ in 0..count {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: payload_bytes,
                ..Default::default()
            },
            payload: vec![7; payload_bytes as usize].into(),
            user_headers: None,
        });
    }
    let mut batch = SendMessagesOwned::from_messages(namespace(), &messages).unwrap();
    batch.header.base_offset = base_offset;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    let mut bytes = vec![0; batch.header.total_size()];
    batch
        .header
        .encode_into(&mut bytes[..iggy_binary_protocol::batch::BATCH_HEADER_SIZE]);
    bytes[iggy_binary_protocol::batch::BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    bytes
}

/// Run the one read that the shard spawned and hand it to its owner.
async fn finish_read(owner: &TestShard) {
    let read = owner.bus.spawned_tasks.borrow_mut().pop().expect("a read");
    read.await;
    let completion = owner.poll_completions.try_recv().expect("a finished read");
    owner.on_poll_completed(*completion).await;
    owner.service_deferred_polls().await;
}

/// The mean message size says nothing of a batch far wider than it, and a
/// follower learns its batches only from its reads. The wide batch must not
/// be read on the budget of a small one.
#[compio::test]
async fn given_a_small_count_on_a_shadow_of_wide_batches_when_polled_should_read_each_within_its_reservation()
 {
    const MAX_BYTES: u32 = 4 << 20;
    const WIDE_OFFSET: u64 = 8;
    let small = stored_batch(0, usize::try_from(WIDE_OFFSET).unwrap(), 16);
    let wide = stored_batch(WIDE_OFFSET, 1, 5 << 19);
    let log = [small.as_slice(), wide.as_slice()].concat();
    let mut manifest = origin_manifest(None, &[(0, WIDE_OFFSET)]);
    manifest.segments[0].size = log.len() as u64;
    let store = iggy_object_store::MemoryStore::new();
    let index: Vec<u8> = [WIDE_OFFSET, 0, small.len() as u64]
        .iter()
        .flat_map(|field| field.to_le_bytes())
        .collect();
    for (object, bytes) in [
        (iggy_object_store::SegmentObject::Log, log),
        (iggy_object_store::SegmentObject::Index, index),
    ] {
        let key = iggy_object_store::KeyLayout::new("dc-a")
            .unwrap()
            .segment_key(&iggy_object_store::SegmentKey {
                prefix: ORIGIN_PREFIX,
                start_offset: 0,
                object,
            });
        iggy_object_store::ObjectStore::put(
            &store,
            &key,
            iggy_object_store::PutBody::from_bytes(bytes),
            &iggy_object_store::PutOptions::default(),
        )
        .await
        .unwrap();
    }
    let owner = owner(&["seed"]).await;
    let directory = tempfile::tempdir().unwrap();
    follow_a_peer_in(&owner, directory.path(), &manifest, store);
    let poll = || {
        let mut request = request(&owner, 1, false, false);
        request.args.kind = PollingKind::Offset;
        request.args.value = WIDE_OFFSET;
        request.options.max_bytes = MAX_BYTES;
        request
    };
    let reserved = || owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed);
    let store_deadline = |id| owner.deferred_polls.state.borrow().waiters[&id].store_deadline;

    let first = submit(&owner, poll()).await;
    assert_eq!(reserved(), READ_BUDGET_PARTS * READ_PART_MIN_BYTES);
    let deadline = store_deadline(1);
    assert!(deadline.is_some());
    Box::pin(finish_read(&owner)).await;
    pending(&first);
    assert_eq!(
        reserved(),
        READ_BUDGET_PARTS * MAX_BYTES as usize,
        "the read that met the wide batch starts again with the whole reservation"
    );
    assert_eq!(
        store_deadline(1),
        deadline,
        "both reads share one storage deadline"
    );
    Box::pin(finish_read(&owner)).await;
    assert_eq!(offsets(&first), [WIDE_OFFSET]);
    assert_eq!(reserved(), 0);

    let second = submit(&owner, poll()).await;
    let held = server_common::iobuf::Frozen::<4096>::allocation_size(
        size_of::<iggy_binary_protocol::PrepareHeader>() + wide.len(),
    );
    assert_eq!(reserved(), READ_BUDGET_PARTS * held.unwrap());
    Box::pin(finish_read(&owner)).await;
    assert_eq!(offsets(&second), [WIDE_OFFSET]);
}

/// A timestamp poll can hold batches that end before its first match, on
/// every poll, so a count of one message says too little of its read.
#[compio::test]
async fn given_a_small_count_from_a_timestamp_when_polled_should_reserve_its_max_bytes() {
    const MAX_BYTES: u32 = 4 << 20;
    for (kind, part) in [
        (PollingKind::Offset, READ_PART_MIN_BYTES),
        (PollingKind::Timestamp, MAX_BYTES as usize),
    ] {
        let owner = owner(&["seed"]).await;
        let directory = tempfile::tempdir().unwrap();
        follow_a_peer(&owner, directory.path());
        let mut request = request(&owner, 1, false, false);
        request.args.kind = kind;
        request.options.max_bytes = MAX_BYTES;

        pending(&submit(&owner, request).await);

        assert_eq!(
            owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
            READ_BUDGET_PARTS * part,
            "{kind:?}"
        );
    }
}
