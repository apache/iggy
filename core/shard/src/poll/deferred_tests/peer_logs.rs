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
            Rc::new(iggy_object_store::MemoryStore::new()),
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
