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

fn scan_for_merges_now(owner: &IoTestShard) {
    owner
        .long_term_merges
        .schedule
        .borrow_mut()
        .scan_at(owner.bus.monotonic_micros());
}

/// The whole merge on one shard: the scan finds the two small segments,
/// the merge stores one in their place, and the replace it commits leaves
/// the long-term log with that one. Nothing is merged before a scan is due.
#[compio::test]
async fn given_small_long_term_segments_when_the_merge_scan_is_due_should_replace_them_with_one() {
    use iggy_object_store::{LongTermKey, SegmentObject};

    let directory = tempfile::tempdir().unwrap();
    let (owner, merger) = Box::pin(merging_owner(directory.path())).await;
    let revision = super::segment_uploads::staged_revision(&owner);

    pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        send_and_rewrite(&owner, 2).await;
        assert_eq!(long_term_ends(&owner), [0, 1]);
        compio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(merger.started.get(), 0, "the scan of this interval is over");
        assert_eq!(long_term_ends(&owner), [0, 1]);

        scan_for_merges_now(&owner);

        until(&owner, |owner| long_term_ends(owner) == [1]).await;
        until(&owner, |owner| {
            owner.metrics().long_term_merges_value() == (1, 2)
        })
        .await;
        until(&owner, |owner| {
            owner
                .long_term_merges
                .schedule
                .borrow()
                .due_pass(u64::MAX)
                .is_none()
        })
        .await;
    })
    .await;

    assert_eq!(merger.started.get(), 1);
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    let merged = partition.long_term_segments()[0];
    assert_eq!((merged.start_offset, merged.end_offset), (0, 1));
    assert!(!partition.segment_merge_running());
    let log_key = layout().long_term_key(&LongTermKey {
        prefix: partitions::object_prefix(namespace(), revision),
        start_offset: 0,
        end_offset: 1,
        object: SegmentObject::Log,
    });
    let store = merger.merger.executor().0.store();
    assert_eq!(store.head(&log_key).await.unwrap().size, merged.size);
}

/// A merge that takes long holds back no rewrite: the sends that commit
/// while it runs get their long-term segment. It does hold back the shard's
/// next merge, since a shard runs one at a time.
#[compio::test]
async fn given_a_merge_in_flight_when_sends_commit_should_rewrite_them_and_start_no_other_merge() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, merger) = Box::pin(merging_owner(directory.path())).await;

    pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        send_and_rewrite(&owner, 2).await;
        merger.closed.set(true);
        scan_for_merges_now(&owner);
        until(&owner, |_| merger.started.get() == 1).await;

        send_and_rewrite(&owner, 3).await;

        assert_eq!(long_term_ends(&owner), [0, 1, 2]);
        scan_for_merges_now(&owner);
        compio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(merger.started.get(), 1, "one merge at a time");
        assert_eq!(long_term_ends(&owner), [0, 1, 2]);

        merger.open();
        until(&owner, |owner| long_term_ends(owner) == [1, 2]).await;
        until(&owner, |owner| {
            owner.metrics().long_term_merges_value() == (1, 2)
        })
        .await;
    })
    .await;

    // The merged segment came out small, so only the next scan merges it
    // with the segment that follows.
    assert_eq!(merger.started.get(), 1);
}

/// A shard that lost its merger scans nothing, and a shard that gets one
/// scans at once.
#[compio::test]
async fn given_a_shard_without_a_merger_when_it_gets_one_should_scan_then() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, merger) = Box::pin(merging_owner(directory.path())).await;
    owner.set_long_term_merger(None);

    pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        send_and_rewrite(&owner, 2).await;
        compio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(long_term_ends(&owner), [0, 1]);

        owner.set_long_term_merger(Some(merger.clone()));

        until(&owner, |owner| long_term_ends(owner) == [1]).await;
    })
    .await;
}

/// Retention of a topic that places its batches, on the shard that leads
/// its partition: the pass sends the trim its policy asks for, the trim
/// commits, the manifest in the store starts at the trim point, and the
/// next pass removes the segment of placed batches below it. A pass staged
/// for another incarnation does nothing.
#[compio::test]
async fn given_expired_long_term_segments_when_retention_passes_run_should_commit_the_trim_and_remove_the_local_segment_below_it()
 {
    use super::object_deletes::Shared;
    use crate::rewrite_pacing::RewriteResult;
    use iggy_common::{IggyDuration, IggyExpiry};
    use iggy_object_store::PartitionManifest;
    use partitions::{
        ExecutorLongTermWriter, ExecutorManifestPublisher, ExecutorObjects, RemoteSegments,
    };

    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    owner.set_fresh_uploader(Some(Rc::new(ExecutorFreshUploader::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_long_term_writer(Some(Rc::new(ExecutorLongTermWriter::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_manifest_publisher(Some(Rc::new(ExecutorManifestPublisher::new(
        executor.clone(),
        layout(),
    ))));
    let partitions = owner.plane.partitions();
    partitions.set_remote_segments(Rc::new(RemoteSegments::new(
        Rc::new(ExecutorObjects::new(executor.clone())),
        layout(),
    )));
    // Two placed batches fill a segment, so the third send opens the next.
    partitions
        .get_mut_by_ns(&namespace())
        .unwrap()
        .log
        .active_segment_mut()
        .max_size = IggyByteSize::from(2 * PLACED_BATCH_SIZE as u64);
    let revision = super::segment_uploads::staged_revision(&owner);
    let key = (namespace(), revision);
    let manifest_key = layout().manifest_key(&partitions::object_prefix(namespace(), revision));
    let store = executor.0.store();
    let manifest_with = async |segments: usize| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(meta) = store.head(&manifest_key).await {
                let object = store.get_range(&manifest_key, 0..meta.size).await.unwrap();
                let manifest = PartitionManifest::decode(&object.bytes).unwrap();
                if manifest.segments.len() == segments {
                    return manifest;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no manifest of {segments} segments was stored"
            );
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
    };
    let local_segments = |owner: &IoTestShard| {
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        partition
            .log
            .segments()
            .iter()
            .map(|segment| segment.start_offset)
            .collect::<Vec<_>>()
    };
    let trim_point = |owner: &IoTestShard| {
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        partition.long_term_trim_point()
    };
    let first_log = directory.path().join("00000000000000000000.log");
    let much_later = IggyTimestamp::from(
        IggyTimestamp::now().as_micros() + IggyDuration::from(Duration::from_hours(1)).as_micros(),
    );
    let one_second = IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(1)));

    pumped(&owner, async {
        let _answers = [submit_send(&owner, 1, 100), submit_send(&owner, 2, 100)];
        until(&owner, |owner| local_segments(owner) == [0, 2]).await;
        owner.request_rewrite_segments(namespace(), revision);
        until(&owner, |owner| long_term_ends(owner) == [1]).await;
        // The wait is longer than this test may take, so the next pass is
        // made due after the shortest one.
        owner.rewrite_pacing.borrow_mut().settle(
            key,
            RewriteResult::Resent,
            owner.bus.monotonic_micros(),
        );
        let _third = submit_send(&owner, 3, 100);
        until(&owner, |owner| long_term_ends(owner) == [1, 2]).await;
        manifest_with(2).await;

        owner.request_retain_long_term(namespace(), revision + 1, much_later, one_second, None);
        for _ in 0..20 {
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
        assert_eq!(
            trim_point(&owner),
            None,
            "the policy of another incarnation"
        );

        assert_eq!(owner.metrics().long_term_trims_value(), 0);

        owner.request_retain_long_term(namespace(), revision, much_later, one_second, None);
        let trimmed = manifest_with(1).await;
        assert_eq!(owner.metrics().long_term_trims_value(), 1);
        assert_eq!((trimmed.floor, trimmed.trim_point), (Some(2), Some(1)));
        assert_eq!(long_term_ends(&owner), [2]);
        assert_eq!(local_segments(&owner), [0, 2]);
        assert!(first_log.exists());

        owner.request_retain_long_term(namespace(), revision, much_later, one_second, None);
        until(&owner, |owner| local_segments(owner) == [2]).await;
        until(&owner, |_| !first_log.exists()).await;
        assert_eq!(
            owner.metrics().long_term_trims_value(),
            1,
            "a pass that decides on no trim sends none"
        );
    })
    .await;
}

/// The scan of the interval is over, and the long-term log grows to the
/// threshold. The commit that takes it there starts the merge, in the class
/// that does not wait for an idle shard, and no commit below it does.
#[compio::test]
async fn given_a_long_term_log_that_reaches_the_pressure_threshold_when_the_segment_commits_should_merge_without_a_scan()
 {
    use iggy_object_store::TierJobClass;
    use partitions::LONG_TERM_SEGMENTS_PRESSURE;

    let directory = tempfile::tempdir().unwrap();
    let (owner, merger) = Box::pin(merging_owner(directory.path())).await;
    let below = i64::try_from(LONG_TERM_SEGMENTS_PRESSURE - 1).unwrap();

    pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        send_and_rewrite(&owner, 2).await;
        publish_healthy_segments(&owner, LONG_TERM_SEGMENTS_PRESSURE - 1).await;
        compio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(merger.started.get(), 0, "the log is below the threshold");
        until(&owner, |owner| {
            owner.metrics().long_term_segments_value() == below
        })
        .await;

        publish_healthy_segments(&owner, LONG_TERM_SEGMENTS_PRESSURE).await;

        until(&owner, |owner| {
            owner.metrics().long_term_merges_value() == (1, 2)
        })
        .await;
        until(&owner, |owner| {
            owner.metrics().long_term_segments_value() == below
        })
        .await;
    })
    .await;

    assert_eq!(*merger.classes.borrow(), [TierJobClass::Upload]);
    assert_eq!(long_term_ends(&owner)[..2], [1, 2]);
}

/// A merge leaves the log one segment shorter and two objects dead. The
/// shard reports the length of its longest log, the objects that wait for
/// their delete, and the ones a delete removed.
#[compio::test]
async fn given_a_merge_that_commits_when_its_sources_are_deleted_should_report_the_log_the_dead_objects_and_the_deletes()
 {
    use iggy_common::IggyDuration;
    use iggy_object_store::{PartitionManifest, SegmentObject};
    use partitions::{ExecutorDeleter, ExecutorManifestPublisher};

    let directory = tempfile::tempdir().unwrap();
    let (owner, merger) = Box::pin(merging_owner(directory.path())).await;
    let executor = merger.merger.executor().clone();
    owner.set_manifest_publisher(Some(Rc::new(ExecutorManifestPublisher::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_object_deleter(Some(Rc::new(ExecutorDeleter::new(
        executor.clone(),
        layout(),
    ))));
    let revision = super::segment_uploads::staged_revision(&owner);
    let manifest_key = layout().manifest_key(&partitions::object_prefix(namespace(), revision));
    let store = executor.0.store();
    // The floor and the segments of the stored manifest. The one of the
    // first rewrite lists one segment too, at a lower floor.
    let stored_manifest = async || {
        let meta = store.head(&manifest_key).await.ok()?;
        let object = store.get_range(&manifest_key, 0..meta.size).await.ok()?;
        let manifest = PartitionManifest::decode(&object.bytes).ok()?;
        Some((manifest.floor, manifest.segments.len()))
    };
    let metrics = owner.metrics();

    pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        send_and_rewrite(&owner, 2).await;
        until(&owner, |_| metrics.long_term_segments_value() == 2).await;
        assert_eq!(metrics.long_term_dead_objects_value(), 0);

        scan_for_merges_now(&owner);

        until(&owner, |_| metrics.long_term_segments_value() == 1).await;
        until(&owner, |_| metrics.long_term_dead_objects_value() == 2).await;
        assert_eq!(metrics.long_term_deleted_objects_value(), 0);

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while stored_manifest().await != Some((Some(1), 1)) {
            assert!(
                std::time::Instant::now() < deadline,
                "no manifest of the merged segment was stored"
            );
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
        // The objects wait from the moment the partition learns of the
        // manifest, which is after the store holds it.
        compio::time::sleep(Duration::from_millis(100)).await;
        // The delay is over at this time, and the listing the first pass
        // makes is not yet due again.
        let after_the_delay = IggyTimestamp::from(
            IggyTimestamp::now().as_micros()
                + IggyDuration::from(Duration::from_hours(1)).as_micros(),
        );
        while metrics.long_term_deleted_objects_value() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the dead objects were not deleted"
            );
            owner.request_delete_objects(namespace(), revision, after_the_delay, None);
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
        until(&owner, |_| metrics.long_term_dead_objects_value() == 0).await;
    })
    .await;

    assert_eq!(metrics.long_term_deleted_objects_value(), 2);
    assert_eq!(
        store
            .keys()
            .iter()
            .filter(|key| {
                layout()
                    .parse_long_term_key(key)
                    .is_some_and(|key| key.object == SegmentObject::Log)
            })
            .count(),
        1,
        "the merged segment is the one long-term log left"
    );
}
