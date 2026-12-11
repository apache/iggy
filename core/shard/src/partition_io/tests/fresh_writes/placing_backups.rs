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

/// A replica of the headless group that places its batches and holds a
/// committed message above its long-term floor, on a shard whose writer ends
/// no rewrite.
#[allow(clippy::future_not_send)]
async fn placing_headless(replica: u8) -> HeadlessReplica {
    let replica = Box::pin(HeadlessReplica::journaled(replica, namespace(), &[], None)).await;
    place_partition(&replica.owner, namespace());
    replica
        .owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .unwrap()
        .set_offset_space_used(true);
    replica
        .owner
        .set_long_term_writer(Some(Rc::new(HeldWriter)));
    replica
}

/// Step `replica` until `done`.
#[allow(clippy::future_not_send)]
async fn stepped(replica: &HeadlessReplica, what: &str, done: impl Fn() -> bool) {
    let mut scratch = Vec::new();
    let stepping = async {
        while !done() {
            replica.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(stepping))
        .await
        .unwrap_or_else(|_| panic!("the replica did not get to {what}"));
}

/// The primary of the group is down. The two replicas left elect the
/// candidate, which is the only one whose shard then runs rewrite passes,
/// and only from the moment its view is a normal one. Nothing stages a pass.
#[compio::test]
async fn given_a_placing_backup_when_it_becomes_the_primary_should_start_its_passes_and_no_backup_should()
 {
    use crate::rewrite_pacing::REWRITE_INTERVAL_START;
    const NEXT_VIEW: u32 = REPAIR_VIEW + 1;
    let backup = Box::pin(placing_headless(HEADLESS_BACKUP)).await;
    let candidate = Box::pin(placing_headless(HEADLESS_CANDIDATE)).await;
    let consensus = |replica: &HeadlessReplica| {
        let partition = replica.partition(namespace());
        (
            partition.consensus().is_primary(),
            partition.consensus().is_normal(),
        )
    };
    let mut scratch = Vec::new();

    candidate.step(&mut scratch).await;
    candidate.owner.tick_long_term_rewrites().await;
    assert_eq!(consensus(&candidate), (false, true));
    assert!(!paced(&candidate.owner, namespace()), "a backup");

    // Each one misses the heartbeats of the primary and votes to leave its
    // view.
    for (replica, peer) in [(&candidate, HEADLESS_BACKUP), (&backup, HEADLESS_CANDIDATE)] {
        for _ in 0..2 * TimeoutManager::NORMAL_HEARTBEAT_TICKS {
            if replica.sent_to(peer, Command::StartViewChange, NEXT_VIEW) {
                break;
            }
            assert!(replica.owner.tick_partitions(&mut scratch).await.is_none());
        }
    }
    candidate
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartViewChange))
        .await;
    candidate.step(&mut scratch).await;
    assert_eq!(consensus(&candidate), (true, false));
    assert!(
        !paced(&candidate.owner, namespace()),
        "its view has not started"
    );

    backup
        .owner
        .on_message(candidate.take(HEADLESS_BACKUP, Command::StartViewChange))
        .await;
    stepped(&backup, "its view change", || {
        backup.sent_to(HEADLESS_CANDIDATE, Command::DoViewChange, NEXT_VIEW)
    })
    .await;
    candidate
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::DoViewChange))
        .await;
    stepped(&candidate, "its view", || {
        consensus(&candidate) == (true, true)
    })
    .await;
    candidate.step(&mut scratch).await;

    assert!(paced(&candidate.owner, namespace()));
    compio::time::sleep(REWRITE_INTERVAL_START).await;
    candidate.owner.tick_long_term_rewrites().await;
    let reported = candidate.owner.metrics().long_term_lags();
    assert_eq!(
        reported
            .iter()
            .map(|lag| (lag.namespace, lag.messages))
            .collect::<Vec<_>>(),
        [(namespace(), 1)]
    );
    assert!(
        candidate.partition(namespace()).segment_rewrite_running(),
        "its first pass started a rewrite"
    );

    backup
        .owner
        .on_message(candidate.take(HEADLESS_BACKUP, Command::StartView))
        .await;
    stepped(&backup, "the new view", || {
        consensus(&backup) == (false, true)
    })
    .await;
    backup.step(&mut scratch).await;
    assert!(!paced(&backup.owner, namespace()));
    // The pass the segment cleaner stages gives a backup a wait too. It is
    // not the one that reports the partition.
    backup
        .owner
        .on_rewrite_segments(namespace(), staged_revision(&backup.owner))
        .await;
    assert!(paced(&backup.owner, namespace()));
    compio::time::sleep(REWRITE_INTERVAL_START).await;
    backup.owner.tick_long_term_rewrites().await;
    assert_eq!(backup.owner.metrics().long_term_lags(), []);
    assert!(!backup.partition(namespace()).segment_rewrite_running());
}

/// The store may hold a manifest the primary before wrote, which lags what
/// is committed. The candidate that wins the view stores its own once its
/// view is a normal one, with no segment left to commit, and nothing stages
/// a pass here.
#[compio::test]
async fn given_a_placing_backup_when_it_becomes_the_primary_should_store_the_manifest_of_its_long_term_log()
 {
    use super::object_deletes::Shared;
    use iggy_object_store::PartitionManifest;
    use partitions::ExecutorManifestPublisher;
    const NEXT_VIEW: u32 = REPAIR_VIEW + 1;
    let backup = Box::pin(placing_headless(HEADLESS_BACKUP)).await;
    let candidate = Box::pin(placing_headless(HEADLESS_CANDIDATE)).await;
    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    candidate
        .owner
        .set_manifest_publisher(Some(Rc::new(ExecutorManifestPublisher::new(
            executor.clone(),
            layout(),
        ))));
    let store = executor.0.store();
    let consensus = |replica: &HeadlessReplica| {
        let partition = replica.partition(namespace());
        (
            partition.consensus().is_primary(),
            partition.consensus().is_normal(),
        )
    };
    let awaits_pass =
        |replica: &HeadlessReplica| replica.partition(namespace()).manifest_awaits_first_pass();
    let mut scratch = Vec::new();

    candidate.step(&mut scratch).await;
    assert_eq!(consensus(&candidate), (false, true));
    assert!(!awaits_pass(&candidate), "a backup");

    for (replica, peer) in [(&candidate, HEADLESS_BACKUP), (&backup, HEADLESS_CANDIDATE)] {
        for _ in 0..2 * TimeoutManager::NORMAL_HEARTBEAT_TICKS {
            if replica.sent_to(peer, Command::StartViewChange, NEXT_VIEW) {
                break;
            }
            assert!(replica.owner.tick_partitions(&mut scratch).await.is_none());
        }
    }
    candidate
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartViewChange))
        .await;
    candidate.step(&mut scratch).await;
    assert_eq!(consensus(&candidate), (true, false));
    assert!(!awaits_pass(&candidate), "its view has not started");
    backup
        .owner
        .on_message(candidate.take(HEADLESS_BACKUP, Command::StartViewChange))
        .await;
    stepped(&backup, "its view change", || {
        backup.sent_to(HEADLESS_CANDIDATE, Command::DoViewChange, NEXT_VIEW)
    })
    .await;
    candidate
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::DoViewChange))
        .await;
    stepped(&candidate, "its view", || {
        consensus(&candidate) == (true, true)
    })
    .await;
    candidate.step(&mut scratch).await;

    let revision = candidate.partition(namespace()).created_revision();
    let manifest_key = layout().manifest_key(&partitions::object_prefix(namespace(), revision));
    assert_eq!(store.keys(), Vec::<String>::new());
    pumped(&candidate.owner, async {
        until(&candidate.owner, |_| store.keys().contains(&manifest_key)).await;
    })
    .await;

    let size = store.head(&manifest_key).await.unwrap().size;
    let object = store.get_range(&manifest_key, 0..size).await.unwrap();
    let manifest = PartitionManifest::decode(&object.bytes).unwrap();
    let partition = candidate.partition(namespace());
    assert_eq!(manifest.segments, partition.long_term_segments());
    assert_eq!(manifest.floor, partition.long_term_floor());
    assert!(!partition.manifest_awaits_first_pass());
}

/// A shard gets its writer after its node proved the store is its own. A
/// partition that committed before then sleeps, so no tick visits it: the
/// shard looks over all its partitions once. A tombstoned one is left out.
#[compio::test]
async fn given_a_primary_that_committed_without_a_writer_when_the_shard_gets_one_should_start_its_passes()
 {
    use crate::rewrite_pacing::REWRITE_INTERVAL_START;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    owner.set_fresh_uploader(Some(TestUploader::new()));
    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
    })
    .await;
    let partitions = owner.plane.partitions();
    let mut scratch = Vec::new();
    assert!(owner.tick_partitions(&mut scratch).await.is_none());
    assert!(!paced(&owner, namespace()), "the shard cannot rewrite");

    partitions.tombstone(namespace());
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    assert!(owner.tick_partitions(&mut scratch).await.is_none());
    owner.tick_long_term_rewrites().await;
    partitions.untombstone(&namespace());
    assert!(!paced(&owner, namespace()), "tombstoned");

    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.tick_long_term_rewrites().await;

    assert!(paced(&owner, namespace()));
    compio::time::sleep(REWRITE_INTERVAL_START).await;
    owner.tick_long_term_rewrites().await;
    let partition = partitions.get_by_ns(&namespace()).unwrap();
    assert!(partition.segment_rewrite_running());
}

/// A reader of the bucket finds a long-term segment through the manifest,
/// so the commit of the segment's command is what asks for the manifest.
/// The one this primary stored when its view began lists nothing, and
/// nothing else asks for one here.
#[compio::test]
async fn given_a_manifest_publisher_when_a_long_term_segment_commits_should_publish_the_manifest() {
    use super::object_deletes::Shared;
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
    let revision = partitions
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision();
    let manifest_key = layout().manifest_key(&partitions::object_prefix(namespace(), revision));
    let store = executor.0.store();

    let stored = async || {
        let size = store.head(&manifest_key).await.unwrap().size;
        let object = store.get_range(&manifest_key, 0..size).await.unwrap();
        PartitionManifest::decode(&object.bytes).unwrap()
    };

    pumped(&owner, async {
        let _answers = [submit_send(&owner, 1, 100), submit_send(&owner, 2, 300)];
        until(&owner, |owner| committed_sends(owner) == 2).await;
        owner.request_rewrite_segments(namespace(), revision);
        until(&owner, |_| store.keys().contains(&manifest_key)).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while stored().await.floor != Some(1) {
            assert!(
                std::time::Instant::now() < deadline,
                "no manifest lists the segment"
            );
            compio::time::sleep(crate::CONSENSUS_TICK_INTERVAL).await;
        }
    })
    .await;

    let manifest = stored().await;
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    assert_eq!(manifest.floor, Some(1));
    assert_eq!(manifest.segments, partition.long_term_segments());
}

/// Publishes into a memory store, which refuses the first `refused` puts.
struct RefusingPublisher {
    publisher: partitions::ExecutorManifestPublisher<InlineTierExecutor<MemoryStore>>,
    refused: u32,
    attempts: Cell<u32>,
}

impl partitions::ManifestPublisher for RefusingPublisher {
    fn publish(
        &self,
        manifest: iggy_object_store::PartitionManifest,
        base: partitions::ManifestBase,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, partitions::ManifestPublishOutcome> {
        let attempt = self.attempts.get();
        self.attempts.set(attempt + 1);
        if attempt < self.refused {
            Box::pin(std::future::ready(Ok(Err(ObjectStoreError::Unavailable(
                "503".to_owned(),
            )))))
        } else {
            self.publisher.publish(manifest, base, scope)
        }
    }
}

/// The rewrite of the partition never ends, so no long-term segment commits
/// and nothing else asks for its manifest once the first put failed.
#[compio::test]
async fn given_a_placing_primary_whose_first_manifest_put_fails_when_nothing_commits_should_store_the_manifest_after_the_retry()
 {
    use iggy_object_store::PartitionManifest;
    use partitions::{ExecutorManifestPublisher, MANIFEST_RETRY_AFTER};

    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    owner.set_fresh_uploader(Some(TestUploader::new()));
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    let publisher = Rc::new(RefusingPublisher {
        publisher: ExecutorManifestPublisher::new(
            InlineTierExecutor::new(MemoryStore::new()),
            layout(),
        ),
        refused: 1,
        attempts: Cell::new(0),
    });
    owner.set_manifest_publisher(Some(publisher.clone()));
    let store = publisher.publisher.executor().store();
    let manifest_key = layout().manifest_key(&partitions::object_prefix(
        namespace(),
        staged_revision(&owner),
    ));

    let stored_in = pumped(&owner, async {
        let started = std::time::Instant::now();
        let _answer = submit_send(&owner, 1, 100);
        until(&owner, |owner| {
            committed_sends(owner) == 1 && paced(owner, namespace())
        })
        .await;
        until(&owner, |_| store.keys().contains(&manifest_key)).await;
        started.elapsed()
    })
    .await;

    assert!(stored_in >= MANIFEST_RETRY_AFTER / 2, "{stored_in:?}");
    assert_eq!(publisher.attempts.get(), 2, "the refused put and its retry");
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    assert_eq!(partition.long_term_floor(), None, "nothing was rewritten");
    let size = store.head(&manifest_key).await.unwrap().size;
    let object = store.get_range(&manifest_key, 0..size).await.unwrap();
    let manifest = PartitionManifest::decode(&object.bytes).unwrap();
    assert_eq!(manifest.floor, None);
    assert_eq!(manifest.segments, []);
}

/// The segment cleaner stages only the first pass over a partition. The
/// sends that commit after it are rewritten when the partition's wait is
/// over, which the pump's tick finds.
#[compio::test]
async fn given_a_partition_that_had_a_rewrite_pass_when_more_sends_commit_should_rewrite_them_from_the_tick()
 {
    use super::object_deletes::Shared;
    use crate::rewrite_pacing::{REWRITE_INTERVAL_MAX, REWRITE_INTERVAL_START, RewriteResult};
    use partitions::{ExecutorLongTermWriter, ExecutorObjects, RemoteSegments};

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
    let partitions = owner.plane.partitions();
    partitions.set_remote_segments(Rc::new(RemoteSegments::new(
        Rc::new(ExecutorObjects::new(executor.clone())),
        layout(),
    )));
    let revision = partitions
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision();
    let key = (namespace(), revision);
    let floor = |owner: &IoTestShard| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .long_term_floor()
    };

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        owner.request_rewrite_segments(namespace(), revision);
        until(&owner, |owner| floor(owner) == Some(0)).await;
        let wait = owner.rewrite_pacing.borrow().interval(&key).unwrap();
        assert!(
            wait > REWRITE_INTERVAL_START && wait <= REWRITE_INTERVAL_MAX,
            "a small segment lengthens the wait: {wait:?}"
        );
        // The wait is longer than this test may take, so the next pass is
        // made due after the shortest one.
        owner.rewrite_pacing.borrow_mut().settle(
            key,
            RewriteResult::Resent,
            owner.bus.monotonic_micros(),
        );

        let _second = submit_send(&owner, 2, 100);
        until(&owner, |owner| committed_sends(owner) == 2).await;
        until(&owner, |owner| floor(owner) == Some(1)).await;
        until(&owner, |owner| {
            owner.metrics().long_term_rewrite_lag_value() == 0
        })
        .await;
    })
    .await;

    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    assert_eq!(partition.long_term_segments().len(), 2);
    assert_eq!(partition.long_term_lag(), 0);
}

/// Submit a trim of the long-term log up to `up_to_offset`, as the primary
/// sends one.
fn submit_trim(owner: &IoTestShard, up_to_offset: u64, request: u64) {
    let request = owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .trim_segments_request(up_to_offset, request)
        .unwrap();
    owner.senders[0]
        .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
            request,
            reply: channel(1).0,
            attachment: None,
        }))
        .unwrap();
}

/// A trim changes what the manifest lists, and a reader must stop looking
/// for the segments it removed before their objects go, so its commit asks
/// for the manifest. A trim that removes nothing leaves the manifest in the
/// store as the current one, and asks for none.
#[compio::test]
async fn given_a_manifest_publisher_when_a_trim_commits_should_publish_the_manifest_only_if_it_removed_a_segment()
 {
    use super::object_deletes::Shared;
    use crate::rewrite_pacing::RewriteResult;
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
    let revision = partitions
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision();
    let key = (namespace(), revision);
    let manifest_key = layout().manifest_key(&partitions::object_prefix(namespace(), revision));
    let store = executor.0.store();
    let stored_manifest = async || {
        let size = store.head(&manifest_key).await.ok()?.size;
        let object = store.get_range(&manifest_key, 0..size).await.unwrap();
        Some(PartitionManifest::decode(&object.bytes).unwrap())
    };
    let manifest_with = async |segments: usize| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match stored_manifest().await {
                Some(manifest) if manifest.segments.len() == segments => return manifest,
                _ => assert!(
                    std::time::Instant::now() < deadline,
                    "no manifest of {segments} segments was stored"
                ),
            }
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
    };
    let floor = |owner: &IoTestShard| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .long_term_floor()
    };

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        owner.request_rewrite_segments(namespace(), revision);
        until(&owner, |owner| floor(owner) == Some(0)).await;
        // The wait is longer than this test may take, so the next pass is
        // made due after the shortest one.
        owner.rewrite_pacing.borrow_mut().settle(
            key,
            RewriteResult::Resent,
            owner.bus.monotonic_micros(),
        );
        let _second = submit_send(&owner, 2, 100);
        until(&owner, |owner| floor(owner) == Some(1)).await;
        let listed = manifest_with(2).await;
        assert_eq!((listed.floor, listed.trim_point), (Some(1), None));

        submit_trim(&owner, 0, 1000);
        let trimmed = manifest_with(1).await;
        assert_eq!((trimmed.floor, trimmed.trim_point), (Some(1), Some(0)));
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        assert_eq!(trimmed.segments, partition.long_term_segments());

        let commits = committed(&owner, namespace());
        submit_trim(&owner, 0, 1001);
        until(&owner, |owner| committed(owner, namespace()) > commits).await;
        for _ in 0..20 {
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
        assert_eq!(
            stored_manifest().await.unwrap().published_at,
            trimmed.published_at,
            "the manifest in the store is the one of the first trim"
        );
    })
    .await;
}

/// A delete pass over a partition that places its batches lists the
/// objects of its long-term segments. An object that the log does not list
/// and may still come to list is kept, and the shard reports how many of
/// those its partitions found.
#[compio::test]
async fn given_a_placing_partition_when_a_delete_pass_runs_should_list_its_long_term_objects_and_report_the_unannounced()
 {
    use super::object_deletes::Shared;
    use iggy_object_store::{LongTermKey, PutBody, PutOptions, SegmentObject};
    use partitions::{
        ExecutorDeleter, ExecutorLongTermWriter, ExecutorObjects, ObjectDeleteWork, RemoteSegments,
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
    owner.set_object_deleter(Some(Rc::new(ExecutorDeleter::new(
        executor.clone(),
        layout(),
    ))));
    let partitions = owner.plane.partitions();
    partitions.set_remote_segments(Rc::new(RemoteSegments::new(
        Rc::new(ExecutorObjects::new(executor.clone())),
        layout(),
    )));
    let revision = partitions
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision();
    let floor = |owner: &IoTestShard| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .long_term_floor()
    };
    let store = executor.0.store();
    // From where the segment of the log starts to above its floor, as a
    // primary stores that lost to the one whose segment the log lists.
    let unannounced: Vec<String> = SegmentObject::ALL
        .iter()
        .map(|object| {
            layout().long_term_key(&LongTermKey {
                prefix: partitions::object_prefix(namespace(), revision),
                start_offset: 0,
                end_offset: 5,
                object: *object,
            })
        })
        .collect();
    for key in &unannounced {
        store
            .put(key, PutBody::from_bytes(vec![1]), &PutOptions::default())
            .await
            .unwrap();
    }

    pumped(&owner, async {
        let _answers = [submit_send(&owner, 1, 100), submit_send(&owner, 2, 300)];
        until(&owner, |owner| committed_sends(owner) == 2).await;
        owner.request_rewrite_segments(namespace(), revision);
        until(&owner, |owner| floor(owner) == Some(1)).await;
        assert_eq!(owner.metrics().long_term_unannounced_objects_value(), 0);

        owner.request_delete_objects(namespace(), revision, IggyTimestamp::now(), 0);
        until(&owner, |owner| {
            owner.metrics().long_term_unannounced_objects_value() == 1
        })
        .await;
    })
    .await;

    let keys = store.keys();
    assert!(unannounced.iter().all(|key| keys.contains(key)));
    let partition = owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .unwrap();
    assert!(
        !matches!(
            partition.begin_object_delete(IggyTimestamp::now(), 0),
            Some((job, _)) if matches!(job.work, ObjectDeleteWork::SweepLongTerm { .. })
        ),
        "the partition listed its objects in this view"
    );
}
