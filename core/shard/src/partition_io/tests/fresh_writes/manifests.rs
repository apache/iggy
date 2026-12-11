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

/// What one manifest that a [`TimedPublisher`] stored lists: when it was
/// built, in microseconds since the Unix epoch, its floor, and how many
/// segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StoredManifest {
    published_at: u64,
    floor: Option<u64>,
    segments: usize,
}

/// Publishes into a recording memory store, and notes every manifest it
/// stores. A manifest carries the time its pass started, so the notes say
/// when each put started on the clock that the interval between them
/// keeps to.
struct TimedPublisher {
    publisher: ExecutorManifestPublisher<InlineTierExecutor<RecordingStore<MemoryStore>>>,
    stored: RefCell<Vec<StoredManifest>>,
}

impl TimedPublisher {
    /// A publisher, and the calls that its store gets.
    fn new() -> (Rc<Self>, StoreCalls) {
        let store = RecordingStore::new(MemoryStore::new());
        let calls = store.calls();
        let publisher = Rc::new(Self {
            publisher: ExecutorManifestPublisher::new(InlineTierExecutor::new(store), layout()),
            stored: RefCell::default(),
        });
        (publisher, calls)
    }

    fn stored(&self) -> Vec<StoredManifest> {
        self.stored.borrow().clone()
    }

    /// The segments of the last manifest it stored.
    fn last_segments(&self) -> Option<usize> {
        self.stored.borrow().last().map(|stored| stored.segments)
    }
}

impl ManifestPublisher for TimedPublisher {
    fn publish(
        &self,
        manifest: PartitionManifest,
        base: ManifestBase,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, ManifestPublishOutcome> {
        self.stored.borrow_mut().push(StoredManifest {
            published_at: manifest.published_at,
            floor: manifest.floor,
            segments: manifest.segments.len(),
        });
        self.publisher.publish(manifest, base, scope)
    }
}

/// [`merging_owner`] without a merger, whose manifests go to a
/// [`TimedPublisher`]. Returns the calls of its store and the key of the
/// fixture's manifest too.
#[allow(clippy::future_not_send)]
async fn timed_manifest_owner(
    directory: &Path,
) -> (IoTestShard, Rc<TimedPublisher>, StoreCalls, String) {
    let owner = Box::pin(placing_owner(directory)).await;
    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    owner.set_fresh_uploader(Some(Rc::new(ExecutorFreshUploader::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_long_term_writer(Some(Rc::new(ExecutorLongTermWriter::new(
        executor.clone(),
        layout(),
    ))));
    owner
        .plane
        .partitions()
        .set_remote_segments(Rc::new(RemoteSegments::new(
            Rc::new(ExecutorObjects::new(executor)),
            layout(),
        )));
    let (publisher, calls) = TimedPublisher::new();
    owner.set_manifest_publisher(Some(publisher.clone()));
    let manifest_key = layout().manifest_key(&partitions::object_prefix(
        namespace(),
        staged_revision(&owner),
    ));
    (owner, publisher, calls, manifest_key)
}

/// The puts of `key` that `calls` holds.
fn puts_of(calls: &StoreCalls, key: &str) -> usize {
    calls
        .all()
        .iter()
        .filter(|call| matches!(call, StoreCall::Put { key: put, .. } if put == key))
        .count()
}

fn micros_of(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap()
}

/// A change of the long-term log right after a store waits out the store
/// interval. Nothing else commits and the shard paces no rewrite of the
/// partition, so the pump's tick is what stores it.
#[compio::test]
async fn given_a_long_term_change_right_after_a_manifest_store_when_nothing_else_happens_should_store_it_once_the_interval_passed()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, publisher, calls, manifest_key) =
        Box::pin(timed_manifest_owner(directory.path())).await;
    let revision = staged_revision(&owner);

    pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        until(&owner, |_| publisher.last_segments() == Some(1)).await;
        owner
            .rewrite_pacing
            .borrow_mut()
            .forget(&(namespace(), revision));

        publish_healthy_segments(&owner, 2).await;

        until(&owner, |_| publisher.last_segments() == Some(2)).await;
    })
    .await;

    let stored = publisher.stored();
    let [.., before, last] = stored.as_slice() else {
        panic!("a manifest before the change and one after it: {stored:?}");
    };
    let waited = last.published_at - before.published_at;
    assert!(
        waited >= micros_of(MANIFEST_STORE_INTERVAL)
            && waited < micros_of(MANIFEST_STORE_INTERVAL + Duration::from_millis(500)),
        "stored {waited} us after the one before"
    );
    assert_eq!(puts_of(&calls, &manifest_key), stored.len());
}

/// A pass that the store interval held back leaves the partition among the
/// held ones. The tick stages its pass once the interval passed and not
/// before, whether or not the shard paces the partition or wakes it.
#[compio::test]
async fn given_a_pass_held_by_the_store_interval_when_the_tick_runs_should_stage_it_only_once_the_interval_passed()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, publisher, _calls, _manifest_key) =
        Box::pin(timed_manifest_owner(directory.path())).await;
    let revision = staged_revision(&owner);
    pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        until(&owner, |_| publisher.last_segments() == Some(1)).await;
        publish_healthy_segments(&owner, 2).await;
        compio::time::sleep(TASK_POLL_INTERVAL).await;
    })
    .await;
    // The pump stopped: settle the publish it left, and drop the rest.
    while let Ok(frame) = owner.inbox.try_recv() {
        if let ShardFrame::Lifecycle(LifecycleFrame::ManifestPublishFinished(finished)) = frame {
            owner.on_manifest_publish_finished(&finished);
        }
    }
    assert_eq!(publisher.last_segments(), Some(1), "the change waits");
    let started = publisher.stored().last().unwrap().published_at;
    let at = |micros: u64| IggyTimestamp::from(started + micros);
    owner.manifests_held.borrow_mut().clear();

    owner.on_publish_manifest(namespace(), revision, at(1));

    assert_eq!(publisher.last_segments(), Some(1));
    assert!(
        owner
            .manifests_held
            .borrow()
            .contains(&(namespace(), revision))
    );
    owner.stage_held_manifest_passes(at(micros_of(MANIFEST_STORE_INTERVAL) - 1));
    assert!(
        owner.inbox.try_recv().is_err(),
        "no pass before the interval"
    );
    owner.stage_held_manifest_passes(at(micros_of(MANIFEST_STORE_INTERVAL)));
    assert!(matches!(
        owner.inbox.try_recv(),
        Ok(ShardFrame::Lifecycle(LifecycleFrame::PublishManifest { namespace: staged, .. }))
            if staged == namespace()
    ));
    assert!(owner.manifests_held.borrow().is_empty());
}

/// Long-term segments commit every few milliseconds for seconds. The
/// manifest is put at most once a second, each put lists the log as it was
/// then, and the last one lists every segment once the changes stop.
#[compio::test]
async fn given_long_term_changes_every_few_milliseconds_for_seconds_when_storing_manifests_should_put_each_at_most_once_a_second()
 {
    const BUSY_FOR: Duration = Duration::from_secs(4);
    let directory = tempfile::tempdir().unwrap();
    let (owner, publisher, calls, manifest_key) =
        Box::pin(timed_manifest_owner(directory.path())).await;

    let (changes, busy) = pumped(&owner, async {
        send_and_rewrite(&owner, 1).await;
        let started = std::time::Instant::now();
        let mut segments = 1;
        while started.elapsed() < BUSY_FOR {
            segments += 1;
            publish_healthy_segments(&owner, segments).await;
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        let busy = started.elapsed();
        until(&owner, |_| publisher.last_segments() == Some(segments)).await;
        (segments - 1, busy)
    })
    .await;

    let stored = publisher.stored();
    eprintln!(
        "{changes} long-term changes in {busy:?}: {} manifest puts",
        stored.len()
    );
    assert_eq!(puts_of(&calls, &manifest_key), stored.len());
    for pair in stored.windows(2) {
        assert!(
            pair[1].published_at - pair[0].published_at >= micros_of(MANIFEST_STORE_INTERVAL),
            "two puts less than the interval apart: {pair:?}"
        );
    }
    let mut per_second = BTreeMap::new();
    for manifest in &stored {
        *per_second
            .entry(manifest.published_at / 1_000_000)
            .or_insert(0) += 1;
    }
    assert!(per_second.values().all(|puts| *puts == 1), "{per_second:?}");
    assert!(
        stored.windows(2).all(|pair| pair[0].floor <= pair[1].floor),
        "{stored:?}"
    );
    assert!(changes > 50 && stored.len() < changes / 10, "{stored:?}");
}

/// [`placing_owner`] with an uploader and a rewrite that never ends, whose
/// sends wait past a backlog of `limit` bytes.
#[allow(clippy::future_not_send)]
async fn backlog_owner(directory: &Path, limit: u64) -> IoTestShard {
    let owner = Box::pin(placing_owner(directory)).await;
    owner.set_fresh_uploader(Some(TestUploader::new()));
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.set_long_term_backlog_limit(limit);
    owner
}

/// The backlog `partition` counted, if it did.
fn backlog_of(owner: &IoTestShard, partition: IggyNamespace) -> Option<u64> {
    owner
        .plane
        .partitions()
        .get_by_ns(&partition)
        .unwrap()
        .long_term_backlog()
}

fn delayed_sends(owner: &IoTestShard) -> u64 {
    owner.metrics().long_term_backlog_value().1
}

/// Commit a send to [`namespace`], and have a pass count the partition's
/// backlog, which is then the bytes of that send.
#[allow(clippy::future_not_send)]
async fn commit_and_count_a_backlog(owner: &IoTestShard) -> u64 {
    let _first = submit_send(owner, 1, 100);
    until(owner, |owner| committed_sends(owner) == 1).await;
    owner.request_rewrite_segments(namespace(), staged_revision(owner));
    until(owner, |owner| backlog_of(owner, namespace()).is_some()).await;
    backlog_of(owner, namespace()).unwrap()
}

/// Past the limit, each send to the partition waits the longest delay
/// before the shard takes it, and a later send waits behind it even once
/// the limit is off. A partition below the limit is not slowed.
#[compio::test]
async fn given_a_backlog_past_the_limit_when_sends_arrive_should_delay_the_sends_to_that_partition_only()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(backlog_owner(directory.path(), 1)).await;
    let other = place_other_partition(&owner);
    let other_revision = owner
        .plane
        .partitions()
        .get_by_ns(&other)
        .unwrap()
        .created_revision();

    let (backlog, waited) = pumped(&owner, async {
        let backlog = commit_and_count_a_backlog(&owner).await;
        owner.request_rewrite_segments(other, other_revision);
        until(&owner, |owner| backlog_of(owner, other) == Some(0)).await;
        until(&owner, |owner| {
            owner.metrics().long_term_backlog_value().0 == i64::try_from(backlog).unwrap()
        })
        .await;

        let sent = owner.bus.monotonic_micros();
        let _held = submit_send(&owner, 2, 100);
        until(&owner, |owner| delayed_sends(owner) == 1).await;
        assert_eq!(committed_sends(&owner), 1, "held, not taken");
        let due_in = owner
            .fresh_uploads_deadline()
            .unwrap()
            .saturating_sub(owner.bus.monotonic_micros());
        assert!(
            Duration::from_micros(due_in) <= BACKLOG_DELAY_MAX,
            "the delay is capped: {due_in}"
        );
        owner.set_long_term_backlog_limit(0);
        let _behind = submit_send(&owner, 3, 300);
        until(&owner, |owner| {
            delayed_sends(owner) == 2 || committed_sends(owner) > 1
        })
        .await;
        owner.set_long_term_backlog_limit(1);
        let _other = submit_send_to(&owner, other, 4, 100);
        until(&owner, |owner| committed(owner, other) == 1).await;
        until(&owner, |owner| committed_sends(owner) == 3).await;
        (
            backlog,
            Duration::from_micros(owner.bus.monotonic_micros() - sent),
        )
    })
    .await;

    assert!(backlog > 1);
    assert_eq!(
        delayed_sends(&owner),
        2,
        "the held send and the one behind it"
    );
    assert!(waited >= BACKLOG_DELAY_MAX, "{waited:?}");
    let placed = stored_placed_batches(directory.path());
    assert_eq!(placed.len(), 3);
    assert!(
        placed[1].placement.length < placed[2].placement.length,
        "the held send committed before the one behind it"
    );
}

/// A send to a partition that does not place its batches goes straight to
/// it, past the fresh writes. The shard counts it among the sends that wait
/// on it until it is answered, so that the rewrites keep to their share
/// under a load of such sends too.
#[compio::test]
async fn given_a_send_that_goes_straight_to_its_partition_when_it_waits_should_count_it_until_it_is_answered()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .unwrap()
        .set_runtime_options(TopicRuntimeOptions {
            messages_required_to_save: Some(1),
            ..Default::default()
        });
    let stuck = stuck_partition(&owner);
    owner
        .plane
        .partitions()
        .get_mut_by_ns(&stuck)
        .unwrap()
        .register_builtin_state_machines()
        .unwrap();
    let direct_sends = owner.rewrite_pacing.borrow().direct_sends();

    pumped(&owner, async {
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| !answer.is_empty()).await;
        assert!(answer.try_recv().unwrap().is_some());
        until(&owner, |_| direct_sends.get() == 0).await;

        let _unanswered = submit_send_to(&owner, stuck, 2, 100);
        until(&owner, |_| direct_sends.get() == 1).await;
        compio::time::sleep(TASK_POLL_INTERVAL * 10).await;
        assert_eq!(direct_sends.get(), 1, "the send is not answered");
    })
    .await;
    assert_eq!(owner.fresh_writes.unanswered_sends().borrow().len(), 0);
}

/// While a partition is past its limit, its sends wait for the rewrites
/// and not behind them, so the rewrites of the shard stop keeping to their
/// share of its time. Back under the limit, they keep to it again.
#[compio::test]
async fn given_a_backlog_past_the_limit_when_the_tick_runs_should_let_the_rewrites_run_flat_out() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(backlog_owner(directory.path(), 1)).await;
    let behind = owner.rewrite_pacing.borrow().behind();

    pumped(&owner, async {
        let backlog = commit_and_count_a_backlog(&owner).await;
        until(&owner, |owner| {
            owner.metrics().long_term_backlog_value().0 == i64::try_from(backlog).unwrap()
        })
        .await;
        assert!(behind.get(), "past the limit");
        owner.set_long_term_backlog_limit(0);
        until(&owner, |_| !behind.get()).await;
    })
    .await;
}

/// An operator sees which partition lags: the shard leaves the messages and
/// the bytes each placing partition it leads has yet to rewrite where a
/// scrape reads them. A partition whose rewrites keep up reports zero.
#[compio::test]
async fn given_placing_partitions_this_shard_leads_when_the_tick_runs_should_report_the_lag_of_each()
 {
    use crate::metrics::LongTermLag;

    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(backlog_owner(directory.path(), 0)).await;
    let other = place_other_partition(&owner);
    let other_revision = owner
        .plane
        .partitions()
        .get_by_ns(&other)
        .unwrap()
        .created_revision();
    let lags = |owner: &IoTestShard| {
        let mut lags = owner.metrics().long_term_lags();
        lags.sort_by_key(|lag| lag.namespace.inner());
        lags
    };
    assert_eq!(lags(&owner), []);

    let backlog = pumped(&owner, async {
        let backlog = commit_and_count_a_backlog(&owner).await;
        owner.request_rewrite_segments(other, other_revision);
        until(&owner, |owner| backlog_of(owner, other) == Some(0)).await;
        until(&owner, |owner| lags(owner).len() == 2).await;
        let _second = submit_send(&owner, 2, 300);
        until(&owner, |owner| committed_sends(owner) == 2).await;
        until(&owner, |owner| lags(owner)[0].messages == 2).await;
        backlog
    })
    .await;

    let lags = lags(&owner);
    assert_eq!(
        lags[1],
        LongTermLag {
            namespace: other,
            messages: 0,
            bytes: Some(0),
        }
    );
    assert_eq!((lags[0].namespace, lags[0].messages), (namespace(), 2));
    assert!(lags[0].bytes > Some(backlog), "both sends: {lags:?}");
    assert_eq!(lags[0].bytes, backlog_of(&owner, namespace()));
}

/// Below the limit, or with no limit, a send is taken at once, however
/// large the backlog.
#[compio::test]
async fn given_a_backlog_below_the_limit_or_no_limit_when_a_send_arrives_should_take_it_at_once() {
    for limit in [LONG_TERM_BACKLOG_LIMIT, 0] {
        let directory = tempfile::tempdir().unwrap();
        let owner = Box::pin(backlog_owner(directory.path(), limit)).await;

        pumped(&owner, async {
            let backlog = commit_and_count_a_backlog(&owner).await;
            assert!(backlog > 0);
            let _second = submit_send(&owner, 2, 100);
            until(&owner, |owner| committed_sends(owner) == 2).await;
        })
        .await;

        assert_eq!(delayed_sends(&owner), 0, "limit {limit}");
    }
}

/// A held send counts in neither the share of its partition nor the cap of
/// the shard while it waits, so sends held together are not turned away
/// for the room they would take. The shard checks it against both when it
/// takes it, as it checks a send that has just arrived.
#[compio::test]
async fn given_sends_held_for_the_backlog_when_they_wait_should_count_in_neither_the_share_nor_the_cap()
 {
    let send_bytes = usize::try_from(FRESH_PARTITION_PENDING_BYTES_MAX / 2).unwrap() - 64 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(backlog_owner(directory.path(), 1)).await;

    pumped(&owner, async {
        commit_and_count_a_backlog(&owner).await;
        let mut held = Vec::new();
        for request in 2..=4 {
            held.push(submit_send_when_room(&owner, request, send_bytes).await);
        }
        until(&owner, |owner| delayed_sends(owner) == 3).await;

        assert_eq!(owner.fresh_pending_bytes(namespace()), (0, 0));
        assert!(held.iter().all(|answer| answer.is_empty()));
        assert_eq!(owner.metrics().fresh_load_value().1, 0, "none denied");
        assert_eq!(owner.metrics().fresh_cap_denials_value(), (0, 0));

        until(&owner, |owner| committed_sends(owner) >= 2).await;
    })
    .await;
}

/// A small segment lengthens the wait between passes to its longest. Once
/// the backlog is past the limit, the next pass runs without waiting it out.
#[compio::test]
async fn given_a_backlog_past_the_limit_when_the_partition_waits_out_its_interval_should_rewrite_it_at_once()
 {
    use super::object_deletes::Shared;
    use crate::rewrite_pacing::REWRITE_INTERVAL_MAX;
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
    owner
        .plane
        .partitions()
        .set_remote_segments(Rc::new(RemoteSegments::new(
            Rc::new(ExecutorObjects::new(executor.clone())),
            layout(),
        )));
    owner.set_long_term_backlog_limit(1);
    let revision = staged_revision(&owner);
    let floor = |owner: &IoTestShard| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .long_term_floor()
    };

    let rewritten_in = pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        owner.request_rewrite_segments(namespace(), revision);
        until(&owner, |owner| floor(owner) == Some(0)).await;
        assert_eq!(
            owner
                .rewrite_pacing
                .borrow()
                .interval(&(namespace(), revision)),
            Some(REWRITE_INTERVAL_MAX)
        );

        let sent = std::time::Instant::now();
        let _second = submit_send(&owner, 2, 100);
        until(&owner, |owner| floor(owner) == Some(1)).await;
        sent.elapsed()
    })
    .await;

    assert!(rewritten_in < REWRITE_INTERVAL_MAX / 4, "{rewritten_in:?}");
}

/// The ceiling the shard was given bounds the wait that a small segment
/// lengthens, as `[geo] long_term_rewrite_max_interval` sets it.
#[compio::test]
async fn given_a_rewrite_ceiling_of_two_seconds_when_a_small_segment_settles_should_wait_two_seconds()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    owner.set_long_term_rewrite_max_interval(Duration::from_secs(2));

    let wait = Box::pin(wait_after_a_small_segment(&owner)).await;

    assert_eq!(wait, Some(Duration::from_secs(2)));
}

/// A topic's own ceiling wins over the shard's, for its partitions alone.
#[compio::test]
async fn given_a_topic_with_its_own_rewrite_ceiling_when_a_small_segment_settles_should_wait_that_long()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner_of_geo_topic(
        directory.path(),
        iggy_common::GeoTopicDurations {
            long_term_rewrite_max_interval: Some(iggy_common::IggyDuration::new(
                Duration::from_secs(3),
            )),
            ..iggy_common::GeoTopicDurations::default()
        },
    ))
    .await;
    owner.set_long_term_rewrite_max_interval(Duration::from_secs(2));

    let wait = Box::pin(wait_after_a_small_segment(&owner)).await;

    assert_eq!(wait, Some(Duration::from_secs(3)));
}

/// The wait of the partition [`namespace`] after its first rewrite stored
/// a segment of one small send, which lengthens the wait to its ceiling.
#[allow(clippy::future_not_send)]
async fn wait_after_a_small_segment(owner: &IoTestShard) -> Option<Duration> {
    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    owner.set_fresh_uploader(Some(Rc::new(ExecutorFreshUploader::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_long_term_writer(Some(Rc::new(ExecutorLongTermWriter::new(
        executor.clone(),
        layout(),
    ))));
    owner
        .plane
        .partitions()
        .set_remote_segments(Rc::new(RemoteSegments::new(
            Rc::new(ExecutorObjects::new(executor.clone())),
            layout(),
        )));
    let revision = staged_revision(owner);
    let floor = |owner: &IoTestShard| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .long_term_floor()
    };

    pumped(owner, async {
        let _first = submit_send(owner, 1, 100);
        until(owner, |owner| committed_sends(owner) == 1).await;
        owner.request_rewrite_segments(namespace(), revision);
        until(owner, |owner| floor(owner) == Some(0)).await;
        owner
            .rewrite_pacing
            .borrow()
            .interval(&(namespace(), revision))
    })
    .await
}
