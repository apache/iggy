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

/// Stores the object, and then holds the answer back until told.
struct HeldUploader {
    uploader: MemoryUploader,
    release: RefCell<Option<futures::channel::oneshot::Receiver<()>>>,
}

impl FreshObjectUploader for HeldUploader {
    fn upload(
        &self,
        object_id: FreshObjectId,
        bytes: bytes::Bytes,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshUploadOutcome> {
        let upload = self.uploader.upload(object_id, bytes, scope);
        let release = self.release.borrow_mut().take();
        Box::pin(async move {
            let outcome = upload.await;
            if let Some(release) = release {
                let _ = release.await;
            }
            outcome
        })
    }
}

/// A store that does not answer holds back the sends of its window and
/// nothing else: the pump keeps running, and a partition that keeps its
/// batches whole commits a send meanwhile. The producer of the held send is
/// answered only after the store answered and the placement committed.
#[compio::test]
async fn given_a_store_that_does_not_answer_when_sends_wait_for_it_should_keep_serving_other_partitions()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let (release, held) = futures::channel::oneshot::channel();
    let uploader = Rc::new(HeldUploader {
        uploader: ExecutorFreshUploader::new(InlineTierExecutor::new(MemoryStore::new()), layout()),
        release: RefCell::new(Some(held)),
    });
    owner.set_fresh_uploader(Some(uploader.clone()));
    let whole = IggyNamespace::new(0, 0, 1);
    let committed = |owner: &IoTestShard, namespace: IggyNamespace| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .commit_min()
    };

    let answer = pumped(&owner, async {
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| {
            uploader.uploader.executor().store().keys().len() == 1
        })
        .await;

        let (reply, other) = channel(1);
        owner.senders[0]
            .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
                request: send_request(whole, 2),
                reply,
                attachment: None,
            }))
            .unwrap();
        until(&owner, |owner| committed(owner, whole) == 1).await;
        until(&owner, |_| !other.is_empty()).await;
        assert!(
            answer.is_empty(),
            "the object is stored and the store has not answered: no answer yet"
        );
        assert_eq!(committed(&owner, namespace()), 0);

        release.send(()).unwrap();
        until(&owner, |owner| committed_sends(owner) == 1).await;
        until(&owner, |_| !answer.is_empty()).await;
        answer
    })
    .await;

    assert!(answer.try_recv().unwrap().is_some());
    let (stored, refused, bytes) = owner.metrics().fresh_uploads_value();
    assert_eq!((stored, refused), (1, 0));
    assert!(bytes > 100);
}

/// The sends of every placing partition of the shard go into the object of
/// the open window, so the uploads follow the windows and not the
/// partitions.
#[compio::test]
async fn given_sends_to_two_placing_partitions_in_one_window_when_it_closes_should_store_one_object()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let other = place_other_partition(&owner);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(LONG_INTERVAL, 1);

    pumped(&owner, async {
        // Stored at once, so the two sends after it share the next window.
        let _alone = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _first = submit_send(&owner, 2, 100);
        let _second = submit_send_to(&owner, other, 3, 100);
        until(&owner, |owner| {
            committed_sends(owner) == 2 && committed(owner, other) == 1
        })
        .await;
    })
    .await;

    assert_eq!(uploader.store().keys().len(), 2);
    assert_eq!(owner.metrics().fresh_uploads_value().0, 2);
}

/// Every placing partition of the shard writes into the same window, so the
/// store gets one object per upload interval however many partitions send
/// within it.
#[compio::test]
async fn given_sends_to_many_placing_partitions_when_they_arrive_within_an_interval_should_store_objects_by_window_and_not_by_partition()
 {
    const PARTITIONS: usize = 64;
    const ROUNDS: u64 = 3;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let placing = place_partitions(&owner, PARTITIONS);
    assert_eq!(placing.len(), PARTITIONS);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    // Free slots throughout, so only the interval holds an upload back.
    owner.set_fresh_upload_pace(LONG_INTERVAL, 4);

    pumped(&owner, async {
        let mut request = 0;
        for round in 1..=ROUNDS {
            for partition in &placing {
                request += 1;
                // Offered as the pump offers a send it routed. The pump
                // itself refuses a partition that the fixture's metadata
                // does not list.
                owner.offer_fresh_send(
                    sized_send_request(*partition, request, 100),
                    channel(1).0,
                    None,
                );
            }
            until(&owner, |owner| {
                placing
                    .iter()
                    .all(|partition| committed(owner, *partition) == round)
            })
            .await;
        }
    })
    .await;

    let objects = uploader.store().keys().len();
    // The sends of a round arrive together. The first is stored alone when
    // the shard is idle by then, and the window of the others is one object.
    let windows = 2 * usize::try_from(ROUNDS).unwrap();
    assert!(
        (1..=windows).contains(&objects),
        "{objects} objects for {PARTITIONS} partitions in {ROUNDS} rounds"
    );
    let (stored, refused, bytes) = owner.metrics().fresh_uploads_value();
    assert_eq!((stored, refused), (objects as u64, 0));
    let scrape = owner.metrics.scrape();
    for series in [
        format!("fresh_object_size_bytes_count {objects}"),
        format!("fresh_object_size_bytes_sum {bytes}.0"),
    ] {
        assert!(
            scrape.lines().any(|line| line == series),
            "{series} is not in the scrape:\n{scrape}"
        );
    }
}

/// Objects can finish in any order, and the sends of a partition still
/// commit in the order they came.
#[compio::test]
async fn given_two_uploads_when_the_later_object_is_stored_first_should_commit_the_sends_in_the_order_they_came()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let second = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;

        uploader.settle(1, true);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().0 == 1).await;
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(committed_sends(&owner), 0);
        assert!(second.is_empty(), "the send before it waits for its object");
        assert_eq!(owner.metrics().fresh_load_value().3, 2);

        uploader.settle(0, true);
        until(&owner, |owner| committed_sends(owner) == 2).await;
    })
    .await;

    let placed = stored_placed_batches(directory.path());
    assert_eq!(
        placed
            .iter()
            .map(|placed| (placed.header.base_offset, placed.placement.object_id))
            .collect::<Vec<_>>(),
        [(0, uploader.object_id(0)), (1, uploader.object_id(1))]
    );
    assert_eq!(owner.metrics().fresh_load_value(), (0, 0, 0, 0));
}

/// A partition holds only so many requests at once. The sends past that
/// wait on the shard for room, and their messages are not stored in vain.
#[compio::test]
async fn given_more_sends_than_a_partition_has_room_for_when_their_object_is_stored_should_commit_them_all()
 {
    const SENDS: u64 =
        2 * (consensus::PIPELINE_PREPARE_QUEUE_MAX + consensus::PIPELINE_REQUEST_QUEUE_MAX) as u64;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);

    let answers = pumped(&owner, async {
        let first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        // The one upload slot is taken, so these share the next object.
        let mut answers = vec![first];
        for request in 2..=SENDS {
            answers.push(submit_send_when_room(&owner, request, 100).await);
        }
        until(&owner, |owner| {
            owner.metrics().fresh_load_value().3 == i64::try_from(SENDS).unwrap()
        })
        .await;
        let (held, pending) = owner.fresh_pending_bytes(namespace());
        assert!(held > 0 && held == pending);
        uploader.settle(0, true);
        until(&owner, |_| uploader.started() == 2).await;
        uploader.settle(1, true);
        until(&owner, |owner| committed_sends(owner) == SENDS).await;
        until(&owner, |_| answers.iter().all(|answer| !answer.is_empty())).await;
        answers
    })
    .await;

    assert_eq!(answers.len() as u64, SENDS);
    assert_eq!(uploader.keys().len(), 2);
    let (_, denied, _, staged) = owner.metrics().fresh_load_value();
    assert_eq!((denied, staged), (0, 0));
    assert_eq!(owner.fresh_pending_bytes(namespace()), (0, 0));
    let placed = stored_placed_batches(directory.path());
    assert_eq!(
        placed
            .iter()
            .map(|placed| placed.header.base_offset)
            .collect::<Vec<_>>(),
        (0..SENDS).collect::<Vec<_>>()
    );
}

#[compio::test]
async fn given_a_store_that_fails_once_when_uploading_should_try_again_under_the_same_id_and_commit()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    uploader.fails_first.set(1);
    owner.set_fresh_uploader(Some(uploader.clone()));

    let answer = pumped(&owner, async {
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        until(&owner, |_| !answer.is_empty()).await;
        answer
    })
    .await;

    assert!(answer.try_recv().unwrap().is_some());
    assert_eq!(uploader.attempts.get(), 2);
    let keys = uploader.store().keys();
    assert_eq!(keys.len(), 1);
    assert_eq!(
        stored_placed_batches(directory.path())[0]
            .placement
            .object_id,
        layout().parse_fresh_key(&keys[0]).unwrap()
    );
    let (stored, refused, _) = owner.metrics().fresh_uploads_value();
    assert_eq!((stored, refused), (1, 0));
    let (retries, denied, ..) = owner.metrics().fresh_load_value();
    assert_eq!((retries, denied), (1, 0));
}

/// The producer of a send in an object the store failed sends it again. A
/// later send of the same partition must not commit ahead of it, so it is
/// answered the same way. The sends of other partitions are not held back.
#[compio::test]
async fn given_an_object_the_store_fails_for_good_when_later_sends_wait_should_answer_those_of_its_partitions_and_commit_the_rest()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let other = place_other_partition(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);

    pumped(&owner, async {
        let failed = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let later = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        // Both upload slots are taken, so this one waits in the window.
        let unrelated = submit_send_to(&owner, other, 3, 100);

        // The first object fails on every attempt. Each one starts after the
        // one before it failed.
        for (attempt, started) in [(0, 3), (2, 4)] {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == started).await;
            assert_eq!(uploader.object_id(started - 1), uploader.object_id(0));
            assert!(failed.is_empty() && later.is_empty());
        }
        uploader.settle(3, false);
        until(&owner, |_| !failed.is_empty() && !later.is_empty()).await;
        assert!(unrelated.is_empty());
        // The object of the later send still uploads, and holds its bytes.
        let (failed_partition, pending) = owner.fresh_pending_bytes(namespace());
        let (unrelated_bytes, _) = owner.fresh_pending_bytes(other);
        assert!(failed_partition > 0 && unrelated_bytes > 0);
        assert_eq!(pending, failed_partition + unrelated_bytes);

        // The slot of the failed object goes to the window.
        until(&owner, |_| uploader.started() == 5).await;
        uploader.settle(1, true);
        until(&owner, |owner| {
            owner.fresh_pending_bytes(namespace()).0 == 0
        })
        .await;
        uploader.settle(4, true);
        until(&owner, |owner| committed(owner, other) == 1).await;
        until(&owner, |_| !unrelated.is_empty()).await;
        until(&owner, |owner| owner.metrics().fresh_uploads_value().0 == 2).await;
    })
    .await;

    assert_eq!(committed(&owner, namespace()), 0);
    let (stored, refused, _) = owner.metrics().fresh_uploads_value();
    assert_eq!((stored, refused), (2, 1));
    assert_eq!(owner.metrics().fresh_load_value(), (2, 2, 0, 0));
    assert_eq!(owner.fresh_pending_bytes(other), (0, 0));
}

/// The store failed an object for good, and with it every send of the same
/// partition behind it, while the object of those later sends still
/// uploaded. Nothing reads that object once it is stored, so the shard does
/// not hold it.
#[compio::test]
async fn given_an_object_whose_sends_were_all_answered_when_its_upload_ends_should_not_hold_it() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);
    let cache = partitions::ReadCache::new(partitions::ReadCacheSettings {
        cache_bytes: 0,
        block_bytes: 256 * 1024,
        read_ahead: 0,
        read_ahead_fetches: 4,
        read_ahead_fetch_bytes: 32 * 1024 * 1024,
    });
    owner.plane.partitions().set_remote_segments(Rc::new(
        partitions::RemoteSegments::new(Rc::new(MemoryStore::new()), layout())
            .with_cache(Rc::new(MemoryStore::new()), &cache),
    ));

    pumped(&owner, async {
        let failed = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let later = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        for (attempt, started) in [(0, 3), (2, 4)] {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == started).await;
        }
        uploader.settle(3, false);
        until(&owner, |_| !failed.is_empty() && !later.is_empty()).await;

        uploader.settle(1, true);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().0 == 1).await;
    })
    .await;

    assert_eq!(cache.take_metrics().held_bytes, 0);
}

/// The interval counts from the start of the last upload. A send that finds
/// it passed is stored at once, and one that comes sooner waits for the rest
/// of it.
#[compio::test]
async fn given_an_idle_shard_when_sends_arrive_should_upload_the_first_at_once_and_the_next_an_interval_after_it()
 {
    const INTERVAL: Duration = Duration::from_secs(1);
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(INTERVAL, 4);
    // Objects of proof rows alone go out beside the windows.
    let stored = |count: u64| data_objects_stored(&owner) == count;

    pumped(&owner, async {
        assert_eq!(owner.fresh_uploads_deadline(), None);
        let first_sent = std::time::Instant::now();
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| stored(1)).await;
        assert!(first_sent.elapsed() < INTERVAL / 2);

        let _second = submit_send(&owner, 2, 100);
        compio::time::sleep(INTERVAL / 4).await;
        assert_eq!(data_objects_stored(&owner), 1);
        let due_in = owner
            .fresh_uploads_deadline()
            .expect("the open window has a deadline of its own")
            .saturating_sub(owner.bus.monotonic_micros());
        assert!(
            Duration::from_micros(due_in) <= INTERVAL * 3 / 4,
            "{due_in}"
        );
        until(&owner, |_| stored(2)).await;
        assert!(first_sent.elapsed() >= INTERVAL);

        compio::time::sleep(INTERVAL + INTERVAL / 10).await;
        let third_sent = std::time::Instant::now();
        let _third = submit_send(&owner, 3, 100);
        until(&owner, |_| stored(3)).await;
        assert!(third_sent.elapsed() < INTERVAL / 2);
        until(&owner, |owner| committed_sends(owner) == 3).await;
    })
    .await;
}

/// A send of a topic that sets a long upload interval waits that long after
/// the last upload started, not the shard's short interval. The pump reads
/// the interval from the topic's committed options.
#[compio::test]
async fn given_a_shard_that_leads_only_a_topic_with_a_long_upload_interval_when_sends_arrive_should_upload_at_that_interval()
 {
    const TOPIC_INTERVAL: Duration = Duration::from_secs(1);
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner_of_geo_topic(
        directory.path(),
        iggy_common::GeoTopicDurations {
            fresh_upload_interval: Some(iggy_common::IggyDuration::new(TOPIC_INTERVAL)),
            ..iggy_common::GeoTopicDurations::default()
        },
    ))
    .await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::from_millis(10), 4);
    let stored = |count: u64| data_objects_stored(&owner) == count;

    pumped(&owner, async {
        let first_sent = std::time::Instant::now();
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| stored(1)).await;
        assert!(first_sent.elapsed() < TOPIC_INTERVAL / 2);

        let _second = submit_send(&owner, 2, 100);
        compio::time::sleep(TOPIC_INTERVAL / 4).await;
        assert_eq!(
            data_objects_stored(&owner),
            1,
            "the shard's 10 ms do not apply"
        );
        until(&owner, |_| stored(2)).await;
        assert!(first_sent.elapsed() >= TOPIC_INTERVAL);
        until(&owner, |owner| committed_sends(owner) == 2).await;
    })
    .await;
}

/// A window holds the sends of every topic the shard leads, and it uploads
/// at the shortest interval among them: a send of a topic with a short
/// interval takes the waiting send of a topic with a long one along.
#[compio::test]
async fn given_a_window_with_a_send_of_a_long_interval_when_a_send_of_a_short_interval_joins_it_should_upload_at_the_short_interval()
 {
    const LONG: Duration = Duration::from_secs(2);
    const SHORT: Duration = Duration::from_millis(20);
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let short_partition = place_other_partition(&owner);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::from_millis(10), 4);
    let stored = |count: u64| data_objects_stored(&owner) == count;
    let offer = |partition: IggyNamespace, request: u64, interval: Duration| {
        let (reply, answer) = channel(1);
        owner.offer_fresh_send(
            sized_send_request(partition, request, 100),
            reply,
            Some(interval),
        );
        answer
    };

    pumped(&owner, async {
        let first_sent = std::time::Instant::now();
        let _first = offer(namespace(), 1, LONG);
        until(&owner, |_| stored(1)).await;

        let _long = offer(namespace(), 2, LONG);
        compio::time::sleep(LONG / 8).await;
        assert_eq!(data_objects_stored(&owner), 1, "the long interval holds it");
        let _short = offer(short_partition, 1, SHORT);
        until(&owner, |_| stored(2)).await;
        assert!(
            first_sent.elapsed() < LONG / 2,
            "the short interval took the long send along: {:?}",
            first_sent.elapsed()
        );
        until(&owner, |owner| {
            committed_sends(owner) == 2 && committed(owner, short_partition) == 1
        })
        .await;
    })
    .await;
}

/// A send is never split. One that does not fit beside the sends of the
/// window starts the next object, and a send as large as an object is one.
#[compio::test]
async fn given_a_send_larger_than_an_object_when_the_window_holds_sends_should_store_it_as_its_own_object()
 {
    let large = usize::try_from(FRESH_OBJECT_BYTES).unwrap() + 1024;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let _second = submit_send_when_room(&owner, 2, 100).await;
        let _large = submit_send_when_room(&owner, 3, large).await;
        let _fourth = submit_send_when_room(&owner, 4, 100).await;
        until(&owner, |owner| owner.metrics().fresh_load_value().3 == 4).await;
        for attempt in 0..4 {
            until(&owner, |_| uploader.started() == attempt + 1).await;
            uploader.settle(attempt, true);
        }
        until(&owner, |owner| committed_sends(owner) == 4).await;
    })
    .await;

    let store = uploader.uploader.executor().store();
    let mut sizes = Vec::new();
    for attempt in 0..4 {
        let key = layout().fresh_key(uploader.object_id(attempt));
        sizes.push(store.head(&key).await.unwrap().size);
    }
    assert!(sizes[2] > large as u64, "{sizes:?}");
    assert!(
        sizes[0] < 1024 && sizes[1] < 1024 && sizes[3] < 1024,
        "{sizes:?}"
    );
    let placed = stored_placed_batches(directory.path());
    assert_eq!(
        placed
            .iter()
            .map(|placed| placed.placement.object_id)
            .collect::<Vec<_>>(),
        (0..4)
            .map(|attempt| uploader.object_id(attempt))
            .collect::<Vec<_>>()
    );
}
