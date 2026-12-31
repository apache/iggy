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
use consensus::ConfigurationEpoch;
use iggy_common::IggyError;
use partitions::handover::GroupCut;

/// One cap holds the bytes of every send that has not reached its
/// partition, whether its object is open, waits for an upload or uploads.
/// It holds for a send that fits in the share of its own partition.
#[compio::test]
async fn given_fresh_bytes_at_the_cap_when_a_send_arrives_should_answer_it_and_keep_nothing_of_it()
{
    // Larger than the share of its partition, the first send gets in
    // because nothing of its partition waits.
    let first_bytes =
        usize::try_from(FRESH_PENDING_BYTES_MAX - 3 * FRESH_PARTITION_PENDING_BYTES_MAX / 2)
            .unwrap();
    let send_bytes = usize::try_from(FRESH_PARTITION_PENDING_BYTES_MAX * 7 / 8).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let second = place_other_partition(&owner);
    let third = place_partition(&owner, IggyNamespace::new(0, 0, 2));
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);

    pumped(&owner, async {
        // One object uploads and the other waits for its slot, so the open
        // window is empty when the cap is reached.
        let held = [
            submit_send_when_room(&owner, 1, first_bytes).await,
            submit_send_to_when_room(&owner, second, 2, send_bytes).await,
        ];
        until(&owner, |owner| owner.metrics().fresh_load_value().3 == 2).await;
        let pending = owner.fresh_pending_bytes(third);
        let refused = submit_send_to(&owner, third, 3, send_bytes);
        until(&owner, |_| !refused.is_empty()).await;

        assert!(refused.try_recv().unwrap().is_some());
        assert!(held.iter().all(|answer| answer.is_empty()));
        let (_, denied, in_flight, staged) = owner.metrics().fresh_load_value();
        assert_eq!((denied, in_flight, staged), (1, 1, 2));
        assert_eq!(owner.metrics().fresh_cap_denials_value(), (0, 1));
        assert_eq!(owner.fresh_pending_bytes(third), pending);
        assert_eq!(uploader.started(), 1);
    })
    .await;

    assert_eq!(committed_sends(&owner), 0);
}

/// Two sends of 6 MiB: the first to [`namespace`], and the second, while the
/// upload of the first waits, to the same partition or to another one. The
/// shard keeps `bounds` as its cap and share, or its defaults without them.
/// Returns how many of the two sends committed, and the denials of the share
/// and of the cap.
async fn two_large_sends(
    bounds: Option<(u64, u64)>,
    to_another_partition: bool,
) -> (u64, (u64, u64)) {
    let send_bytes = 6 * 1024 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let second_partition = if to_another_partition {
        place_other_partition(&owner)
    } else {
        namespace()
    };
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    if let Some((shard_bytes, partition_bytes)) = bounds {
        owner.set_fresh_pending_bytes(shard_bytes, partition_bytes);
    }
    let committed_of_both = |owner: &IoTestShard| {
        if to_another_partition {
            committed(owner, namespace()) + committed(owner, second_partition)
        } else {
            committed(owner, namespace())
        }
    };

    pumped(&owner, async {
        let _first = submit_send_when_room(&owner, 1, send_bytes).await;
        until(&owner, |_| uploader.started() == 1).await;
        let _second = submit_send_to_when_room(&owner, second_partition, 2, send_bytes).await;
        until(&owner, |owner| {
            let (_, denied, _, staged) = owner.metrics().fresh_load_value();
            denied + u64::try_from(staged).unwrap() == 2
        })
        .await;
        let taken = u64::try_from(owner.metrics().fresh_load_value().3).unwrap();
        for attempt in 0..usize::try_from(taken).unwrap() {
            until(&owner, |_| uploader.started() == attempt + 1).await;
            uploader.settle(attempt, true);
        }
        until(&owner, |owner| committed_of_both(owner) == taken).await;
        (
            committed_of_both(&owner),
            owner.metrics().fresh_cap_denials_value(),
        )
    })
    .await
}

/// Sends of several MiB to one partition pass its default share of 8 MiB.
/// A share raised above both takes them, and the default turns the second
/// away.
#[compio::test]
async fn given_a_raised_partition_share_when_two_sends_to_one_partition_pass_the_default_should_take_both()
 {
    let raised = (
        4 * FRESH_PENDING_BYTES_MAX,
        2 * FRESH_PARTITION_PENDING_BYTES_MAX,
    );

    assert_eq!(
        Box::pin(two_large_sends(None, false)).await,
        (1, (1, 0)),
        "the default share"
    );
    assert_eq!(
        Box::pin(two_large_sends(Some(raised), false)).await,
        (2, (0, 0)),
        "a share of 16 MiB"
    );
}

/// The cap of the shard holds at the value it was given: a send to a
/// partition that has nothing waiting is turned away once the waiting sends
/// of the shard would pass it, where the default takes it.
#[compio::test]
async fn given_a_lowered_shard_cap_when_sends_to_two_partitions_pass_it_should_answer_the_second() {
    let lowered = (10 * 1024 * 1024, FRESH_PARTITION_PENDING_BYTES_MAX);

    assert_eq!(
        Box::pin(two_large_sends(None, true)).await,
        (2, (0, 0)),
        "the default cap"
    );
    assert_eq!(
        Box::pin(two_large_sends(Some(lowered), true)).await,
        (1, (0, 1)),
        "a cap of 10 MiB"
    );
}

/// A primary that commits nothing keeps the sends that wait for its room.
/// They fill its share of the shard's bytes and no more, so the other
/// partitions of the shard keep sending. The share is free again once the
/// partition stops taking requests and its sends are answered.
#[compio::test]
async fn given_a_partition_without_room_when_its_sends_reach_its_share_should_deny_them_and_commit_the_sends_of_another()
 {
    let send_bytes = usize::try_from(FRESH_PARTITION_PENDING_BYTES_MAX / 2).unwrap() - 64 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let other = place_other_partition(&owner);
    let stuck = place_stuck_partition(&owner);
    owner.set_fresh_uploader(Some(TestUploader::new()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    let partition = || owner.plane.partitions().get_by_ns(&stuck).unwrap();

    let waiting = pumped(&owner, async {
        let mut handed = Vec::new();
        while partition().has_request_room() {
            let room = partition().consensus().with_pipeline(|pipeline| {
                pipeline.request_queue_capacity() - pipeline.request_queue_len()
            });
            for _ in 0..room {
                let request = handed.len() as u64 + 1;
                handed.push(submit_send_to_when_room(&owner, stuck, request, 100).await);
            }
            until(&owner, |owner| {
                let consensus = partition().consensus();
                consensus.pipeline_len() + consensus.request_queue_len() == handed.len()
                    && owner.metrics().fresh_load_value().3 == 0
            })
            .await;
        }
        assert!(handed.iter().all(|answer| answer.is_empty()));
        assert_eq!(owner.fresh_pending_bytes(stuck), (0, 0));

        let filled = handed.len() as u64;
        let stored = owner.metrics().fresh_uploads_value().0;
        let waiting = [
            submit_send_to_when_room(&owner, stuck, filled + 1, send_bytes).await,
            submit_send_to_when_room(&owner, stuck, filled + 2, send_bytes).await,
        ];
        until(&owner, |owner| {
            owner.metrics().fresh_uploads_value().0 == stored + 2
        })
        .await;
        let (held, pending) = owner.fresh_pending_bytes(stuck);
        assert_eq!(held, pending);
        assert_eq!(owner.metrics().fresh_load_value().3, 2);
        assert!(held <= FRESH_PARTITION_PENDING_BYTES_MAX);

        let refused = submit_send_to(&owner, stuck, filled + 3, send_bytes);
        until(&owner, |_| !refused.is_empty()).await;
        assert_eq!(status(&refused), IggyError::TransientNotAccepted.as_code());
        assert_eq!(owner.fresh_pending_bytes(stuck), (held, pending));
        assert_eq!(owner.metrics().fresh_cap_denials_value(), (1, 0));

        let accepted = submit_send_to(&owner, other, filled + 4, send_bytes);
        until(&owner, |owner| committed(owner, other) == 1).await;
        until(&owner, |_| !accepted.is_empty()).await;
        assert_eq!(status(&accepted), 0);
        assert_eq!(committed(&owner, stuck), 0);
        assert_eq!(owner.fresh_pending_bytes(other), (0, pending));
        assert!(waiting.iter().all(|answer| answer.is_empty()));

        owner
            .plane
            .partitions()
            .get_mut_by_ns(&stuck)
            .unwrap()
            .begin_shutdown_io();
        until(&owner, |owner| owner.fresh_pending_bytes(stuck) == (0, 0)).await;
        until(&owner, |_| waiting.iter().all(|answer| !answer.is_empty())).await;
        waiting
    })
    .await;

    for answer in &waiting {
        assert_eq!(status(answer), IggyError::TransientNotAccepted.as_code());
    }
    let (_, denied, _, staged) = owner.metrics().fresh_load_value();
    assert_eq!((denied, staged), (3, 0));
    assert_eq!(owner.metrics().fresh_cap_denials_value(), (1, 0));
}

/// The partition would refuse the request after the upload, so the shard
/// asks first and stores nothing for it.
#[compio::test]
async fn given_a_primary_that_takes_no_requests_when_a_send_arrives_should_answer_it_and_upload_nothing()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    pumped(&owner, async {
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .begin_shutdown_io();
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| !answer.is_empty()).await;

        assert!(answer.try_recv().unwrap().is_some());
        assert_eq!(uploader.started(), 0);
        assert_eq!(owner.metrics().fresh_load_value(), (0, 1, 0, 0));
    })
    .await;
}

/// Commit the cut of a move of the partition [`namespace`], as its drained
/// primary does. It leads the source, which the cut seals.
async fn seal_source(owner: &IoTestShard) {
    const NEXT_EPOCH: u64 = 1;
    let target = GroupConfiguration::new(
        ConfigurationEpoch::from(NEXT_EPOCH),
        ReplicaSet::new(&[0, 1, 2]).unwrap(),
        &[100, 101, 102].map(StorageIncarnation::from),
    )
    .unwrap();
    let cut = GroupCut {
        authorized_op: 1,
        source_epoch: ConfigurationEpoch::STATIC,
        target,
        designated: 0,
    };
    let partitions = owner.plane.partitions();
    let request = {
        let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
        partition.begin_handover_drain(std::time::Instant::now() + Duration::from_secs(60));
        partition.cut_request(&cut, 1).unwrap()
    };
    owner.senders[0]
        .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
            request,
            reply: channel(1).0,
            attachment: None,
        }))
        .unwrap();
    until(owner, |owner| {
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        partition.sealed_source()
    })
    .await;
    partitions
        .get_mut_by_ns(&namespace())
        .unwrap()
        .end_handover_drain();
}

/// The sealed source still has a primary in normal status, which refuses
/// every send. One stored first would leave its claim on offsets that the
/// target of the move gives to other messages.
#[compio::test]
async fn given_a_source_that_its_move_sealed_when_a_send_arrives_should_answer_it_and_upload_nothing()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    let answer = pumped(&owner, async {
        seal_source(&owner).await;
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| !answer.is_empty()).await;
        answer
    })
    .await;

    let answer = answer.try_recv().unwrap().unwrap();
    let answer = answer.try_into_typed::<ReplyHeader>().unwrap();
    assert_eq!(
        answer.header().status,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(uploader.store().keys(), Vec::<String>::new());
    assert_eq!(owner.metrics().fresh_load_value(), (0, 1, 0, 0));
}

/// A send that names another incarnation of its partition, or that needs
/// metadata the node has not applied, is refused by its partition before it
/// looks at anything else. Stored first, its batch would sit in an object of
/// the incarnation there is now, which an origin recovery adopts after the
/// refusal. It is answered as its partition answers it, and nothing uploads.
#[compio::test]
async fn given_a_send_its_partition_refuses_for_its_history_when_offered_should_answer_it_and_upload_nothing()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    let incarnation = owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision();
    let of_another_incarnation = sized_send_request(namespace(), 1, 100).transmute_header(
        |mut header, routed: &mut RoutedRequestHeader| {
            header.partition_incarnation = incarnation + 1;
            *routed = header;
        },
    );
    let ahead_of_the_metadata = sized_send_request(namespace(), 2, 100).transmute_header(
        |mut header, routed: &mut RoutedRequestHeader| {
            header.minimum_metadata_op = header.metadata_watermark + 1;
            *routed = header;
        },
    );

    for (request, refusal) in [
        (of_another_incarnation, IggyError::HistoryUnavailable),
        (ahead_of_the_metadata, IggyError::TransientNotAccepted),
    ] {
        let (reply, answer) = channel(1);
        assert!(owner.offer_fresh_send(request, reply, None), "{refusal}");
        assert_eq!(status(&answer), refusal.as_code());
    }

    assert_eq!(uploader.started(), 0);
    assert_eq!(owner.fresh_pending_bytes_total(), 0);
}

/// A send staged while the partition still took placed sends is not sealed
/// once it opens a cut: the object would claim its offsets under a view the
/// cut moved past. Another partition's send shares the window and closes it,
/// and the object holds that one alone, while the staged send's producer is
/// answered as not accepted.
#[compio::test]
async fn given_a_staged_send_when_its_partition_opens_a_cut_before_the_window_closes_should_deny_it_and_seal_it_into_no_object()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let other = place_other_partition(&owner);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(LONG_INTERVAL, 1);

    let staged = pumped(&owner, async {
        // Stored at once, so the send after it waits in the next window.
        let _alone = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let staged = submit_send(&owner, 2, 100);
        // The cut opens while the staged send waits in the window.
        seal_source(&owner).await;
        // Another partition's send shares the window and closes it.
        let _other = submit_send_to(&owner, other, 3, 100);
        until(&owner, |owner| committed(owner, other) == 1).await;
        staged
    })
    .await;

    let answer = staged.try_recv().unwrap().unwrap();
    let answer = answer.try_into_typed::<ReplyHeader>().unwrap();
    assert_eq!(
        answer.header().status,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(
        committed_sends(&owner),
        1,
        "the send staged before the cut never committed"
    );
    let mut namespace_batches = 0;
    for key in uploader.store().keys() {
        let Some(id) = layout().parse_fresh_key(&key) else {
            continue;
        };
        let size = uploader.store().head(&key).await.unwrap().size;
        let bytes = uploader
            .store()
            .get_range(&key, 0..size)
            .await
            .unwrap()
            .bytes;
        let index = FreshIndex::decode(&bytes, FreshObjectId::from_raw(id)).unwrap();
        namespace_batches += index
            .partition(namespace().inner())
            .map_or(0, |row| row.batch_count);
    }
    assert_eq!(
        namespace_batches, 1,
        "only the send before the cut is in an object; the staged one was denied, not sealed"
    );
}

/// The sends of a partition that stops taking requests are answered while
/// their object still uploads, not when the store answers at last. The
/// object holds their messages until then, so their bytes count until then.
#[compio::test]
async fn given_a_partition_that_stops_taking_requests_when_its_sends_wait_for_an_upload_should_answer_them()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    pumped(&owner, async {
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        assert!(answer.is_empty());
        let held = owner.fresh_pending_bytes(namespace());

        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .begin_shutdown_io();
        until(&owner, |_| !answer.is_empty()).await;

        assert!(answer.try_recv().unwrap().is_some());
        let (_, denied, in_flight, staged) = owner.metrics().fresh_load_value();
        assert_eq!((denied, in_flight, staged), (1, 1, 0));
        assert_eq!(owner.fresh_pending_bytes(namespace()), held);
        uploader.settle(0, true);
        until(&owner, |owner| {
            owner.fresh_pending_bytes(namespace()) == (0, 0)
        })
        .await;
    })
    .await;

    assert_eq!(committed_sends(&owner), 0);
}

/// A store that stopped answering must not hold the producers until they
/// give up, nor the upload slot that the next object needs.
#[compio::test]
async fn given_a_store_that_never_answers_when_the_upload_runs_out_of_time_should_answer_its_sends_and_free_the_slot()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);

    pumped(&owner, async {
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        compio::time::sleep(
            FRESH_UPLOAD_DEADLINE
                .checked_sub(Duration::from_secs(1))
                .unwrap(),
        )
        .await;
        assert!(answer.is_empty());
        compio::time::sleep(Duration::from_secs(1)).await;
        until(&owner, |_| !answer.is_empty()).await;

        assert!(answer.try_recv().unwrap().is_some());
        let (stored, refused, _) = owner.metrics().fresh_uploads_value();
        assert_eq!((stored, refused), (0, 1));
        assert_eq!(owner.metrics().fresh_load_value(), (0, 1, 0, 0));

        let _next = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        uploader.settle(1, true);
        until(&owner, |owner| committed_sends(owner) == 1).await;
    })
    .await;
}

/// The fresh objects the shard tells a sweep to keep.
fn awaited(owner: &IoTestShard) -> Vec<u128> {
    owner.fresh_writes.awaited_objects().into_iter().collect()
}

/// An object that has no upload slot yet is in no store and no journal. The
/// sweep must not take it for one that nothing needs, and neither the object
/// that uploads beside it.
#[compio::test]
async fn given_an_object_that_waits_for_an_upload_slot_when_asked_for_the_awaited_objects_should_name_it_until_its_send_is_answered()
 {
    let large = usize::try_from(FRESH_OBJECT_BYTES).unwrap() + 1024;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(LONG_INTERVAL, 1);

    pumped(&owner, async {
        let first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        // As large as an object, so its window closes at once, and the one
        // upload slot is taken.
        let second = submit_send(&owner, 2, large);
        until(&owner, |owner| owner.metrics().fresh_load_value().3 == 2).await;
        let uploading = uploader.object_id(0);
        let named = awaited(&owner);
        assert_eq!(uploader.started(), 1);
        assert_eq!(named.len(), 2, "{named:?}");
        assert!(named.contains(&uploading));

        uploader.settle(0, true);
        until(&owner, |_| uploader.started() == 2).await;
        let waited = uploader.object_id(1);
        assert!(named.contains(&waited));
        until(&owner, |_| !first.is_empty()).await;
        assert_eq!(awaited(&owner), vec![waited]);

        uploader.settle(1, true);
        until(&owner, |owner| {
            let answered = !second.is_empty();
            assert!(answered || awaited(owner) == vec![waited]);
            answered
        })
        .await;
        assert_eq!(awaited(&owner), Vec::<u128>::new());
    })
    .await;
}

/// Between two attempts an object has no upload running, and the attempt
/// that failed may have left it in the store.
#[compio::test]
async fn given_an_object_the_store_failed_once_when_it_waits_for_its_next_attempt_should_name_it_among_the_awaited_objects()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    pumped(&owner, async {
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let object = uploader.object_id(0);

        uploader.settle(0, false);
        until(&owner, |owner| owner.metrics().fresh_load_value().0 == 1).await;
        assert_eq!(awaited(&owner), vec![object]);
        until(&owner, |owner| {
            assert_eq!(awaited(owner), vec![object]);
            uploader.started() == 2
        })
        .await;
        assert_eq!(uploader.object_id(1), object);

        uploader.settle(1, true);
        until(&owner, |owner| {
            let answered = !answer.is_empty();
            assert!(answered || awaited(owner) == vec![object]);
            answered
        })
        .await;
        assert_eq!(awaited(&owner), Vec::<u128>::new());
    })
    .await;
}

/// A stored object whose sends wait for room in their partition is named by
/// no journal, and by nothing that uploads. The pump does not run until the
/// state is read, so no send commits and the partition stays full.
#[compio::test]
async fn given_a_stored_object_whose_sends_wait_behind_a_full_partition_when_asked_for_the_awaited_objects_should_name_it_until_its_last_send_is_answered()
 {
    const SENDS: u64 =
        2 * (consensus::PIPELINE_PREPARE_QUEUE_MAX + consensus::PIPELINE_REQUEST_QUEUE_MAX) as u64;
    let large = usize::try_from(FRESH_OBJECT_BYTES).unwrap() + 1024;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(LONG_INTERVAL, 2);
    let offer = |request: u64, payload_len: usize| {
        let (reply, answer) = channel(1);
        owner.offer_fresh_send(
            sized_send_request(namespace(), request, payload_len),
            reply,
            None,
        );
        answer
    };
    let stored = |sequence: u64| crate::fresh_writes::FinishedFreshUpload {
        sequence,
        outcome: Ok(Ok(())),
    };

    // The first send uploads alone. The ones after it share the second
    // object, which the large send closes. The large send is the third.
    let mut answers = vec![offer(1, 100)];
    for request in 2..=SENDS {
        answers.push(offer(request, 100));
    }
    let last = offer(SENDS + 1, large);
    until(&owner, |_| uploader.started() == 2).await;
    Box::pin(owner.on_fresh_upload_finished(stored(0))).await;
    Box::pin(owner.on_fresh_upload_finished(stored(1))).await;
    until(&owner, |_| uploader.started() == 3).await;
    Box::pin(owner.on_fresh_upload_finished(stored(2))).await;

    let objects: Vec<_> = (0..3).map(|attempt| uploader.object_id(attempt)).collect();
    let (_, denied, in_flight, staged) = owner.metrics().fresh_load_value();
    assert_eq!((denied, in_flight), (0, 0), "every object is stored");
    assert!(staged > 1, "sends of the second object wait for room");
    assert!(answers.iter().all(|answer| answer.is_empty()) && last.is_empty());
    assert_eq!(awaited(&owner), objects);

    pumped(&owner, async {
        until(&owner, |owner| {
            let answered = !last.is_empty();
            assert!(answered || awaited(owner).contains(&objects[2]));
            answered
        })
        .await;
    })
    .await;

    assert!(answers.iter().all(|answer| !answer.is_empty()));
    assert_eq!(committed_sends(&owner), SENDS + 1);
    assert_eq!(awaited(&owner), Vec::<u128>::new());
}

/// The sends of an object the store refused are answered, and so is the
/// later send of their partition, whose own object is stored after that.
/// Nothing waits on either object then.
#[compio::test]
async fn given_an_object_the_store_fails_for_good_when_its_sends_and_the_later_ones_are_answered_should_stop_naming_their_objects()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);

    pumped(&owner, async {
        let failed = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let later = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        let objects = [uploader.object_id(0), uploader.object_id(1)];
        assert_eq!(awaited(&owner), objects);

        for (attempt, started) in [(0, 3), (2, 4)] {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == started).await;
        }
        uploader.settle(3, false);
        until(&owner, |_| !failed.is_empty() && !later.is_empty()).await;
        assert_eq!(
            awaited(&owner),
            vec![objects[1]],
            "the later object still uploads"
        );

        uploader.settle(1, true);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().0 == 1).await;
        assert_eq!(awaited(&owner), Vec::<u128>::new());
    })
    .await;

    assert_eq!(committed_sends(&owner), 0);
}

/// Sends of a partition wait for their objects while the partition is
/// deleted and created anew within one tick. They are answered as not
/// accepted when it is dropped, so the first send of the new partition
/// claims the offset it commits at and does not wait behind them. The store
/// failing an object of the deleted partition for good leaves the send of
/// the new one waiting for its own.
#[compio::test]
async fn given_sends_waiting_for_their_objects_when_their_partition_is_replaced_within_a_tick_should_answer_them_and_claim_the_offsets_of_the_new_one()
 {
    let directory = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 3);

    let created_revision = pumped(&owner, async {
        let failed = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let stored = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        let created_revision = Box::pin(replace_partition(&owner, replacement.path())).await;
        assert!(
            not_accepted(&failed) && not_accepted(&stored),
            "the sends of the deleted partition are answered when it is dropped"
        );

        let replacing = submit_send_of(&owner, created_revision, 3, 100).await;
        until(&owner, |_| uploader.started() == 3).await;
        for (attempt, started) in [(0, 4), (3, 5)] {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == started).await;
        }
        uploader.settle(4, false);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().1 == 1).await;
        assert!(replacing.is_empty(), "the send of the new partition waits");

        uploader.settle(2, true);
        until(&owner, |_| !replacing.is_empty()).await;
        uploader.settle(1, true);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().0 == 2).await;
        created_revision
    })
    .await;

    assert_eq!(committed(&owner, namespace()), 1);
    let index = stored_index(&uploader, 2).await;
    let row = index.partition(namespace().inner()).unwrap();
    assert_eq!(row.created_revision, created_revision);
    assert_eq!(
        row.claimed_first_offset, 0,
        "the send of the new partition claims the offset it commits at"
    );
}

/// The store failing for good an object of a deleted partition, which
/// carries proof rows of that partition, puts no proof row in a later object
/// again: neither those rows nor the rows of the partition created in its
/// place that a stored object carries already.
#[compio::test]
async fn given_a_replaced_partition_when_the_store_fails_an_object_with_proof_rows_of_the_one_before_should_not_seal_rows_again()
 {
    let directory = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);

    let created_revision = pumped(&owner, async {
        let committed_before = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |_| !committed_before.is_empty()).await;
        // Its object carries the proof row of the send that committed.
        let _deleted = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        let created_revision = Box::pin(replace_partition(&owner, replacement.path())).await;

        // The second object of the new partition carries the proof row of
        // the send in the first.
        for (request, attempt) in [(3, 2), (4, 3)] {
            let replacing = submit_send_of(&owner, created_revision, request, 100).await;
            until(&owner, |_| uploader.started() == attempt + 1).await;
            uploader.settle(attempt, true);
            until(&owner, |_| !replacing.is_empty()).await;
        }
        for (attempt, started) in [(1, 5), (4, 6)] {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == started).await;
        }
        uploader.settle(5, false);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().1 == 1).await;

        let replacing = submit_send_of(&owner, created_revision, 5, 100).await;
        until(&owner, |_| uploader.started() == 7).await;
        uploader.settle(6, true);
        until(&owner, |_| !replacing.is_empty()).await;
        created_revision
    })
    .await;

    assert_eq!(committed(&owner, namespace()), 3);
    let index = stored_index(&uploader, 6).await;
    let row = index.partition(namespace().inner()).unwrap();
    assert_eq!(row.created_revision, created_revision);
    assert_eq!(
        index
            .proofs_of(row)
            .iter()
            .map(|proof| proof.base_offset)
            .collect::<Vec<_>>(),
        vec![1],
        "only the proof row of the new partition that no stored object carries"
    );
}

/// Whether `answer` holds the answer to a send refused as not accepted.
fn not_accepted(answer: &Receiver<Option<Message<GenericHeader>>>) -> bool {
    answer.try_recv().ok().flatten().is_some_and(|reply| {
        reply
            .try_into_typed::<ReplyHeader>()
            .is_ok_and(|reply| reply.header().status == IggyError::TransientNotAccepted.as_code())
    })
}

/// The index of the object of the attempt `attempt`, which the store took.
async fn stored_index(uploader: &GatedUploader, attempt: usize) -> FreshIndex {
    let id = uploader.object_id(attempt);
    let store = uploader.uploader.executor().store();
    let key = layout().fresh_key(id);
    let size = store.head(&key).await.unwrap().size;
    let bytes = store.get_range(&key, 0..size).await.unwrap().bytes;
    FreshIndex::decode(&bytes, FreshObjectId::from_raw(id)).unwrap()
}

/// Delete the partition [`namespace`] the way a delete of its topic does,
/// and mount the partition of a topic created anew in its place, with its
/// segment files under `directory`. Returns the revision it was created at.
///
/// Both land between two ticks of the shard, so no tick finds the namespace
/// without a partition.
pub(super) async fn replace_partition(owner: &IoTestShard, directory: &Path) -> u64 {
    let partitions = owner.plane.partitions();
    let created_revision = partitions
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision()
        + 1;
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        namespace().inner(),
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    partition.set_created_revision(created_revision);
    partition.set_runtime_options(TopicRuntimeOptions {
        messages_required_to_save: Some(1),
        places_batches: true,
        ..Default::default()
    });
    attach_segment_files(&mut partition, directory, false).await;
    partition.register_builtin_state_machines().unwrap();
    partitions.tombstone(namespace());
    owner.enqueue_reconcile_op(ReconcileOp::ConfirmRemove {
        namespace: namespace(),
    });
    owner.enqueue_reconcile_op(ReconcileOp::InsertOwned {
        namespace: namespace(),
        partition: Box::new(partition),
        epoch: created_revision,
    });
    owner.apply_reconcile_ops();
    until(owner, |owner| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .is_some_and(|partition| partition.created_revision() == created_revision)
    })
    .await;
    created_revision
}

/// [`submit_send_when_room`] to the incarnation of [`namespace`] created at
/// `created_revision`.
pub(super) async fn submit_send_of(
    owner: &IoTestShard,
    created_revision: u64,
    request: u64,
    payload_len: usize,
) -> Receiver<Option<Message<GenericHeader>>> {
    let (reply, answer) = channel(1);
    let request = sized_send_request(namespace(), request, payload_len).transmute_header(
        |old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.partition_incarnation = created_revision;
        },
    );
    let mut frame = ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
        request,
        reply,
        attachment: None,
    });
    loop {
        match owner.senders[0].try_send(frame) {
            Ok(()) => return answer,
            Err(crossfire::TrySendError::Full(refused)) => {
                frame = refused;
                compio::time::sleep(TASK_POLL_INTERVAL).await;
            }
            Err(crossfire::TrySendError::Disconnected(_)) => panic!("the shard's inbox is gone"),
        }
    }
}

/// A partition that stops taking requests drops its waiting sends. Their
/// object is kept while it uploads, and no longer.
#[compio::test]
async fn given_a_partition_that_stops_taking_requests_when_the_object_of_its_sends_is_stored_should_stop_naming_it()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    pumped(&owner, async {
        let answer = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let object = uploader.object_id(0);
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .begin_shutdown_io();
        until(&owner, |_| !answer.is_empty()).await;
        assert_eq!(awaited(&owner), vec![object]);

        uploader.settle(0, true);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().0 == 1).await;
        assert_eq!(awaited(&owner), Vec::<u128>::new());
    })
    .await;
}
