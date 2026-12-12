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

/// Primacy moves while a rewrite runs. Its result belongs to a view that is
/// over: the replica keeps nothing of it and sends no command for it. The
/// segment it stored is found by whoever leads next, this replica included,
/// and is published once.
#[compio::test]
async fn given_a_rewrite_in_flight_when_primacy_moves_should_drop_its_result_and_converge_later() {
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let writer = writer(&store);
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::Committed,
    ))
    .await
    .unwrap();
    let outcome = writer.write(rewrite, scope).await;
    let stored = *outcome.as_ref().unwrap().as_ref().unwrap();

    lose_primacy(&mut partition);

    assert_eq!(partition.finish_segment_rewrite(id, outcome), None);
    assert_eq!(partition.unpublished_segment(), None);
    assert!(partition.begin_segment_rewrite().is_none());
    assert!(!partition.segment_rewrite_running());
    assert_eq!(partition.long_term_floor(), None);

    regain_primacy(&mut partition);
    let mut published = None;
    for op in (100..106).step_by(2) {
        published = Box::pin(rewrite_pass(&mut partition, &writer, op)).await;
        if published.is_some() {
            break;
        }
    }

    assert_eq!(published, Some(stored));
    assert_eq!(partition.long_term_segments(), [stored]);
    assert_eq!(long_term_logs(&store), 1);
}

/// A rewrite that outlives its view reports back after the replica leads
/// again. Taken as the new view's rewrite, it would end the one in flight.
#[compio::test]
async fn given_a_rewrite_of_an_earlier_view_when_its_result_arrives_during_the_next_views_rewrite_should_change_nothing()
 {
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let (earlier, _rewrite, _scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::Committed,
    ))
    .await
    .unwrap();
    lose_primacy(&mut partition);
    regain_primacy(&mut partition);
    let (_id, _rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::Committed,
    ))
    .await
    .unwrap();

    let result =
        partition.finish_segment_rewrite(earlier, Err(iggy_object_store::TierJobCancelled));

    assert_eq!(result, None);
    assert!(!scope.is_cancelled());
    assert!(partition.segment_rewrite_running());
    assert!(partition.begin_segment_rewrite().is_none());
}

/// The same for a plan: one of an earlier view that reports back while the
/// next view plans neither ends that plan nor registers what it found.
#[compio::test]
async fn given_a_plan_of_an_earlier_view_when_its_result_arrives_during_the_next_views_plan_should_change_nothing()
 {
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let Some(crate::RewriteStart::Plan(earlier, earlier_plan)) = partition.begin_segment_rewrite()
    else {
        panic!("a pass without a plan starts one");
    };
    lose_primacy(&mut partition);
    regain_primacy(&mut partition);
    let Some(crate::RewriteStart::Plan(id, plan)) = partition.begin_segment_rewrite() else {
        panic!("the next view plans anew");
    };
    assert_ne!(earlier, id);
    let now = IggyTimestamp::now();

    let outcome = earlier_plan.run().await;
    assert_eq!(partition.finish_segment_plan(earlier, outcome, now), None);

    assert!(partition.segment_rewrite_running());
    assert!(partition.begin_segment_rewrite().is_none());
    let outcome = plan.run().await;
    let registration = partition.finish_segment_plan(id, outcome, now).unwrap();
    assert_eq!(registration.key(), (0, 2));
}

/// Primacy moves after the segment is stored and before its command
/// commits. The replica does not send the command of an earlier view again:
/// it rewrites from the floor, finds the segment in the store, and commits
/// that one.
#[compio::test]
async fn given_a_stored_segment_without_its_command_when_primacy_moves_and_returns_should_publish_it_once()
 {
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let writer = writer(&store);
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::Committed,
    ))
    .await
    .unwrap();
    let outcome = writer.write(rewrite, scope).await;
    let stored = partition.finish_segment_rewrite(id, outcome).unwrap();
    assert_eq!(partition.unpublished_segment(), Some(stored));

    lose_primacy(&mut partition);
    assert_eq!(
        partition.unpublished_segment(),
        None,
        "a backup sends no command"
    );
    regain_primacy(&mut partition);
    assert_eq!(
        partition.unpublished_segment(),
        None,
        "what an earlier view stored is found again, not remembered"
    );

    let mut published = None;
    for op in (100..106).step_by(2) {
        published = Box::pin(rewrite_pass(&mut partition, &writer, op)).await;
        if published.is_some() {
            break;
        }
    }

    assert_eq!(published, Some(stored));
    assert_eq!(partition.long_term_floor(), Some(2));
    assert_eq!(long_term_logs(&store), 1);
}

/// A segment sits in the store while its command has yet to commit. Until
/// the commit a poll reads the placed batches: the segment is taken out of
/// the store for that poll. From the commit on a poll reads the segment: the
/// fresh object is gone by then. Both return every batch once, as the bytes
/// a partition of whole batches returns.
#[compio::test]
async fn given_a_stored_segment_when_polling_before_and_after_its_command_commits_should_return_the_same_batches()
 {
    use crate::LongTermWriter;
    use iggy_object_store::{ObjectStore, PutBody, PutOptions, SegmentObject};
    let (whole, placed, object) = whole_and_placed(3);
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::Committed,
    ))
    .await
    .unwrap();
    let outcome = writer(&store).write(rewrite, scope).await;
    let segment = partition.finish_segment_rewrite(id, outcome).unwrap();
    assert_eq!(partition.unpublished_segment(), Some(segment));
    assert_eq!(partition.long_term_floor(), None);
    let segment_keys = [SegmentObject::Log, SegmentObject::Index]
        .map(|object| long_term_key(segment.start_offset, segment.end_offset, object));
    let mut segment_objects = Vec::new();
    for key in &segment_keys {
        segment_objects.push(Box::pin(object_bytes(&store, key)).await);
    }
    assert!(store.delete(&segment_keys).await.unwrap().failed.is_empty());
    // What the rewrite read stays in memory, and must not be what answers.
    super::remote_poll::attach(
        &mut partition,
        Rc::clone(&store) as Rc<dyn crate::RemoteObjects>,
    );

    let before = Box::pin(super::remote_poll::polled_all(&mut partition)).await;

    assert_eq!(before, expected);
    for (key, bytes) in segment_keys.iter().zip(segment_objects) {
        store
            .put(
                key,
                PutBody::from_bytes(bytes::Bytes::from(bytes)),
                &PutOptions::default(),
            )
            .await
            .unwrap();
    }
    Box::pin(commit_segment_command(&mut partition, &segment, false)).await;
    assert_eq!(partition.long_term_floor(), Some(2));
    let fresh = [super::remote_poll::layout().fresh_key(FRESH_OBJECT)];
    assert!(store.delete(&fresh).await.unwrap().failed.is_empty());
    super::remote_poll::attach(
        &mut partition,
        Rc::clone(&store) as Rc<dyn crate::RemoteObjects>,
    );

    let after = Box::pin(super::remote_poll::polled_all(&mut partition)).await;

    assert_eq!(after, expected);
}

/// Primacy moves after the command of a stored segment was sent and before
/// it commits. The next primary knows nothing of that command: it rewrites
/// from the floor, finds the segment in the store and sends a command of
/// its own. Both commands commit, and the long-term log holds the segment
/// once. The next rewrite continues behind it.
#[compio::test]
async fn given_a_sent_command_that_has_not_committed_when_primacy_moves_should_hold_its_segment_once_and_leave_no_gap()
 {
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(5);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) =
        Box::pin(placing_leader_of_three_with(&placed[..3], &store)).await;
    let writer = writer(&store);
    // This primary's clock is ahead of the next one's, so the next primary
    // finds the registration held and rewrites without one of its own,
    // which would commit the sent command first.
    let Some(crate::RewriteStart::Plan(id, plan)) = partition.begin_segment_rewrite() else {
        panic!("a pass without a plan starts one");
    };
    let outcome = plan.run().await;
    let ahead = IggyTimestamp::from(IggyTimestamp::now().as_micros() + 60_000_000);
    let registration = partition.finish_segment_plan(id, outcome, ahead).unwrap();
    Box::pin(register_object(
        &mut partition,
        &registration,
        Registering::Committed,
    ))
    .await;
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::Committed,
    ))
    .await
    .unwrap();
    let outcome = writer.write(rewrite, scope).await;
    let stored = partition.finish_segment_rewrite(id, outcome).unwrap();
    let request = partition.publish_segment_request(&stored, 1).unwrap();
    Box::pin(partition.on_request(request, None)).await;
    let sent = partition.consensus().sequencer().current_sequence();
    assert_eq!(partition.long_term_floor(), None, "sent, and not committed");

    lose_primacy(&mut partition);
    regain_primacy(&mut partition);
    let mut found = None;
    for _ in 0..4 {
        let (id, rewrite, scope) = match partition.begin_segment_rewrite() {
            Some(crate::RewriteStart::Plan(id, plan)) => {
                let outcome = plan.run().await;
                partition.finish_segment_plan(id, outcome, IggyTimestamp::now());
                continue;
            }
            Some(crate::RewriteStart::Rewrite(id, rewrite, scope)) => (id, rewrite, scope),
            Some(crate::RewriteStart::Register(_)) => panic!("the registration is held"),
            None => break,
        };
        let outcome = writer.write(rewrite, scope).await;
        found = partition.finish_segment_rewrite(id, outcome);
        if found.is_some() {
            break;
        }
    }
    assert_eq!(
        found,
        Some(stored),
        "the range is rewritten as it was stored"
    );
    let request = partition.publish_segment_request(&stored, 2).unwrap();
    Box::pin(partition.on_request(request, None)).await;
    let head = partition.consensus().sequencer().current_sequence();
    assert_eq!(head, sent + 1, "a second command for the segment");

    partition.consensus().advance_commit_max(head);
    let config = repair_config();
    for _ in 0..4 {
        Box::pin(partition.commit_journal(&config)).await;
    }

    assert_eq!(partition.consensus().commit_min(), head);
    assert_eq!(partition.long_term_segments(), [stored]);
    assert_eq!(partition.unpublished_segment(), None);
    assert_eq!(long_term_logs(&store), 1);

    Box::pin(commit_records(&mut partition, head + 1, &placed[3..])).await;
    let next = Box::pin(rewrite_pass(&mut partition, &writer, head + 3))
        .await
        .unwrap();
    assert_eq!((next.start_offset, next.end_offset), (3, 4));
    assert_eq!(partition.long_term_segments(), [stored, next]);
    assert_eq!(long_term_logs(&store), 2);
}

/// Primacy moves after the command of a segment committed and before the
/// manifest that lists it is stored. The bucket still holds the manifest
/// from before the segment, and the publish that would replace it belongs
/// to a view that is over. The next primary stores a manifest that lists
/// the segment.
#[compio::test]
async fn given_a_committed_segment_without_its_manifest_when_primacy_moves_should_publish_a_manifest_that_lists_it()
 {
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    Box::pin(publish_manifest(&mut partition, &store)).await;
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::Committed,
    ))
    .await
    .unwrap();
    let outcome = writer(&store).write(rewrite, scope).await;
    let segment = partition.finish_segment_rewrite(id, outcome).unwrap();
    Box::pin(commit_segment_command(&mut partition, &segment, false)).await;
    let now = partition.manifest_store_allowed_from(IggyTimestamp::now());
    let (id, _unstored, _, _scope) = partition
        .begin_manifest_publish(now)
        .expect("the log changed");
    let (before, _, _) = Box::pin(read_from_the_bucket_alone(&store)).await;
    assert_eq!((before.floor, before.segments.len()), (None, 0));

    lose_primacy(&mut partition);
    regain_primacy(&mut partition);
    Box::pin(publish_manifest(&mut partition, &store)).await;
    assert!(
        !partition.finish_manifest_publish(
            id,
            &Ok(Ok(crate::ManifestPublished::Stored { etag: None })),
            now
        ),
        "the publish of the earlier view ends late"
    );

    let (manifest, batches, _) = Box::pin(read_from_the_bucket_alone(&store)).await;
    assert_eq!(manifest.floor, Some(2));
    assert_eq!(manifest.segments, [segment]);
    assert_eq!(batches, [(0, 1), (1, 1), (2, 1)]);
    assert!(
        partition.begin_manifest_publish(now).is_none(),
        "published, and not due again"
    );
}
