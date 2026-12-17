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

/// The offsets at or below the long-term floor come from the long-term
/// segment and the ones above it from the placed batches, in one poll. The
/// fresh object of the rewritten batches is gone, so nothing below the
/// floor can have come from it.
#[compio::test]
async fn given_a_long_term_floor_inside_the_log_when_polling_across_it_should_return_every_batch_once()
 {
    use iggy_object_store::ObjectStore;
    const SECOND_OBJECT: u128 = 0x52;
    let (first_whole, first_placed, first_object) = whole_and_placed(3);
    let (second_whole, second_placed, second_object) = whole_and_placed_in(SECOND_OBJECT, 2);
    let whole: Vec<_> = first_whole.into_iter().chain(second_whole).collect();
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;
    let store = Box::pin(store_with(first_object)).await;
    let layout = super::remote_poll::layout();
    store
        .put(
            &layout.fresh_key(SECOND_OBJECT),
            iggy_object_store::PutBody::from_bytes(second_object),
            &iggy_object_store::PutOptions::default(),
        )
        .await
        .unwrap();
    let (_directory, mut partition) = Box::pin(placing_primary_with(&first_placed, &store)).await;
    let rewritten = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    assert_eq!(rewritten.end_offset, 2);
    Box::pin(commit_records(&mut partition, 4, &second_placed)).await;
    let deleted = store
        .delete(&[layout.fresh_key(FRESH_OBJECT)])
        .await
        .unwrap();
    assert!(deleted.failed.is_empty());
    // What the rewrite read stays in memory, and must not be what answers.
    super::remote_poll::attach(
        &mut partition,
        Rc::clone(&store) as Rc<dyn crate::RemoteObjects>,
    );

    let polled = Box::pin(super::remote_poll::polled_all(&mut partition)).await;

    assert_eq!(polled, expected);
}

/// The age and size of placed batches say nothing of their messages, so
/// expiry and the size cap remove a local segment only once the long-term
/// log trimmed its offsets, wherever the floor is.
#[compio::test]
async fn given_expired_placed_batches_when_cleaning_should_keep_what_the_long_term_log_did_not_trim()
 {
    let (_whole, placed, object) = whole_and_placed(6);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&[], &store)).await;
    partition.runtime_options.segment_size = Some(placed_segment_size());
    partition.log.active_segment_mut().max_size = placed_segment_size();
    let config = repair_config();
    let starts = |partition: &IggyPartition<IggyMessageBus>| -> Vec<u64> {
        partition
            .log
            .segments()
            .iter()
            .map(|segment| segment.start_offset)
            .collect()
    };
    let far_future = IggyTimestamp::from(u64::MAX / 2);
    let expiry = IggyExpiry::from(1);

    Box::pin(commit_records(&mut partition, 1, &placed[..3])).await;
    assert_eq!(starts(&partition), [0, 2]);
    Box::pin(partition.clean_expired_segments(far_future, expiry, Some(0))).await;
    settle_partition_io(&mut partition, &config).await;
    assert_eq!(starts(&partition), [0, 2], "no long-term segment yet");

    let rewritten = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    assert_eq!(rewritten.end_offset, 2);
    Box::pin(commit_records(&mut partition, 4, &placed[3..])).await;
    assert_eq!(starts(&partition), [0, 2, 4, 6]);
    Box::pin(partition.clean_expired_segments(far_future, expiry, Some(0))).await;
    settle_partition_io(&mut partition, &config).await;

    assert!(partition.fatal().is_none());
    assert_eq!(
        starts(&partition),
        [0, 2, 4, 6],
        "the long-term log holds offsets 0 to 2 and trimmed none"
    );
}

/// A client that deletes segments names an offset, and the removal it leads
/// to must stop where retention stops.
#[compio::test]
async fn given_placed_batches_when_removing_segments_up_to_an_offset_should_keep_those_above_the_long_term_floor()
 {
    let (_whole, placed, object) = whole_and_placed(6);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&[], &store)).await;
    partition.runtime_options.segment_size = Some(placed_segment_size());
    partition.log.active_segment_mut().max_size = placed_segment_size();
    let config = repair_config();
    let starts = |partition: &IggyPartition<IggyMessageBus>| -> Vec<u64> {
        partition
            .log
            .segments()
            .iter()
            .map(|segment| segment.start_offset)
            .collect()
    };

    Box::pin(commit_records(&mut partition, 1, &placed[..3])).await;
    Box::pin(partition.remove_sealed_segments_up_to(u64::MAX)).await;
    settle_partition_io(&mut partition, &config).await;
    assert_eq!(starts(&partition), [0, 2], "no long-term segment yet");

    let rewritten = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    assert_eq!(rewritten.end_offset, 2);
    Box::pin(commit_records(&mut partition, 4, &placed[3..])).await;
    Box::pin(partition.remove_sealed_segments_up_to(u64::MAX)).await;
    settle_partition_io(&mut partition, &config).await;

    assert!(partition.fatal().is_none());
    assert_eq!(starts(&partition), [2, 4, 6]);
}

/// A reader of the bucket finds the partition's segments in its manifest.
#[compio::test]
async fn given_a_published_long_term_segment_when_building_the_manifest_should_list_it() {
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let now = IggyTimestamp::now();
    let empty = partition.manifest(now).unwrap();
    assert_eq!((empty.floor, empty.segments.len()), (None, 0));
    let segment = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();

    let manifest = partition.manifest(now).unwrap();

    assert_eq!(
        manifest.prefix,
        crate::object_prefix(IggyNamespace::new(1, 1, 0), 0)
    );
    assert_eq!(manifest.floor, Some(2));
    assert_eq!(manifest.trim_point, None);
    assert_eq!(manifest.segments, [segment]);
    let (_, published, _, _) = partition.begin_manifest_publish(now).unwrap();
    assert_eq!(published, manifest);
}

/// The fresh objects the partition names above its long-term floor.
async fn objects_in_use(partition: &IggyPartition<IggyMessageBus>) -> Vec<u128> {
    partition
        .fresh_objects_in_use()
        .expect("the partition places its batches")
        .read()
        .await
        .unwrap()
        .into_iter()
        .collect()
}

#[compio::test]
async fn given_a_partition_of_whole_batches_when_asking_for_its_fresh_objects_should_name_none() {
    let config = repair_config();
    let (_directory, partition) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;

    assert!(partition.fresh_objects_in_use().is_none());
}

/// A batch in the journal may still commit, so its object is needed whether
/// it is committed or not.
#[compio::test]
async fn given_placed_batches_only_in_the_journal_when_asking_for_fresh_objects_should_name_theirs()
{
    let (_directory, mut partition) = Box::pin(placing_partition()).await;
    let (records, placements) = placed_records(2);
    for (index, record) in records.iter().enumerate() {
        let index = index as u64;
        let prepare = stamped_placed_prepare(&partition, index + 1, index, record);
        Box::pin(partition.append_received_send_messages_to_journal(prepare))
            .await
            .unwrap();
    }

    assert_eq!(
        Box::pin(objects_in_use(&partition)).await,
        vec![placements[0].object_id]
    );
}

/// The rewrite moves the floor past the batches it stored, and the batches
/// committed after it name their object again.
#[compio::test]
async fn given_a_long_term_floor_when_asking_for_fresh_objects_should_name_those_of_the_batches_above_it()
 {
    let (_whole, placed, object) = whole_and_placed(4);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed[..3], &store)).await;
    let named = PlacedBatch::decode(&placed[0]).unwrap().placement.object_id;
    assert_eq!(Box::pin(objects_in_use(&partition)).await, vec![named]);

    let writer = writer(&store);
    Box::pin(rewrite_pass(&mut partition, &writer, 100))
        .await
        .unwrap();
    assert_eq!(partition.long_term_floor(), Some(2));
    assert_eq!(
        Box::pin(objects_in_use(&partition)).await,
        Vec::<u128>::new()
    );

    Box::pin(commit_records(&mut partition, 4, &placed[3..])).await;
    assert_eq!(Box::pin(objects_in_use(&partition)).await, vec![named]);
}

/// A replace and a trim change what the manifest lists as a publish does,
/// so the primary learns of their commits the same way.
#[compio::test]
async fn given_a_primary_when_a_replace_and_a_trim_commit_should_note_that_the_log_changed() {
    let (_directory, mut partition, [first, second, third]) =
        Box::pin(leader_with_three_long_term_segments()).await;
    let merged = merged_of(&first, &second);

    let replace = partition.replace_segments_request(&merged, 10).unwrap();
    Box::pin(commit_long_term_request(&mut partition, replace, false)).await;

    assert_eq!(partition.long_term_segments(), [merged, third]);
    assert_eq!(partition.long_term_floor(), Some(3));
    assert!(partition.take_long_term_changed());
    assert!(!partition.take_long_term_changed(), "taken once");

    let trim = partition
        .trim_segments_request(merged.end_offset, 11)
        .unwrap();
    Box::pin(commit_long_term_request(&mut partition, trim, false)).await;

    assert_eq!(partition.long_term_segments(), [third]);
    assert_eq!(partition.long_term_floor(), Some(3));
    assert!(partition.take_long_term_changed());
}

#[compio::test]
async fn given_a_backup_when_a_replace_or_a_trim_commits_should_apply_it_and_not_note_that_the_log_changed()
 {
    let (_directory, mut partition, [first, second, third]) =
        Box::pin(leader_with_three_long_term_segments()).await;
    let merged = merged_of(&first, &second);
    let replace = partition.replace_segments_request(&merged, 10).unwrap();
    let trim = partition
        .trim_segments_request(merged.end_offset, 11)
        .unwrap();
    Box::pin(partition.on_request(replace, None)).await;

    Box::pin(commit_long_term_request(&mut partition, trim, true)).await;

    assert_eq!(partition.long_term_segments(), [third]);
    assert!(!partition.take_long_term_changed());
}

/// A trim below the first segment and a replace sent twice commit and leave
/// the log as it was. The manifest in the store already says what they
/// would, so neither asks for another.
#[compio::test]
async fn given_a_primary_when_a_command_that_changes_nothing_commits_should_not_note_that_the_log_changed()
 {
    let (_directory, mut partition, [first, second, third]) =
        Box::pin(leader_with_three_long_term_segments()).await;
    let merged = merged_of(&first, &second);
    let replace = partition.replace_segments_request(&merged, 10).unwrap();
    Box::pin(commit_long_term_request(&mut partition, replace, false)).await;
    let trim = partition.trim_segments_request(1, 11).unwrap();
    Box::pin(commit_long_term_request(&mut partition, trim, false)).await;
    assert_eq!(partition.long_term_segments(), [third]);
    assert!(partition.take_long_term_changed());

    let trim_again = partition.trim_segments_request(1, 12).unwrap();
    Box::pin(commit_long_term_request(&mut partition, trim_again, false)).await;
    assert!(!partition.take_long_term_changed());

    // The last segment stays whatever the offset, so this one removes
    // nothing either.
    let trim_everything = partition.trim_segments_request(u64::MAX, 13).unwrap();
    Box::pin(commit_long_term_request(
        &mut partition,
        trim_everything,
        false,
    ))
    .await;
    assert_eq!(partition.long_term_segments(), [third]);
    assert!(!partition.take_long_term_changed());
}

#[compio::test]
async fn given_a_primary_when_a_replace_commits_twice_should_note_that_the_log_changed_once() {
    let (_directory, mut partition, [first, second, third]) =
        Box::pin(leader_with_three_long_term_segments()).await;
    let merged = merged_of(&first, &second);
    let replace = partition.replace_segments_request(&merged, 10).unwrap();
    Box::pin(commit_long_term_request(&mut partition, replace, false)).await;
    assert!(partition.take_long_term_changed());

    let replace_again = partition.replace_segments_request(&merged, 11).unwrap();
    Box::pin(commit_long_term_request(
        &mut partition,
        replace_again,
        false,
    ))
    .await;

    assert_eq!(partition.long_term_segments(), [merged, third]);
    assert!(!partition.take_long_term_changed());
}

/// A replace leaves the floor and the trim point where they were and lists
/// one segment where the manifest in the store lists several. A reader
/// would look for the objects of those, which are deleted later, so the
/// manifest is stored again.
#[compio::test]
async fn given_a_replace_at_an_unchanged_floor_when_a_manifest_pass_runs_should_publish_the_shorter_list()
 {
    const STORED: crate::ManifestPublishOutcome =
        Ok(Ok(crate::ManifestPublished::Stored { etag: None }));
    let (_directory, mut partition, [first, second, third]) =
        Box::pin(leader_with_three_long_term_segments()).await;
    let now = IggyTimestamp::now();
    let (id, manifest, _, _scope) = partition.begin_manifest_publish(now).unwrap();
    assert_eq!(manifest.segments, [first, second, third]);
    assert!(!partition.finish_manifest_publish(id, &STORED, now));
    assert!(
        partition.begin_manifest_publish(now).is_none(),
        "the manifest in the store is the current one"
    );
    let merged = merged_of(&first, &second);
    let replace = partition.replace_segments_request(&merged, 10).unwrap();
    Box::pin(commit_long_term_request(&mut partition, replace, false)).await;
    let later = next_store_at(now);

    let (id, manifest, _, _scope) = partition.begin_manifest_publish(later).unwrap();

    assert_eq!(manifest.floor, Some(3));
    assert_eq!(manifest.trim_point, None);
    assert_eq!(manifest.segments, [merged, third]);
    assert!(!partition.finish_manifest_publish(id, &STORED, later));
    assert!(partition.begin_manifest_publish(later).is_none());
}

/// When a partition that started to store its manifest at `started` may
/// start the next store.
fn next_store_at(started: IggyTimestamp) -> IggyTimestamp {
    let interval = u64::try_from(crate::MANIFEST_STORE_INTERVAL.as_micros()).unwrap();
    IggyTimestamp::from(started.as_micros() + interval)
}

/// No publish starts while one runs. A replace that commits meanwhile moves
/// neither the floor nor the trim point, and the manifest being stored
/// still lists what it replaced, so the end of the publish asks for the
/// next one.
#[compio::test]
async fn given_a_replace_during_a_manifest_publish_when_it_ends_should_ask_for_another() {
    const STORED: crate::ManifestPublishOutcome =
        Ok(Ok(crate::ManifestPublished::Stored { etag: None }));
    let (_directory, mut partition, [first, second, _]) =
        Box::pin(leader_with_three_long_term_segments()).await;
    let now = IggyTimestamp::now();
    let (id, _, _, _scope) = partition.begin_manifest_publish(now).unwrap();
    let replace = partition
        .replace_segments_request(&merged_of(&first, &second), 10)
        .unwrap();
    Box::pin(commit_long_term_request(&mut partition, replace, false)).await;

    assert!(partition.finish_manifest_publish(id, &STORED, now));
}

/// A reader takes the trim point as the offset below which the partition
/// holds nothing, and refuses a manifest whose segments start at or below
/// it.
#[compio::test]
async fn given_a_trimmed_long_term_log_when_building_the_manifest_should_carry_the_trim_point() {
    let (_directory, mut partition, [_, second, third]) =
        Box::pin(leader_with_three_long_term_segments()).await;
    let now = IggyTimestamp::now();
    assert_eq!(partition.long_term_trim_point(), None);
    let (id, _, _, _scope) = partition.begin_manifest_publish(now).unwrap();
    partition.finish_manifest_publish(
        id,
        &Ok(Ok(crate::ManifestPublished::Stored { etag: None })),
        now,
    );
    let trim = partition.trim_segments_request(0, 10).unwrap();
    Box::pin(commit_long_term_request(&mut partition, trim, false)).await;

    let (_, manifest, _, _scope) = partition
        .begin_manifest_publish(next_store_at(now))
        .expect("a trim is a change of the manifest");

    assert_eq!(partition.long_term_trim_point(), Some(0));
    assert_eq!(manifest.trim_point, Some(0));
    assert_eq!(manifest.floor, Some(3));
    assert_eq!(manifest.segments, [second, third]);
    assert_eq!(
        iggy_object_store::PartitionManifest::decode(&manifest.encode()).unwrap(),
        manifest
    );
}

/// A registration leaves the manifest as it is, and the rewrite that waits
/// for it is due once it commits. Only the primary rewrites.
#[compio::test]
async fn given_a_registration_when_it_commits_should_note_it_on_the_primary_alone() {
    let (_whole, placed, object) = whole_and_placed(2);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let registration = crate::long_term::ObjectRegistration {
        start_offset: 0,
        end_offset: 1,
        registered_at: 1,
    };
    assert!(!partition.take_long_term_registered());

    Box::pin(register_object(
        &mut partition,
        &registration,
        Registering::Committed,
    ))
    .await;

    assert!(partition.take_long_term_registered());
    assert!(!partition.take_long_term_registered(), "taken once");
    assert!(
        !partition.take_long_term_changed(),
        "no manifest to publish"
    );
    let request = partition
        .register_object_request(
            &crate::long_term::ObjectRegistration {
                end_offset: 0,
                ..registration
            },
            91,
        )
        .unwrap();
    Box::pin(commit_long_term_request(&mut partition, request, true)).await;
    assert!(!partition.take_long_term_registered());
    assert_eq!(
        partition.long_term_log().unwrap().registrations().len(),
        2,
        "a backup applies it all the same"
    );
}

/// The primary publishes the manifest and rewrites, so it is the one that
/// learns of a commit to the long-term log.
#[compio::test]
async fn given_a_primary_when_the_command_of_a_segment_commits_should_note_that_the_log_changed() {
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(2);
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
    assert!(!partition.take_long_term_changed());

    Box::pin(commit_segment_command(&mut partition, &segment, false)).await;

    assert!(partition.take_long_term_changed());
    assert!(!partition.take_long_term_changed(), "taken once");
}

#[compio::test]
async fn given_a_backup_when_the_command_of_a_segment_commits_should_not_note_that_the_log_changed()
{
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(2);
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

    Box::pin(commit_segment_command(&mut partition, &segment, true)).await;

    assert!(!partition.take_long_term_changed());
}

/// The log refuses a segment past its limit. A segment stored then would
/// wait for its command forever, and hold back every rewrite after it.
#[compio::test]
async fn given_a_full_long_term_log_when_a_pass_runs_should_start_no_rewrite_until_it_is_shorter() {
    let (_whole, placed, object) = whole_and_placed(2);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let segments = crate::long_term::LONG_TERM_SEGMENTS_MAX as u64;
    for offset in 0..segments {
        let payload = crate::long_term::PublishSegment(iggy_object_store::ManifestSegment {
            start_offset: offset,
            end_offset: offset,
            start_timestamp: 0,
            end_timestamp: 0,
            max_timestamp: 0,
            size: 1,
            crc32c: 0,
            hash: [0; iggy_object_store::SEGMENT_HASH_LEN],
        })
        .encode();
        let applied = partition
            .state_machines
            .apply(
                100 + offset,
                crate::state_machine::MachineCommand {
                    kind: crate::long_term::PUBLISH_SEGMENT,
                    payload: &payload,
                },
            )
            .unwrap();
        assert_eq!(applied, crate::state_machine::Applied::Changed);
    }
    // One committed message above the floor, which a rewrite would take.
    partition.dirty_offset.store(segments, Ordering::Release);
    partition.offset.store(segments, Ordering::Release);
    assert_eq!(partition.long_term_lag(), 1);

    assert!(partition.begin_segment_rewrite().is_none());
    assert!(!partition.segment_rewrite_running());

    // A trim makes the log shorter, and the next pass rewrites again.
    let payload = crate::long_term::TrimSegments { up_to_offset: 0 }.encode();
    let applied = partition
        .state_machines
        .apply(
            100 + segments,
            crate::state_machine::MachineCommand {
                kind: crate::long_term::TRIM_SEGMENTS,
                payload: &payload,
            },
        )
        .unwrap();
    assert_eq!(applied, crate::state_machine::Applied::Changed);
    let Some(crate::RewriteStart::Plan(_, plan)) = partition.begin_segment_rewrite() else {
        panic!("a pass without a plan starts one");
    };
    assert_eq!((plan.start_offset, plan.up_to), (segments, segments));
}

/// A segment that ends before the commit point its rewrite started at has
/// committed messages behind it, as one cut at the byte cap does.
#[compio::test]
async fn given_a_segment_that_ends_before_the_commit_point_when_stored_should_say_more_is_behind() {
    use crate::LongTermWriter;
    let (_whole, placed, object) = whole_and_placed(4);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed, &store)).await;
    let writer = writer(&store);
    let Some(crate::RewriteStart::Plan(id, mut plan)) = partition.begin_segment_rewrite() else {
        panic!("a pass without a plan starts one");
    };
    assert_eq!(plan.up_to, 3);
    // Stands in for the byte cap, which no test reaches.
    plan.up_to = 1;
    let outcome = plan.run().await;
    let registration = partition
        .finish_segment_plan(id, outcome, IggyTimestamp::now())
        .unwrap();
    Box::pin(register_object(
        &mut partition,
        &registration,
        Registering::AsOp(100),
    ))
    .await;
    let (id, rewrite, scope) = Box::pin(begin_registered_rewrite(
        &mut partition,
        Registering::AsOp(100),
    ))
    .await
    .unwrap();
    let outcome = writer.write(rewrite, scope).await;
    let first = partition.finish_segment_rewrite(id, outcome).unwrap();
    assert_eq!(first.end_offset, 1);
    assert!(!partition.stored_segment_reached_commit());
    commit_published_segment(&mut partition, &first, 101);

    let second = Box::pin(rewrite_pass(&mut partition, &writer, 102))
        .await
        .unwrap();
    assert_eq!(second.end_offset, 3);
    assert!(partition.stored_segment_reached_commit());
}

/// A segment committed while the manifest was being stored is not in it,
/// and no publish starts while one runs, so the end of the publish asks for
/// the next one.
#[compio::test]
async fn given_a_segment_published_during_a_manifest_publish_when_it_ends_should_ask_for_another() {
    const STORED: crate::ManifestPublishOutcome =
        Ok(Ok(crate::ManifestPublished::Stored { etag: None }));
    let (_whole, placed, object) = whole_and_placed(4);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&placed[..2], &store)).await;
    let writer = writer(&store);
    let now = IggyTimestamp::now();
    Box::pin(rewrite_pass(&mut partition, &writer, 100)).await;
    let (id, manifest, _, _scope) = partition.begin_manifest_publish(now).unwrap();
    assert_eq!(manifest.floor, Some(1));
    Box::pin(commit_records(&mut partition, 3, &placed[2..])).await;
    Box::pin(rewrite_pass(&mut partition, &writer, 102)).await;
    assert!(
        partition.begin_manifest_publish(now).is_none(),
        "one at a time"
    );

    assert!(partition.finish_manifest_publish(id, &STORED, now));

    let later = next_store_at(now);
    let (id, manifest, _, _scope) = partition.begin_manifest_publish(later).unwrap();
    assert_eq!(manifest.floor, Some(3));
    assert!(
        !partition.finish_manifest_publish(id, &STORED, later),
        "the log stood still"
    );
}

/// The store may hold a manifest an earlier primary wrote before the last
/// segments committed. A new primary has one to store as soon as it leads,
/// with no segment of its own to commit.
#[compio::test]
async fn given_committed_long_term_segments_when_the_replica_leads_a_later_view_should_await_a_manifest_pass_that_lists_them()
 {
    const STORED: crate::ManifestPublishOutcome =
        Ok(Ok(crate::ManifestPublished::Stored { etag: None }));
    let (_whole, placed, object) = whole_and_placed(3);
    let store = Box::pin(store_with(object)).await;
    let (_directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let now = IggyTimestamp::now();
    assert!(partition.manifest_awaits_first_pass());
    let segment = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    let (id, _manifest, _, _scope) = partition.begin_manifest_publish(now).unwrap();
    partition.finish_manifest_publish(id, &STORED, now);
    assert!(!partition.manifest_awaits_first_pass());

    lose_primacy(&mut partition);
    assert!(!partition.manifest_awaits_first_pass(), "a backup");
    regain_primacy(&mut partition);

    assert!(partition.manifest_awaits_first_pass());
    let (_id, manifest, _, _scope) = partition.begin_manifest_publish(now).unwrap();
    assert_eq!(manifest.segments, [segment]);
    assert!(!partition.manifest_awaits_first_pass(), "its pass ran");
}
