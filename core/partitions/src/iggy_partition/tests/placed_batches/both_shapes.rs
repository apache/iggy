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
use iggy_common::PollingStrategy;
use std::collections::BTreeSet;

/// Which of the five one-message batches of [`mixed_records`] are placed.
const MIXED_SHAPES: [bool; 5] = [true, true, false, false, true];

/// `(start offset, end offset, holds placed)` of each segment the shapes of
/// [`MIXED_SHAPES`] give.
const MIXED_SEGMENTS: [(u64, u64, bool); 3] = [(0, 1, true), (2, 3, false), (4, 4, true)];

/// Five one-message batches, placed or whole as [`MIXED_SHAPES`] says.
pub(super) fn mixed_records() -> (Vec<Vec<u8>>, bytes::Bytes) {
    let (records, _, object) = shaped_records(&MIXED_SHAPES);
    (records, object)
}

/// One one-message batch for each of `shapes`, placed where it says so and
/// whole elsewhere, the same batches all whole, and the fresh object of the
/// placed ones.
fn shaped_records(shapes: &[bool]) -> (Vec<Vec<u8>>, Vec<Vec<u8>>, bytes::Bytes) {
    let (whole, placed, object) = whole_and_placed(shapes.len() as u64);
    let records = shapes
        .iter()
        .zip(whole.iter().zip(placed))
        .map(|(&is_placed, (whole, placed))| if is_placed { placed } else { whole.clone() })
        .collect();
    (records, whole, object)
}

/// A primary alone in its group that committed the batches of `shapes`,
/// with the store that holds their fresh object and the same batches whole.
async fn long_term_primary_of(
    shapes: &[bool],
) -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<iggy_object_store::MemoryStore>,
    Vec<Vec<u8>>,
) {
    let (records, whole, object) = shaped_records(shapes);
    let store = Box::pin(store_with(object)).await;
    let (directory, partition) = Box::pin(placing_primary_with(&records, &store)).await;
    (directory, partition, store, whole)
}

/// A moment past the store interval from now, when a store of the manifest
/// is never held back by an earlier one.
fn later_than_the_store_interval() -> IggyTimestamp {
    let interval = u64::try_from(crate::MANIFEST_STORE_INTERVAL.as_micros()).unwrap();
    IggyTimestamp::from(IggyTimestamp::now().as_micros() + interval)
}

/// Drop every committed entry of the journal, so reads go to the segments.
fn evict_journal(partition: &mut IggyPartition<IggyMessageBus>) {
    let resident = partition.log.journal().inner.resident_entries().len();
    partition.evict_committed_prefix(resident);
    assert!(
        partition
            .log
            .journal()
            .inner
            .resident_message_entries()
            .is_empty()
    );
}

fn is_placed_tier(
    partition: &mut IggyPartition<IggyMessageBus>,
    strategy: PollingStrategy,
) -> bool {
    let args = PollingArgs::new(strategy, 10, false);
    let plan = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
    matches!(plan.tier, crate::poll_plan::PollTier::Placed { .. })
}

/// A partition that keeps the long-term log under `root`, where boot
/// recovery finds its files, with the batches of [`mixed_records`]
/// committed.
pub(super) async fn long_term_partition_on_disk(
    root: &Path,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let mut partition = test_partition_with_replicas(3);
    partition.set_places_batches(true);
    partition.set_partition_dir(directory);
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    let (records, _) = mixed_records();
    Box::pin(commit_records(&mut partition, 1, &records)).await;
    (config, partition)
}

fn segment_shapes(segments: &[crate::Segment]) -> Vec<(u64, u64, bool)> {
    segments
        .iter()
        .map(|segment| {
            (
                segment.start_offset,
                segment.end_offset,
                segment.holds_placed,
            )
        })
        .collect()
}

#[compio::test]
async fn given_a_long_term_partition_when_the_batch_shape_changes_should_start_a_segment_there() {
    let root = tempfile::tempdir().unwrap();

    let (config, partition) = Box::pin(long_term_partition_on_disk(root.path())).await;

    assert_eq!(segment_shapes(partition.log.segments()), MIXED_SEGMENTS);
    let files = segment_file_bytes(Path::new(&config.get_partition_path(1, 1, 0)));
    assert_eq!(files[0].len(), 2 * PLACED_BATCH_SIZE);
    assert!(!iggy_binary_protocol::placement::is_placed(&files[1]));
    assert_eq!(placed_batches_in(&files[2]).len(), 1);
}

#[compio::test]
async fn given_segments_of_both_shapes_when_booting_should_read_the_shape_of_each_from_its_bytes() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(long_term_partition_on_disk(root.path())).await;
    let expected: Vec<_> = partition
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_timestamp, segment.size))
        .collect();
    drop(partition);

    let recovered = Box::pin(crate::load_long_term_segments(
        &config,
        IggyNamespace::new(1, 1, 0),
        IggyByteSize::from(1024 * 1024u64),
        false,
        &PartitionStats::default(),
        None,
    ))
    .await
    .unwrap();

    let segments: Vec<_> = recovered
        .segments
        .iter()
        .map(|recovered| recovered.segment.clone())
        .collect();
    assert_eq!(segment_shapes(&segments), MIXED_SEGMENTS);
    let bounds: Vec<_> = segments
        .iter()
        .map(|segment| (segment.start_timestamp, segment.size))
        .collect();
    assert_eq!(bounds, expected);
}

/// A booted replica finds the whole batches its segments hold, so it holds
/// placed sends back behind the ones the long-term log lacks.
#[compio::test]
async fn given_whole_segments_above_the_floor_when_booting_should_hold_placed_sends_back_and_mark_the_manifest()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(long_term_partition_on_disk(root.path())).await;
    drop(partition);
    let recovered = Box::pin(crate::load_long_term_segments(
        &config,
        IggyNamespace::new(1, 1, 0),
        IggyByteSize::from(1024 * 1024u64),
        false,
        &PartitionStats::default(),
        None,
    ))
    .await
    .unwrap();
    let directory = config.get_partition_path(1, 1, 0);
    let mut booted = test_partition_with_replicas(3);
    booted.set_places_batches(true);
    booted.set_partition_dir(directory.clone());
    booted.log.retire_front().unwrap();
    crate::partition_storage::hydrate_partition_log(&mut booted, &directory, 1, 1, 0, recovered)
        .await
        .unwrap();

    assert_eq!(segment_shapes(booted.log.segments()), MIXED_SEGMENTS);
    assert!(booted.holds_unpublished_whole_batches());
    assert!(
        booted
            .manifest(IggyTimestamp::now())
            .unwrap()
            .may_hold_unpublished_whole_batches
    );
}

#[compio::test]
async fn given_segments_of_both_shapes_when_walking_them_for_a_transfer_should_take_each_shape() {
    let root = tempfile::tempdir().unwrap();
    let (config, _partition) = Box::pin(long_term_partition_on_disk(root.path())).await;
    let files = segment_file_bytes(Path::new(&config.get_partition_path(1, 1, 0)));

    let mut walked = Vec::new();
    for (bytes, (start_offset, ..)) in files.iter().zip(MIXED_SEGMENTS) {
        let (stats, _) = crate::state_transfer::walk_segment_payload(start_offset, bytes, true)
            .await
            .unwrap();
        walked.push((start_offset, stats.end_offset, stats.holds_placed));
    }

    assert_eq!(walked, MIXED_SEGMENTS);
    // A partition that keeps no long-term log holds no placed segment.
    assert!(
        crate::state_transfer::walk_segment_payload(0, &files[0], false)
            .await
            .is_err()
    );
}

/// A long-term primary takes a send with its messages whatever its mode, and
/// a send that was uploading when the partition stopped placing still
/// commits as placed, once the long-term log holds the whole batch before
/// it.
#[compio::test]
async fn given_a_long_term_primary_when_it_takes_sends_of_both_shapes_should_commit_each_in_its_own_segment()
 {
    let store = Box::pin(store_with(bytes::Bytes::new())).await;
    let (_directory, mut partition) = Box::pin(placing_primary_with(&[], &store)).await;
    let config = repair_config();
    partition.set_places_batches(false);
    assert!(partition.keeps_long_term_log());
    store_manifest(&mut partition, IggyTimestamp::now()).unwrap();
    let whole = super::super::free_space::send_request(&partition);

    Box::pin(partition.on_request(whole, None)).await;
    assert_eq!(partition.consensus().sequencer().current_sequence(), 1);
    partition.consensus().advance_commit_max(1);
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    store_manifest(&mut partition, later_than_the_store_interval()).unwrap();
    assert!(partition.takes_placed_sends());
    let head = partition.consensus().sequencer().current_sequence();
    let placed = placed_client_request(&partition, 2, 2);
    Box::pin(partition.on_placed_request(placed, None)).await;
    assert_eq!(
        partition.consensus().sequencer().current_sequence(),
        head + 1
    );
    partition.consensus().advance_commit_max(head + 1);
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.offset.load(Ordering::Acquire), 2);
    assert_eq!(
        segment_shapes(partition.log.segments()),
        [(0, 0, false), (1, 2, true)]
    );
}

/// A placed batch at 0 and a whole one at 1 committed, and the partition
/// places again. A placed batch at 2 would follow a whole batch that only
/// the local disks hold, and an origin recovery after their loss would
/// drop it although its messages and its proof survive. The recovery walks
/// from the floor of the stored manifest, so the primary refuses placed
/// sends until a stored manifest lists the whole batch, also after the
/// rewrite committed it to the long-term log, and the next one commits at 2
/// above a floor of 1.
#[compio::test]
async fn given_an_unpublished_whole_batch_when_a_placed_send_arrives_should_refuse_it_until_a_stored_manifest_lists_the_whole_batch()
 {
    let (_directory, mut partition, store, _whole) =
        Box::pin(long_term_primary_of(&[true, false])).await;
    let config = repair_config();
    assert!(partition.places_batches());
    assert!(partition.holds_unpublished_whole_batches());
    assert!(!partition.takes_placed_sends());
    let head = partition.consensus().sequencer().current_sequence();

    let (sender, refusal) = consensus::oneshot_channel();
    let refused = placed_client_request(&partition, 2, 1);
    Box::pin(partition.on_placed_request(refused, Some(sender))).await;

    assert_eq!(partition.consensus().sequencer().current_sequence(), head);
    assert_eq!(
        refusal.await.unwrap().header().status,
        IggyError::TransientNotAccepted.as_code()
    );
    let segment = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    assert_eq!((segment.start_offset, segment.end_offset), (0, 1));
    assert!(!partition.holds_unpublished_whole_batches());
    assert!(
        !partition.takes_placed_sends(),
        "no stored manifest lists it"
    );
    let stored = store_manifest(&mut partition, later_than_the_store_interval()).unwrap();
    assert_eq!(stored.floor, Some(1));
    assert!(partition.takes_placed_sends());
    let head = partition.consensus().sequencer().current_sequence();
    let placed = placed_client_request(&partition, 3, 1);
    Box::pin(partition.on_placed_request(placed, None)).await;
    assert_eq!(
        partition.consensus().sequencer().current_sequence(),
        head + 1
    );
    partition.consensus().advance_commit_max(head + 1);
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.offset.load(Ordering::Acquire), 2);
    assert_eq!(partition.long_term_floor(), Some(1));
}

/// A partition that drains for a history transition refuses every send but
/// the transition, and one whose history is deleted refuses every send. The
/// node's upload path asks before it stores the messages of a send, or holds
/// one behind unpublished whole batches, and hears that the partition takes
/// none: nothing would ever commit where those messages sit.
#[compio::test]
async fn given_a_history_transition_when_it_is_latched_or_committed_should_take_and_hold_no_placed_send()
 {
    let (_directory, mut partition, store, _whole) =
        Box::pin(long_term_primary_of(&[true, false])).await;
    let transition = TransitionPartitionHistoryRequest {
        incarnation: partition.created_revision(),
        metadata_op: partition.required_metadata_frontier + 1,
    };
    assert!(partition.waits_for_whole_tail_publish());
    partition.pending_history_transition.set(Some(transition));
    assert!(!partition.waits_for_whole_tail_publish());
    partition.pending_history_transition.set(None);
    Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    store_manifest(&mut partition, later_than_the_store_interval()).unwrap();
    assert!(partition.takes_placed_sends());

    partition.pending_history_transition.set(Some(transition));
    assert!(!partition.takes_placed_sends(), "the transition is latched");
    let fence_op = partition.consensus().commit_min() + 1;
    partition
        .apply_history_transition(transition, fence_op)
        .unwrap();
    assert!(partition.history_deleted());
    assert!(!partition.takes_placed_sends(), "the history is deleted");
    assert!(!partition.waits_for_whole_tail_publish());
}

/// A whole batch above the floor that a view change took back with the
/// uncommitted tail no longer holds placed sends back.
#[compio::test]
async fn given_an_uncommitted_whole_batch_when_it_is_truncated_should_take_placed_sends_again() {
    let (_directory, mut partition) = Box::pin(placing_primary()).await;
    partition.set_places_batches(false);
    store_manifest(&mut partition, IggyTimestamp::now()).unwrap();
    let whole = super::super::free_space::send_request(&partition);
    Box::pin(partition.on_request(whole, None)).await;
    assert!(partition.holds_unpublished_whole_batches());

    Box::pin(partition.truncate_uncommitted_from(1))
        .await
        .unwrap();

    assert!(!partition.holds_unpublished_whole_batches());
}

#[compio::test]
async fn given_a_long_term_backup_when_batches_of_both_shapes_arrive_should_journal_each() {
    let (_directory, mut partition) = Box::pin(placing_partition()).await;
    let (records, _) = placed_records(1);
    let whole = checksummed_segment_prepare(1, 0, 0, b"abcdefgh");
    let placed = stamped_placed_prepare(&partition, 2, 1, &records[0]);

    Box::pin(partition.apply_replicated_operation(whole))
        .await
        .unwrap();
    Box::pin(partition.apply_replicated_operation(placed))
        .await
        .unwrap();

    assert_eq!(partition.dirty_offset.load(Ordering::Relaxed), 1);
}

#[compio::test]
async fn given_segments_of_both_shapes_and_the_journal_when_polling_should_read_what_whole_batches_give()
 {
    let (_directory, mut partition, _store, whole) =
        Box::pin(long_term_primary_of(&MIXED_SHAPES)).await;
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;
    // A topic switched to whole batches reads its placed ones all the same.
    partition.set_places_batches(false);

    assert_eq!(segment_shapes(partition.log.segments()), MIXED_SEGMENTS);
    assert_eq!(
        Box::pin(super::super::remote_poll::polled_all(&mut partition)).await,
        expected
    );
    evict_journal(&mut partition);
    assert_eq!(
        Box::pin(super::super::remote_poll::polled_all(&mut partition)).await,
        expected
    );
}

#[compio::test]
async fn given_whole_batches_after_the_last_placed_one_when_polling_them_by_offset_should_read_them_as_any_partition()
 {
    let (_directory, mut partition, _store, whole) =
        Box::pin(long_term_primary_of(&[true, false, false, false, false])).await;
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;

    assert!(is_placed_tier(&mut partition, PollingStrategy::offset(0)));
    assert!(!is_placed_tier(&mut partition, PollingStrategy::offset(1)));
    assert!(!is_placed_tier(&mut partition, PollingStrategy::offset(3)));
    assert!(is_placed_tier(
        &mut partition,
        PollingStrategy::timestamp(IggyTimestamp::from(0))
    ));
    assert_eq!(
        Box::pin(super::super::remote_poll::polled_all(&mut partition)).await,
        expected
    );
}

/// The long-term segment a rewrite stores for the batches of
/// [`MIXED_SHAPES`], read from the journal or, with `from_segments`, from the
/// local segments alone, and the segment whole batches give.
async fn rewritten_mixed_log(from_segments: bool) -> (Vec<u8>, Vec<u8>) {
    let (_directory, mut partition, store, whole) =
        Box::pin(long_term_primary_of(&MIXED_SHAPES)).await;
    let expected_log = Box::pin(log_of_whole_batches(&whole)).await;
    if from_segments {
        evict_journal(&mut partition);
    }

    let segment = Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();

    assert_eq!((segment.start_offset, segment.end_offset), (0, 4));
    let log = Box::pin(object_bytes(
        &store,
        &long_term_key(0, 4, iggy_object_store::SegmentObject::Log),
    ))
    .await;
    (log, expected_log)
}

#[compio::test]
async fn given_batches_of_both_shapes_when_rewriting_should_store_the_segment_whole_batches_give() {
    let (log, expected_log) = Box::pin(rewritten_mixed_log(false)).await;
    assert_eq!(log, expected_log);
    let (log, expected_log) = Box::pin(rewritten_mixed_log(true)).await;
    assert_eq!(log, expected_log);
}

#[compio::test]
async fn given_batches_of_both_shapes_when_counting_the_backlog_should_count_every_batch() {
    let (_directory, mut partition, _store, whole) =
        Box::pin(long_term_primary_of(&MIXED_SHAPES)).await;

    let (id, walk) = partition.begin_backlog_walk().unwrap();
    partition.finish_backlog_walk(id, walk.run().await);

    let all: u64 = whole.iter().map(|record| record.len() as u64).sum();
    assert_eq!(partition.long_term_backlog(), Some(all));
}

#[compio::test]
async fn given_segments_of_both_shapes_when_the_sweep_asks_should_name_the_objects_of_the_placed_batches_above_the_floor()
 {
    let (_directory, mut partition, store, _whole) =
        Box::pin(long_term_primary_of(&MIXED_SHAPES)).await;

    let in_use = partition.fresh_objects_in_use().unwrap().read().await;
    assert_eq!(in_use, Ok(BTreeSet::from([FRESH_OBJECT])));

    Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    let in_use = partition.fresh_objects_in_use().unwrap().read().await;
    assert_eq!(in_use, Ok(BTreeSet::new()));
}

/// A partition that never placed a batch above its long-term floor has
/// nothing to prove, so it never reads its records for proof rows.
#[compio::test]
async fn given_only_whole_batches_above_the_floor_when_asked_for_a_proof_walk_should_need_none() {
    let (_directory, mut partition, _store, _whole) =
        Box::pin(long_term_primary_of(&[false, false, false])).await;

    assert!(!partition.needs_proof_walk());
    assert!(partition.begin_proof_walk().is_none());
}

/// A whole batch needs no proof row, and the rows of the placed batches on
/// either side of it stay one run.
#[compio::test]
async fn given_whole_batches_between_placed_ones_when_proving_should_keep_a_row_for_each_placed_one_only()
 {
    let (_directory, partition, _store, _whole) =
        Box::pin(long_term_primary_of(&MIXED_SHAPES)).await;

    assert!(!partition.needs_proof_walk());
    let walked = partition
        .placed_read_plan(None)
        .proof_rows(0, 4)
        .await
        .unwrap();
    let rows: Vec<_> = walked.rows.iter().map(|row| row.base_offset).collect();
    assert_eq!(rows, [0, 1, 4]);
    assert_eq!((walked.from, walked.end), (0, 5));
}

/// Local retention removes only what the long-term log holds, and a poll
/// below the floor reads the long-term segment.
#[compio::test]
async fn given_local_retention_when_removing_should_remove_only_the_segments_at_or_below_the_floor()
{
    let (_directory, mut partition, store, whole) =
        Box::pin(long_term_primary_of(&MIXED_SHAPES)).await;
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;
    let config = repair_config();
    let keep_nothing = crate::LocalEnvelope {
        age: IggyExpiry::NeverExpire,
        size: Some(0),
    };
    let now = IggyTimestamp::now();

    // Without a floor the long-term log holds none of them.
    assert_eq!(partition.local_retention_end(now, keep_nothing), None);
    let segment = Box::pin(store_segment_up_to(&mut partition, &store, 3)).await;
    let command = partition.publish_segment_request(&segment, 1).unwrap();
    Box::pin(commit_long_term_request(&mut partition, command, false)).await;
    assert_eq!(partition.long_term_floor(), Some(3));
    let keep_all = crate::LocalEnvelope {
        age: IggyExpiry::NeverExpire,
        size: None,
    };
    assert_eq!(partition.local_retention_end(now, keep_all), None);

    Box::pin(partition.remove_local_segments(now, keep_nothing)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(
        segment_shapes(partition.log.segments()),
        [MIXED_SEGMENTS[2]]
    );
    assert_eq!(
        Box::pin(super::super::remote_poll::polled_all(&mut partition)).await,
        expected
    );
}

/// What a poll of `strategy` for up to ten messages returns: how many, and
/// the offset of the last one.
async fn polled_span(
    partition: &mut IggyPartition<IggyMessageBus>,
    strategy: PollingStrategy,
) -> (u32, Option<u64>) {
    let args = PollingArgs::new(strategy, 10, false);
    let result = partition
        .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
        .execute()
        .await;
    assert_eq!(result.read_error, None);
    (result.message_count, result.last_matching_offset)
}

/// A trim of the long-term log deletes its offsets even where the local
/// segment that holds them reaches past the trim point and stays on disk.
#[compio::test]
async fn given_a_local_segment_that_straddles_the_trim_point_when_polling_from_the_start_should_skip_the_trimmed_offsets()
 {
    let (_directory, mut partition, store, _whole) =
        Box::pin(long_term_primary_of(&[false; 5])).await;
    for (request, up_to) in (1..).zip([1, 3]) {
        let segment = Box::pin(store_segment_up_to(&mut partition, &store, up_to)).await;
        let command = partition
            .publish_segment_request(&segment, request)
            .unwrap();
        Box::pin(commit_long_term_request(&mut partition, command, false)).await;
    }
    let trim = partition.trim_segments_request(1, 10).unwrap();
    Box::pin(commit_long_term_request(&mut partition, trim, false)).await;
    evict_journal(&mut partition);

    assert_eq!(partition.long_term_trim_point(), Some(1));
    assert_eq!(segment_shapes(partition.log.segments()), [(0, 4, false)]);
    assert!(!is_placed_tier(&mut partition, PollingStrategy::offset(0)));
    for strategy in [PollingStrategy::offset(0), PollingStrategy::first()] {
        assert_eq!(
            Box::pin(polled_span(&mut partition, strategy)).await,
            (3, Some(4))
        );
    }
    assert_eq!(
        Box::pin(polled_span(&mut partition, PollingStrategy::offset(3))).await,
        (2, Some(4))
    );
}

/// A timestamp poll stamped in the trimmed prefix of a local segment that
/// survives the trim starts after the trim point, read from the local
/// segment or, with placed batches, put back together.
#[compio::test]
async fn given_a_local_segment_that_straddles_the_trim_point_when_polling_by_a_trimmed_timestamp_should_skip_the_trimmed_offsets()
 {
    for (shapes, placed_tier) in [([false; 5], false), ([true; 5], true)] {
        let (_directory, mut partition, store, _whole) =
            Box::pin(long_term_primary_of(&shapes)).await;
        for (request, up_to) in (1..).zip([1, 3]) {
            let segment = Box::pin(store_segment_up_to(&mut partition, &store, up_to)).await;
            let command = partition
                .publish_segment_request(&segment, request)
                .unwrap();
            Box::pin(commit_long_term_request(&mut partition, command, false)).await;
        }
        let trim = partition.trim_segments_request(1, 10).unwrap();
        Box::pin(commit_long_term_request(&mut partition, trim, false)).await;
        evict_journal(&mut partition);

        assert_eq!(partition.long_term_trim_point(), Some(1));
        assert_eq!(
            segment_shapes(partition.log.segments()),
            [(0, 4, shapes[0])]
        );
        let trimmed = PollingStrategy::timestamp(IggyTimestamp::from(0));
        assert_eq!(is_placed_tier(&mut partition, trimmed), placed_tier);
        assert_eq!(
            Box::pin(polled_span(&mut partition, trimmed)).await,
            (3, Some(4))
        );
    }
}

/// `(offset, timestamp, position)` of each batch the segment file `bytes`
/// holds, as the entries of a full index of it.
fn index_entries_of(bytes: &[u8]) -> Vec<[u64; 3]> {
    let mut entries = Vec::new();
    let mut position = 0;
    while position < bytes.len() {
        let header = BatchHeader::decode(&bytes[position..]).unwrap();
        entries.push([header.base_offset, header.base_timestamp, position as u64]);
        position += header.total_size();
    }
    entries
}

fn write_index(path: &Path, entries: &[[u64; 3]]) {
    let bytes: Vec<u8> = entries
        .iter()
        .flatten()
        .flat_map(|field| field.to_le_bytes())
        .collect();
    std::fs::write(path, bytes).unwrap();
}

/// A whole segment before a placed one is read by the placed walk, which
/// takes its start from the segment's index. An entry damaged to point at a
/// later batch fails the poll, so it neither skips the message it asked for
/// nor hands an auto-commit an offset past it.
#[compio::test]
async fn given_a_damaged_index_entry_that_points_at_a_later_batch_when_polling_through_both_shapes_should_fail_without_skipping()
 {
    let (directory, mut partition, _store, _whole) =
        Box::pin(long_term_primary_of(&[false, false, false, false, true])).await;
    evict_journal(&mut partition);
    assert_eq!(
        segment_shapes(partition.log.segments()),
        [(0, 3, false), (4, 4, true)]
    );
    let index = directory.path().join(format!("{:0>20}.index", 0));
    let entries = index_entries_of(&segment_file_bytes(directory.path())[0]);
    assert!(is_placed_tier(&mut partition, PollingStrategy::offset(2)));

    write_index(&index, &[entries[0], entries[2]]);
    assert_eq!(
        Box::pin(polled_span(&mut partition, PollingStrategy::offset(2))).await,
        (3, Some(4))
    );

    let [offset, timestamp, _] = entries[2];
    let [_, _, later] = entries[3];
    write_index(&index, &[entries[0], [offset, timestamp, later]]);
    let args = PollingArgs::new(PollingStrategy::offset(2), 10, true);
    let result = partition
        .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
        .execute()
        .await;
    assert!(result.read_error.is_some());
    assert_eq!(
        (result.message_count, result.last_matching_offset),
        (0, None)
    );
}

/// `(messages, bytes, segments)` the partition counts.
fn counts(partition: &IggyPartition<IggyMessageBus>) -> (u64, u64, u32) {
    (
        partition.stats.messages_count_inconsistent(),
        partition.stats.size_bytes_inconsistent(),
        partition.stats.segments_count_inconsistent(),
    )
}

/// A primary of the batches of [`MIXED_SHAPES`] whose long-term log holds
/// offsets `0..=1` and `2..=3` as two segments, and whose consumer stopped
/// at offset 0.
async fn long_term_primary_with_a_stalled_consumer() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Vec<Vec<u8>>,
) {
    let (directory, mut partition, store, whole) =
        Box::pin(long_term_primary_of(&MIXED_SHAPES)).await;
    for (request, up_to) in (1..).zip([1, 3]) {
        let segment = Box::pin(store_segment_up_to(&mut partition, &store, up_to)).await;
        let command = partition
            .publish_segment_request(&segment, request)
            .unwrap();
        Box::pin(commit_long_term_request(&mut partition, command, false)).await;
    }
    partition.consumer_offsets.borrow_mut().insert(
        1,
        ConsumerOffset::new(ConsumerKind::Consumer, 1, 0, String::new()),
    );
    (directory, partition, whole)
}

const KEEP_NOTHING: crate::LocalEnvelope = crate::LocalEnvelope {
    age: IggyExpiry::NeverExpire,
    size: Some(0),
};

#[compio::test]
async fn given_offset_zero_retained_remotely_when_its_local_copy_leaves_should_allow_consumer_stores()
 {
    let (_directory, mut partition, store, whole) = Box::pin(long_term_primary_of(&[false])).await;
    let config = repair_config();
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    let segment = Box::pin(store_segment_up_to(&mut partition, &store, 0)).await;
    let publish = partition.publish_segment_request(&segment, 1).unwrap();
    Box::pin(commit_long_term_request(&mut partition, publish, false)).await;
    Box::pin(partition.remove_local_segments(IggyTimestamp::now(), KEEP_NOTHING)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.stats.current_offset(), 0);
    assert_eq!(partition.log.segments()[0].start_offset, 1);
    assert_eq!(partition.stats.messages_count_inconsistent(), 1);
    assert_eq!(
        Box::pin(super::super::remote_poll::polled_all(&mut partition)).await,
        Box::pin(polls_of_whole_batches(&whole)).await
    );
    for kind in [ConsumerKind::Consumer, ConsumerKind::ConsumerGroup] {
        assert_eq!(partition.store_offset_range_error(kind, 0), None);
    }

    let trim = partition.trim_segments_request(0, 2).unwrap();
    Box::pin(commit_long_term_request(&mut partition, trim, false)).await;
    Box::pin(partition.remove_trimmed_segments()).await;
    assert_eq!(partition.long_term_segments(), [segment]);
    assert_eq!(
        partition.long_term_trim_point(),
        None,
        "the last remote segment stays"
    );
    for kind in [ConsumerKind::Consumer, ConsumerKind::ConsumerGroup] {
        assert_eq!(partition.store_offset_range_error(kind, 0), None);
    }
}

/// Local retention removes only copies: a consumer that stopped below them
/// reads them from the long-term log, so it holds none of them, and the
/// partition keeps counting their messages and bytes until a trim of the
/// long-term log deletes them.
#[compio::test]
async fn given_a_stalled_consumer_when_local_retention_removes_copies_should_remove_them_and_keep_their_counts_until_a_trim()
 {
    let (_directory, mut partition, whole) =
        Box::pin(long_term_primary_with_a_stalled_consumer()).await;
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;
    let config = repair_config();
    let (messages, bytes, segments) = counts(&partition);
    let first_bytes = partition.log.segments()[0].size.as_bytes_u64();

    #[cfg(unix)]
    let (log, index) = {
        let (log, index) = partition.log.storages()[0].segment_and_index_paths();
        let (log, index) = (PathBuf::from(log.unwrap()), PathBuf::from(index.unwrap()));
        std::fs::remove_file(&index).unwrap();
        std::fs::create_dir(&index).unwrap();
        (log, index)
    };
    Box::pin(partition.remove_local_segments(IggyTimestamp::now(), KEEP_NOTHING)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(
        segment_shapes(partition.log.segments()),
        [MIXED_SEGMENTS[2]]
    );
    let remaining_segments = segments - if cfg!(unix) { 1 } else { 2 };
    assert_eq!(counts(&partition), (messages, bytes, remaining_segments));
    #[cfg(unix)]
    {
        assert!(!log.exists());
        assert!(index.is_dir());
    }
    assert_eq!(
        Box::pin(super::super::remote_poll::polled_all(&mut partition)).await,
        expected
    );

    let trim = partition.trim_segments_request(1, 10).unwrap();
    Box::pin(commit_long_term_request(&mut partition, trim, false)).await;
    Box::pin(partition.remove_trimmed_segments()).await;

    assert_eq!(
        counts(&partition),
        if cfg!(unix) {
            (messages, bytes, remaining_segments)
        } else {
            (messages - 2, bytes - first_bytes, remaining_segments)
        }
    );
    #[cfg(unix)]
    {
        std::fs::remove_dir(&index).unwrap();
        std::fs::write(&index, []).unwrap();
        let deadline = partition.retention_retry_deadline().unwrap();
        let clock = partition.consensus.tick_clock();
        while clock.now() < deadline {
            clock.advance();
        }
        Box::pin(settle_partition_io(&mut partition, &config)).await;
        assert!(!index.exists());
        assert!(partition.retention_retry_deadline().is_none());
        assert_eq!(
            counts(&partition),
            (messages - 2, bytes - first_bytes, segments - 2)
        );
    }
}

/// After a boot or an install the counts start from the segments on disk,
/// so the offsets whose local copies left before are counted again, from
/// the long-term segments that hold them.
#[compio::test]
async fn given_copies_removed_before_a_restart_when_retention_runs_should_count_their_messages_again()
 {
    let (_directory, mut partition, _whole) =
        Box::pin(long_term_primary_with_a_stalled_consumer()).await;
    let config = repair_config();
    let (messages, _, _) = counts(&partition);
    Box::pin(partition.remove_local_segments(IggyTimestamp::now(), KEEP_NOTHING)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    let local = &partition.log.segments()[0];
    let local_bytes = local.size.as_bytes_u64();
    let long_term_bytes: u64 = partition
        .long_term_segments()
        .iter()
        .map(|segment| segment.size)
        .sum();
    partition.stats.zero_out_all();
    partition.forget_evicted_copies();
    partition.stats.increment_messages_count(1);
    partition.stats.increment_size_bytes(local_bytes);
    partition.stats.increment_segments_count(1);

    Box::pin(partition.remove_trimmed_segments()).await;
    Box::pin(partition.remove_trimmed_segments()).await;

    assert_eq!(
        counts(&partition),
        (messages, local_bytes + long_term_bytes, 1)
    );
}

/// A tail poll checks the newest placed batch the partition took rather than
/// walk its segments and journal. The journal keeps it when its entries
/// leave for the segments, and a boot finds it in the segments it recovers.
#[compio::test]
async fn given_placed_batches_before_whole_ones_when_they_leave_the_journal_or_the_node_boots_should_keep_the_newest_placed_offset()
 {
    let (_directory, mut partition, _store, _whole) =
        Box::pin(long_term_primary_of(&[true, true, false, false, false])).await;
    assert_eq!(partition.newest_placed_offset(), Some(1));
    evict_journal(&mut partition);

    assert_eq!(partition.newest_placed_offset(), Some(1));
    assert!(is_placed_tier(&mut partition, PollingStrategy::offset(1)));
    assert!(!is_placed_tier(&mut partition, PollingStrategy::offset(2)));

    let root = tempfile::tempdir().unwrap();
    let (config, on_disk) = Box::pin(long_term_partition_on_disk(root.path())).await;
    drop(on_disk);
    let recovered = Box::pin(crate::load_long_term_segments(
        &config,
        IggyNamespace::new(1, 1, 0),
        IggyByteSize::from(1024 * 1024u64),
        false,
        &PartitionStats::default(),
        None,
    ))
    .await
    .unwrap();
    let mut booted = test_partition_with_replicas(3);
    booted.log.retire_front().unwrap();
    for recovered in recovered.segments {
        booted
            .log
            .add_persisted_segment(recovered.segment, recovered.storage, None, None);
    }

    assert_eq!(booted.newest_placed_offset(), Some(4));
}

/// A timestamp poll stamped after the newest placed batch reads the whole
/// tail through the disk and journal tier, as an offset poll above it does.
/// The partition keeps the stamp when the batch leaves the journal.
#[compio::test]
async fn given_whole_batches_after_the_last_placed_one_when_polling_them_by_timestamp_should_read_them_as_any_partition()
 {
    let (_directory, mut partition, _store, _whole) =
        Box::pin(long_term_primary_of(&[true, false, false, false, false])).await;
    let newest = partition.newest_placed_timestamp().unwrap();

    for evicted in [false, true] {
        if evicted {
            evict_journal(&mut partition);
            assert_eq!(partition.newest_placed_timestamp(), Some(newest));
        }
        assert!(is_placed_tier(
            &mut partition,
            PollingStrategy::timestamp(IggyTimestamp::from(newest))
        ));
        assert!(!is_placed_tier(
            &mut partition,
            PollingStrategy::timestamp(IggyTimestamp::from(newest + 1))
        ));
    }
}
