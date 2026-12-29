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

use super::eviction::{chain_records, reboot, tiered_partition_on_disk};
use super::linked_append::origin_batch;
use super::linked_gap_files::{commit_linked, linked_primary_on_disk};
use super::{BATCHES_PER_SEGMENT, RECEIVER_OPS, journal_send_record, segment_records};
use crate::migration_seal::{MIGRATION_SEAL, MigrationSealTarget};
use crate::segment_chain::ChainRecord;
use crate::{
    IggyPartition, Partition, PollingConsumer, Segment, SegmentRemoval,
    iggy_partition::{
        SEGMENT_REMOVAL_BUDGET_PER_PASS, leading_expired_end, leading_oversized_end,
        nth_oldest_sealed_end,
    },
};
use iggy_common::{
    ConsumerKind, ConsumerOffset, IggyByteSize, IggyDuration, IggyError, IggyExpiry, IggyTimestamp,
};
use message_bus::IggyMessageBus;
use server_common::SegmentStorage;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub(super) const CONSUMER_ID: u32 = 7;

pub(super) fn seed_consumer_offset(
    partition: &IggyPartition<IggyMessageBus>,
    id: u32,
    offset: u64,
) {
    partition.consumer_offsets.borrow_mut().insert(
        id as usize,
        ConsumerOffset::new(ConsumerKind::Consumer, id, offset, String::new()),
    );
    partition.seed_recovered_consumer_offset(ConsumerKind::Consumer, id, offset, offset);
}

fn segment(end_offset: u64, max_timestamp: u64, size: u64, sealed: bool) -> Segment {
    let mut segment = Segment::new(0, IggyByteSize::from(0u64));
    segment.end_offset = end_offset;
    segment.max_timestamp = max_timestamp;
    segment.size = IggyByteSize::from(size);
    segment.sealed = sealed;
    segment
}

fn one_second() -> IggyExpiry {
    IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(1)))
}

/// Shape of one sealed segment in the [`partition_with_sealed_run`] fixture.
const MESSAGES_PER_SEGMENT: u64 = 10;
const BYTES_PER_SEGMENT: u64 = 100;

/// A topic's configured segment size, and the largest batch that can be
/// appended to it.
const SEGMENT_SIZE: u64 = 1_000;
const MAX_BATCH_SIZE: u64 = 100;
/// The size a sealed segment actually reaches. The batch that crosses
/// `SEGMENT_SIZE` is appended whole, so a sealed segment closes somewhere
/// in `[SEGMENT_SIZE, SEGMENT_SIZE + MAX_BATCH_SIZE)`. Retention asserted
/// at exactly `SEGMENT_SIZE` would miss that entirely.
const SEALED_SIZE: u64 = SEGMENT_SIZE + 40;
/// What the cleaner enforces for a cap of one segment: the per-partition
/// share, floored at the largest a sealed segment can be.
const FLOORED_BUDGET: u64 = SEGMENT_SIZE + MAX_BATCH_SIZE;

fn sealed_run_segment(start_offset: u64) -> Segment {
    let mut segment = segment(
        start_offset + MESSAGES_PER_SEGMENT - 1,
        1,
        BYTES_PER_SEGMENT,
        true,
    );
    segment.start_offset = start_offset;
    segment
}

/// Partition whose log is `sealed_count` sealed segments followed by the
/// active one, with stats seeded to match. Every storage is the in-memory
/// default (no reader, so no path), which is what lets retirement run its
/// full body here without touching the filesystem.
fn partition_with_sealed_run(sealed_count: u64) -> IggyPartition<IggyMessageBus> {
    let mut partition = super::test_partition();
    // The fixture ships one unsealed segment: rewrite it as the head of the
    // run and append a fresh active segment last, where the removal walk
    // always stops.
    partition.log.segments_mut()[0] = sealed_run_segment(0);
    for index in 1..sealed_count {
        partition.log.add_persisted_segment(
            sealed_run_segment(index * MESSAGES_PER_SEGMENT),
            SegmentStorage::default(),
            None,
            None,
        );
    }
    partition.log.add_persisted_segment(
        Segment::new(
            sealed_count * MESSAGES_PER_SEGMENT,
            IggyByteSize::from(BYTES_PER_SEGMENT),
        ),
        SegmentStorage::default(),
        None,
        None,
    );
    let stats = &partition.stats;
    stats.increment_segments_count(u32::try_from(sealed_count).expect("run fits a u32"));
    stats.increment_messages_count(sealed_count * MESSAGES_PER_SEGMENT);
    stats.increment_size_bytes(sealed_count * BYTES_PER_SEGMENT);
    let end = sealed_count * MESSAGES_PER_SEGMENT - 1;
    stats.set_current_offset(end);
    partition.offset.store(end, Ordering::Release);
    partition.dirty_offset.store(end, Ordering::Relaxed);
    partition.set_offset_space_used(true);
    partition
}

async fn attach_retention_files(partition: &mut IggyPartition<IggyMessageBus>, directory: &Path) {
    let log_path = directory.join("00000000000000000000.log");
    let index_path = directory.join("00000000000000000000.index");
    std::fs::write(
        &log_path,
        vec![7u8; usize::try_from(BYTES_PER_SEGMENT).unwrap()],
    )
    .unwrap();
    std::fs::write(&index_path, []).unwrap();
    partition.set_partition_dir(directory.to_str().unwrap().to_owned());
    partition.log.storages_mut()[0] = SegmentStorage::new(
        log_path.to_str().unwrap(),
        index_path.to_str().unwrap(),
        BYTES_PER_SEGMENT,
        0,
        true,
    )
    .await
    .unwrap();
}

#[cfg(unix)]
#[compio::test]
async fn given_a_blocked_index_when_retention_retries_should_not_account_twice() {
    let directory = tempfile::tempdir().unwrap();
    let log_path = directory.path().join("00000000000000000000.log");
    let index_path = directory.path().join("00000000000000000000.index");
    let mut partition = partition_with_sealed_run(2);
    attach_retention_files(&mut partition, directory.path()).await;
    let initial_segments = partition.stats.segments_count_inconsistent();
    std::fs::remove_file(&index_path).unwrap();
    std::fs::create_dir(&index_path).unwrap();

    let through = 2 * MESSAGES_PER_SEGMENT - 1;
    let blocked = partition.remove_sealed_segments_up_to(through).await;
    assert_eq!(
        partition.log.segments()[0].start_offset,
        2 * MESSAGES_PER_SEGMENT
    );
    assert!(!log_path.exists());
    assert!(index_path.is_dir());
    assert_eq!(
        (blocked.segments, blocked.messages),
        (1, MESSAGES_PER_SEGMENT)
    );
    assert!(blocked.invalidates_transfer, "retirement precedes cleanup");
    assert_eq!(
        partition.stats.segments_count_inconsistent(),
        initial_segments - 1
    );
    assert_eq!(
        partition.stats.messages_count_inconsistent(),
        MESSAGES_PER_SEGMENT
    );
    assert_eq!(partition.stats.size_bytes_inconsistent(), BYTES_PER_SEGMENT);

    std::fs::remove_dir(&index_path).unwrap();
    std::fs::write(&index_path, []).unwrap();
    assert_eq!(
        partition.remove_sealed_segments_up_to(through).await,
        SegmentRemoval::default()
    );
    assert!(index_path.exists(), "the sidecar retry is not due yet");
    let deadline = partition.retention_retry_deadline().unwrap();
    let clock = partition.consensus.tick_clock();
    while clock.now() < deadline {
        clock.advance();
    }
    let retried = partition.remove_sealed_segments_up_to(through).await;
    assert_eq!(
        retried,
        SegmentRemoval {
            segments: 1,
            messages: MESSAGES_PER_SEGMENT,
            ..SegmentRemoval::default()
        }
    );
    assert_eq!(
        partition.stats.segments_count_inconsistent(),
        initial_segments - 2
    );
    assert_eq!(partition.stats.messages_count_inconsistent(), 0);
    assert_eq!(partition.stats.size_bytes_inconsistent(), 0);
    assert!(!index_path.exists());
    assert_eq!(
        partition.remove_sealed_segments_up_to(through).await,
        SegmentRemoval::default()
    );
}

#[compio::test]
async fn given_missing_segment_files_when_the_directory_sync_fails_should_retry_before_accounting()
{
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("partition");
    let moved = root.path().join("moved");
    std::fs::create_dir(&directory).unwrap();
    let mut partition = partition_with_sealed_run(2);
    attach_retention_files(&mut partition, &directory).await;
    std::fs::remove_file(directory.join("00000000000000000000.log")).unwrap();
    std::fs::remove_file(directory.join("00000000000000000000.index")).unwrap();
    std::fs::rename(&directory, &moved).unwrap();

    let through = 2 * MESSAGES_PER_SEGMENT - 1;
    let blocked = partition.remove_sealed_segments_up_to(through).await;
    assert_eq!((blocked.segments, blocked.messages), (0, 0));
    assert!(blocked.invalidates_transfer);
    assert_eq!(
        partition.log.segments()[0].start_offset,
        MESSAGES_PER_SEGMENT,
        "later segments must wait for the log directory barrier"
    );
    assert_eq!(
        partition.stats.size_bytes_inconsistent(),
        2 * BYTES_PER_SEGMENT
    );

    std::fs::rename(&moved, &directory).unwrap();
    let retried = partition.remove_sealed_segments_up_to(through).await;
    assert_eq!(
        (retried.segments, retried.messages),
        (2, 2 * MESSAGES_PER_SEGMENT)
    );
    assert!(
        retried.invalidates_transfer,
        "the later segment retires now"
    );
    assert_eq!(partition.stats.size_bytes_inconsistent(), 0);
}

#[compio::test]
async fn given_writable_segment_files_when_retention_runs_should_unlink_and_account() {
    let directory = tempfile::tempdir().unwrap();
    let log_path = directory.path().join("00000000000000000000.log");
    let index_path = directory.path().join("00000000000000000000.index");
    let mut partition = partition_with_sealed_run(1);
    attach_retention_files(&mut partition, directory.path()).await;
    let removed = partition
        .remove_sealed_segments_up_to(MESSAGES_PER_SEGMENT - 1)
        .await;
    assert_eq!(
        (removed.segments, removed.messages),
        (1, MESSAGES_PER_SEGMENT)
    );
    assert_eq!(partition.stats.size_bytes_inconsistent(), 0);
    assert!(!log_path.exists());
    assert!(!index_path.exists());
}

#[compio::test]
async fn given_retention_cancelled_before_trim_when_retried_should_make_trim_durable_before_unlink()
{
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = std::path::PathBuf::from(config.get_partition_path(1, 1, 0));
    let first_end = partition.log.segments()[0].end_offset;
    partition.io_notifier.borrow_mut().take();

    {
        let mut retention = std::pin::pin!(partition.remove_sealed_segments_up_to(first_end));
        assert!(futures::poll!(retention.as_mut()).is_pending());
    }
    assert_eq!(partition.chain_trim_point(), None);
    assert!(directory.join("00000000000000000000.log").exists());
    assert_eq!(
        partition.maintenance.removing.as_ref().unwrap().trim,
        Some(first_end)
    );

    let removed = Box::pin(partition.remove_sealed_segments_up_to(first_end)).await;
    assert_eq!((removed.segments, removed.messages), (1, first_end + 1));
    assert_eq!(partition.chain_trim_point(), Some(first_end));
    assert_eq!(
        chain_records(&directory).await.last(),
        Some(&ChainRecord::TrimPoint(first_end))
    );
    assert!(!directory.join("00000000000000000000.log").exists());
    drop(partition);
    let recovered = Box::pin(reboot(&config)).await;
    assert_eq!(recovered.log.segments()[0].start_offset, first_end + 1);
}

#[compio::test]
async fn given_durable_trim_without_acceptance_when_retention_retries_should_overwrite_the_same_record()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = std::path::PathBuf::from(config.get_partition_path(1, 1, 0));
    let first_end = partition.log.segments()[0].end_offset;
    partition.io_notifier.borrow_mut().take();
    let job = partition.capture_segment_removal().unwrap();
    job.trim
        .as_ref()
        .unwrap()
        .execute(&partition.storage())
        .await
        .unwrap();
    drop(job);
    let before = chain_records(&directory).await;
    assert_eq!(before.last(), Some(&ChainRecord::TrimPoint(first_end)));
    assert_eq!(partition.chain_trim_point(), None);
    assert_eq!(
        partition.retention_io_continuation(),
        crate::PartitionIoContinuation::Retention,
        "a durable but unaccepted trim still needs the retirement continuation"
    );

    let removed = Box::pin(partition.remove_sealed_segments_up_to(first_end)).await;
    assert_eq!(removed.segments, 1);
    assert!(removed.invalidates_transfer);
    assert_eq!(chain_records(&directory).await, before);
    assert_eq!(partition.chain_trim_point(), Some(first_end));
    drop(partition);
    assert_eq!(
        Box::pin(reboot(&config)).await.log.segments()[0].start_offset,
        first_end + 1
    );
}

#[compio::test]
async fn given_retention_cancelled_after_unlink_when_history_writes_resume_should_preserve_the_trim()
 {
    #[derive(Clone, Copy)]
    enum FirstWrite {
        Rotate,
        FlushThenRotate,
        Commit,
    }
    for first_write in [
        FirstWrite::Rotate,
        FirstWrite::FlushThenRotate,
        FirstWrite::Commit,
    ] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
        let directory = std::path::PathBuf::from(config.get_partition_path(1, 1, 0));
        partition.io_notifier.borrow_mut().take();
        let first_end = partition.log.segments()[0].end_offset;
        assert_eq!(
            partition
                .remove_sealed_segments_up_to(first_end)
                .await
                .segments,
            1
        );
        let second = partition.log.segments()[0].clone();
        let log = directory.join(format!("{:020}.log", second.start_offset));
        {
            let job = partition.capture_segment_removal().unwrap();
            let storage = partition.storage();
            let mut execution = Box::pin(job.execute(&storage));
            compio::time::timeout(Duration::from_secs(30), async {
                loop {
                    // Even a completed job can be dropped without accepting its result.
                    let finished = futures::poll!(&mut execution).is_ready();
                    if !log.exists() || finished {
                        break;
                    }
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("cleanup must reach unlink before the timeout");
            assert!(
                !log.exists(),
                "cancel after unlink, before accepting cleanup"
            );
        }
        assert_eq!(partition.chain_trim_point(), Some(first_end));
        assert_eq!(
            chain_records(&directory).await.last(),
            Some(&ChainRecord::TrimPoint(second.end_offset))
        );

        if matches!(first_write, FirstWrite::FlushThenRotate) {
            assert!(
                Box::pin(partition.flush_committed_messages(&config))
                    .await
                    .unwrap()
            );
            assert_eq!(partition.chain_trim_point(), Some(second.end_offset));
        }
        if matches!(first_write, FirstWrite::Commit) {
            for (op, record) in (RECEIVER_OPS + 1..).zip(segment_records(BATCHES_PER_SEGMENT)) {
                Box::pin(journal_send_record(&mut partition, op, &record)).await;
                partition.consensus.advance_commit_max(op);
                Box::pin(partition.commit_journal(&config)).await;
                assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
                assert_eq!(partition.consensus.commit_min(), op);
            }
            assert!(partition.log.active_segment().start_offset > second.end_offset + 1);
        } else {
            Box::pin(partition.rotate_segment(&config)).await.unwrap();
        }
        let records = chain_records(&directory).await;
        assert!(records.contains(&ChainRecord::TrimPoint(second.end_offset)));
        assert_eq!(partition.chain_trim_point(), Some(second.end_offset));
        drop(partition);
        assert_eq!(
            Box::pin(reboot(&config)).await.log.segments()[0].start_offset,
            second.end_offset + 1
        );
    }
}

#[cfg(unix)]
#[compio::test]
async fn given_the_only_message_retired_when_index_cleanup_retries_should_refuse_its_consumer_offset()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(
        &mut partition,
        &config,
        &[origin_batch(0, 1)],
    ))
    .await;
    partition.io_notifier.borrow_mut().take();
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    let index = std::path::PathBuf::from(config.get_partition_path(1, 1, 0))
        .join("00000000000000000000.index");
    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();
    assert_eq!(
        partition.store_offset_range_error(ConsumerKind::Consumer, 0),
        None
    );

    let blocked = partition.remove_sealed_segments_up_to(0).await;
    assert_eq!((blocked.segments, blocked.messages), (0, 0));
    assert!(blocked.invalidates_transfer);
    assert_eq!(partition.stats.messages_count_inconsistent(), 1);
    for kind in [ConsumerKind::Consumer, ConsumerKind::ConsumerGroup] {
        assert_eq!(
            partition.store_offset_range_error(kind, 0),
            Some(IggyError::InvalidOffset(0))
        );
    }
    assert_eq!(
        partition.store_offset_range_error(ConsumerKind::ExternalGroup, 0),
        None
    );

    std::fs::remove_dir(&index).unwrap();
    let deadline = partition.retention_retry_deadline().unwrap();
    let clock = partition.consensus.tick_clock();
    while clock.now() < deadline {
        clock.advance();
    }
    assert_eq!(
        partition.remove_sealed_segments_up_to(0).await,
        SegmentRemoval {
            segments: 1,
            messages: 1,
            ..SegmentRemoval::default()
        }
    );
    assert_eq!(partition.stats.messages_count_inconsistent(), 0);
    assert_eq!(
        partition.store_offset_range_error(ConsumerKind::Consumer, 0),
        Some(IggyError::InvalidOffset(0))
    );
}

#[test]
fn leading_expired_end_skips_active_and_returns_last_expired() {
    let segments = vec![
        segment(9, 1, 100, true),
        segment(19, 2, 100, true),
        segment(29, 3, 100, true),
        segment(39, 0, 100, false), // active: never considered
    ];
    assert_eq!(
        leading_expired_end(&segments, IggyTimestamp::now(), one_second()),
        Some(29)
    );
}

#[test]
fn leading_expired_end_stops_at_first_unexpired() {
    let now = IggyTimestamp::now();
    let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_hours(1)));
    let segments = vec![
        segment(9, 1, 100, true),                // expired
        segment(19, now.as_micros(), 100, true), // recent: not expired, stops run
        segment(29, 1, 100, true),
        segment(39, 0, 100, false),
    ];
    assert_eq!(leading_expired_end(&segments, now, expiry), Some(9));
}

#[test]
fn leading_expired_end_none_for_never_expire() {
    let segments = vec![segment(9, 1, 100, true), segment(19, 0, 100, false)];
    assert_eq!(
        leading_expired_end(&segments, IggyTimestamp::now(), IggyExpiry::NeverExpire),
        None
    );
}

#[test]
fn leading_expired_end_none_for_lone_active_segment() {
    let segments = vec![segment(9, 1, 100, false)];
    assert_eq!(
        leading_expired_end(&segments, IggyTimestamp::now(), one_second()),
        None
    );
}

#[test]
fn leading_oversized_end_trims_oldest_until_under_budget() {
    // 3 x 100 = 300 SEALED resident, the active segment's bytes excluded.
    // Budget 250: drop seg0 (200 <= 250, stop). up_to = seg0.end_offset.
    let segments = vec![
        segment(9, 1, 100, true),
        segment(19, 2, 100, true),
        segment(29, 3, 100, true),
        segment(39, 0, 100, false),
    ];
    assert_eq!(leading_oversized_end(&segments, 250), Some(9));
}

#[test]
fn leading_oversized_end_none_when_under_budget() {
    let segments = vec![segment(9, 1, 100, true), segment(19, 0, 100, false)];
    assert_eq!(leading_oversized_end(&segments, 10_000), None);
}

#[test]
fn leading_oversized_end_never_drops_active_segment() {
    let segments = vec![segment(9, 1, 1_000, false)];
    assert_eq!(leading_oversized_end(&segments, 10), None);
}

#[test]
fn leading_oversized_end_retains_an_overshot_sealed_segment_at_the_floored_budget() {
    // The shape admission accepts at the floor: max_topic_size == one
    // segment. The sealed segment overshot, and the active one holds far
    // more than the budget. Counting the active segment, or dividing the
    // cap without a floor, deletes the only history this partition has.
    let segments = vec![
        segment(9, 1, SEALED_SIZE, true),
        segment(19, 0, SEGMENT_SIZE * 5, false),
    ];
    assert_eq!(leading_oversized_end(&segments, FLOORED_BUDGET), None);
    // The same segments against the UNFLOORED share, which is what a cap of
    // one segment divides into. It is under what a sealed segment reaches,
    // so the history goes -- which is why the budget carries a floor.
    assert_eq!(leading_oversized_end(&segments, SEGMENT_SIZE), Some(9));
}

#[test]
fn leading_oversized_end_still_drops_the_oldest_once_two_sealed_segments_exceed_the_budget() {
    // Same budget, one sealed segment more: the cap is real, not disabled.
    let segments = vec![
        segment(9, 1, SEALED_SIZE, true),
        segment(19, 2, SEALED_SIZE, true),
        segment(29, 0, SEGMENT_SIZE * 5, false),
    ];
    assert_eq!(
        leading_oversized_end(&segments, FLOORED_BUDGET),
        Some(9),
        "the oldest sealed segment goes, the newest one stays"
    );
}

#[test]
fn nth_oldest_sealed_end_resolves_count_to_offset() {
    let segments = vec![
        segment(9, 1, 100, true),
        segment(19, 2, 100, true),
        segment(29, 3, 100, true),
        segment(39, 0, 100, false), // active: excluded
    ];
    assert_eq!(nth_oldest_sealed_end(&segments, 1), Some(9));
    assert_eq!(nth_oldest_sealed_end(&segments, 2), Some(19));
    // More than available sealed: clamps to the last sealed segment.
    assert_eq!(nth_oldest_sealed_end(&segments, 10), Some(29));
    assert_eq!(nth_oldest_sealed_end(&segments, 0), None);
}

#[test]
fn nth_oldest_sealed_end_stops_at_first_unsealed() {
    let segments = vec![
        segment(9, 1, 100, true),
        segment(19, 2, 100, false), // unsealed mid-run stops the count
        segment(29, 3, 100, true),
        segment(39, 0, 100, false),
    ];
    assert_eq!(nth_oldest_sealed_end(&segments, 5), Some(9));
}

#[test]
fn nth_oldest_sealed_end_none_for_lone_active_segment() {
    let segments = vec![segment(9, 1, 100, false)];
    assert_eq!(nth_oldest_sealed_end(&segments, 1), None);
}

#[compio::test]
async fn given_an_unreplicated_auto_commit_when_cleaning_should_keep_the_expired_segment() {
    let mut partition = partition_with_sealed_run(1);
    let end = partition.log.segments()[0].end_offset;
    seed_consumer_offset(&partition, CONSUMER_ID, 0);
    let consumer = PollingConsumer::Consumer(CONSUMER_ID as usize, 0);
    let poll = super::poll_read_result(&partition, consumer, true, Some(end));
    let replication = partition.complete_poll(poll).unwrap().replication.unwrap();
    assert_eq!(partition.get_consumer_offset(consumer), Some(end));

    let now = IggyTimestamp::now();
    let removal = partition
        .clean_expired_segments(now, one_second(), None)
        .await;
    assert_eq!(removal.segments, 0);

    partition.replicate_poll_completion(replication).await;
    super::commit_log(&mut partition).await;
    assert_eq!(
        partition.committed_offset(ConsumerKind::Consumer, CONSUMER_ID),
        Some(end)
    );
    let removal = partition
        .clean_expired_segments(now, one_second(), None)
        .await;
    assert_eq!(removal.segments, 1);
}

#[compio::test]
async fn removal_spends_the_per_pass_budget_and_resumes_on_the_next_pass() {
    let budget = u64::try_from(SEGMENT_REMOVAL_BUDGET_PER_PASS).expect("budget fits a u64");
    let sealed_count = budget + 3;
    let mut partition = partition_with_sealed_run(sealed_count);
    // The whole run qualifies: every sealed segment ends at or below
    // `up_to`, and a partition nobody has committed against has no barrier.
    let up_to = sealed_count * MESSAGES_PER_SEGMENT - 1;
    let segments_len = |partition: &IggyPartition<IggyMessageBus>| {
        u64::try_from(partition.log.segments().len()).expect("log fits a u64")
    };

    let removal = partition.remove_sealed_segments_up_to(up_to).await;
    assert_eq!(removal.segments, budget, "one pass stops at the budget");
    assert_eq!(removal.messages, budget * MESSAGES_PER_SEGMENT);
    assert!(
        removal.budget_spent,
        "a pass that stopped on the budget must ask to be re-staged"
    );
    assert_eq!(segments_len(&partition), sealed_count + 1 - budget);
    assert_eq!(
        partition.log.segments()[0].start_offset,
        budget * MESSAGES_PER_SEGMENT,
        "the surviving run starts where the budget stopped"
    );

    let remainder = sealed_count - budget;
    let removal = partition.remove_sealed_segments_up_to(up_to).await;
    assert_eq!(
        removal.segments, remainder,
        "a later pass finishes the run it was handed"
    );
    assert_eq!(removal.messages, remainder * MESSAGES_PER_SEGMENT);
    assert!(
        !removal.budget_spent,
        "a pass that drained the run must not re-stage"
    );
    assert_eq!(
        segments_len(&partition),
        1,
        "only the active segment survives"
    );

    let stats = &partition.stats;
    assert_eq!(stats.segments_count_inconsistent(), 1);
    assert_eq!(stats.messages_count_inconsistent(), 0);
    assert_eq!(stats.size_bytes_inconsistent(), 0);
    assert_eq!(
        partition.remove_sealed_segments_up_to(up_to).await,
        SegmentRemoval::default(),
        "a converged partition removes nothing"
    );

    // A run that ends exactly on the budget is finished by the pass that
    // spends it; re-staging would hand the pump a no-op frame.
    let mut exact = partition_with_sealed_run(budget);
    let removal = exact
        .remove_sealed_segments_up_to(budget * MESSAGES_PER_SEGMENT - 1)
        .await;
    assert_eq!(removal.segments, budget, "the whole run goes in one pass");
    assert!(
        !removal.budget_spent,
        "a run that ends on the budget has nothing left to re-stage"
    );
    assert_eq!(segments_len(&exact), 1, "only the active segment survives");
}

#[compio::test]
async fn given_a_deferred_trim_when_sealing_should_discard_the_removal() {
    let mut partition = partition_with_sealed_run(2);
    partition.register_builtin_state_machines().unwrap();
    let target = MigrationSealTarget {
        operation_id: 17,
        namespace: partition.consensus().group(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus().configuration_epoch(),
    };
    let through = MESSAGES_PER_SEGMENT - 1;
    partition.maintenance.retention = Some(through);
    assert_eq!(
        partition.ready_retention_continuation(),
        Some(crate::PartitionIoContinuation::Retention)
    );
    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .unwrap();
    partition.on_request(seal, None).await;
    partition.consensus().advance_commit_max(1);
    partition.commit_journal(&super::repair_config()).await;
    assert!(partition.migration_seal().is_some());
    assert_eq!(partition.ready_retention_continuation(), None);
    assert_eq!(partition.maintenance.retention, None);
    assert_eq!(partition.log.segments().len(), 3);
}

#[compio::test]
async fn given_two_matching_replicas_when_only_one_trims_should_refuse_the_missing_prefix() {
    let mut copies = (0..2)
        .map(|_| partition_with_sealed_run(2))
        .collect::<Vec<_>>();
    for copy in &copies {
        assert_eq!(
            (copy.migration_start_offset(), copy.migration_end_offset()),
            (0, 20)
        );
    }
    let removal = copies[1]
        .clean_expired_segments(
            IggyTimestamp::now(),
            IggyExpiry::NeverExpire,
            Some(BYTES_PER_SEGMENT),
        )
        .await;
    assert_eq!(removal.segments, 1);
    for copy in &mut copies {
        let _removal = copy
            .clean_expired_segments(IggyTimestamp::now(), IggyExpiry::NeverExpire, None)
            .await;
    }
    assert_eq!(copies[0].migration_coverage(0), Some(0));
    assert_eq!(copies[1].migration_coverage(0), None);
    for copy in &copies {
        assert_eq!(copy.migration_coverage(10), Some(10));
        assert_eq!(copy.migration_end_offset(), 20);
        assert_eq!(copy.migration_coverage(21), None);
    }
}

#[compio::test]
async fn given_three_voters_trimmed_the_same_prefix_when_covering_should_pass_at_the_committed_minimum_floor()
 {
    let mut copies = (0..3)
        .map(|_| partition_with_sealed_run(2))
        .collect::<Vec<_>>();
    for copy in &mut copies {
        copy.offset.store(19, std::sync::atomic::Ordering::Release);
        copy.dirty_offset
            .store(19, std::sync::atomic::Ordering::Relaxed);
        copy.set_offset_space_used(true);
        assert_eq!(
            (copy.migration_start_offset(), copy.migration_end_offset()),
            (0, 20)
        );
    }
    // Retention trims the same leading segment on every voter, so each reports
    // the same first retained offset.
    for copy in &mut copies {
        let removal = copy
            .clean_expired_segments(
                IggyTimestamp::now(),
                IggyExpiry::NeverExpire,
                Some(BYTES_PER_SEGMENT),
            )
            .await;
        assert_eq!(removal.segments, 1);
    }
    // The committed floor is the lowest start every voter reports, which they
    // all share. Coverage passes there, so the migration proceeds, while the
    // unraised floor of 0 or any offset below the common start is still
    // refused, as it is for a source only one voter trimmed.
    let common_start = 10;
    for copy in &copies {
        assert_eq!(copy.migration_start_offset(), common_start);
        assert_eq!(copy.migration_coverage(common_start), Some(common_start));
        assert_eq!(copy.migration_coverage(common_start - 1), None);
        assert_eq!(copy.migration_coverage(0), None);
    }
}

#[compio::test]
async fn given_a_voter_whose_first_segment_can_still_move_when_reading_its_retention_start_should_report_none()
 {
    let mut partition = partition_with_sealed_run(2);
    partition.offset.store(
        2 * MESSAGES_PER_SEGMENT - 1,
        std::sync::atomic::Ordering::Release,
    );
    partition.dirty_offset.store(
        2 * MESSAGES_PER_SEGMENT - 1,
        std::sync::atomic::Ordering::Relaxed,
    );
    partition.set_offset_space_used(true);
    let removal = partition
        .clean_expired_segments(
            IggyTimestamp::now(),
            IggyExpiry::NeverExpire,
            Some(BYTES_PER_SEGMENT),
        )
        .await;
    assert_eq!(removal.segments, 1);
    assert_eq!(
        partition.reportable_retention_start(),
        Some(MESSAGES_PER_SEGMENT)
    );

    partition.maintenance.retention = Some(2 * MESSAGES_PER_SEGMENT - 1);
    assert_eq!(
        partition.reportable_retention_start(),
        None,
        "the I/O lane has not finished a removal"
    );
    partition.maintenance.retention = None;

    partition.materialization_missing = true;
    assert_eq!(
        partition.reportable_retention_start(),
        None,
        "only a state transfer restores the history"
    );
    partition.materialization_missing = false;
    assert_eq!(
        partition.reportable_retention_start(),
        Some(MESSAGES_PER_SEGMENT)
    );
}
