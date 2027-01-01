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

#![expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]

use super::*;
#[cfg(feature = "simulator")]
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::{Command, Operation};
use journal::DurableAppend;
use journal::partition_journal::{
    PARTITION_WAL_CAPACITY_MAX, PARTITION_WAL_CAPACITY_MIN, PREPARE_BYTES_MAX, record_length,
};
use server_common::disk_io::{DataFile, DiskIo, direct_test_supported};
use server_common::sharding::IggyNamespace;
use server_common::{Message, iobuf::Owned};
use tempfile::tempdir;

#[compio::test]
async fn given_a_cached_segment_without_a_wal_when_opening_direct_should_report_a_new_frontier() {
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let path = partition.path().join("00000000000000000000.log");
    std::fs::write(&path, b"cached").unwrap();
    let segment = DataFile::open(&path, DiskIo::Buffered).await.unwrap();
    assert!(segment.cached_pages().unwrap() > 0);
    drop(segment);
    let directory = partition.path().join("prepares-7");
    for existing in [false, true] {
        let (writer, _) = PartitionPersistence::open_with_storage(
            &directory,
            42,
            7,
            crate::WalStorage::new(DiskIo::Direct),
        )
        .await
        .unwrap();
        assert_eq!(writer.recovered_frontier(), existing);
    }
}

#[compio::test]
async fn given_cached_partition_logs_when_switching_to_direct_should_recover_then_evict_both() {
    let partition = tempdir().unwrap();
    if !direct_test_supported(partition.path()).await {
        return;
    }
    let directory = partition.path().join("prepares-7");
    let (writer, _) = PartitionPersistence::open(&directory, 42, 7).await.unwrap();
    let first = prepare(1, 0);
    let second = command(2, first.header().checksum);
    write(&writer, &[(&first, false), (&second, false)]).await;
    drop(writer);

    let paths = [
        directory.join("prepares-0.wal"),
        directory
            .join(STATE_MACHINE_LOG_DIRECTORY)
            .join("prepares-0.wal"),
    ];
    let commands = DataFile::open(&paths[1], DiskIo::Buffered).await.unwrap();
    assert!(commands.cached_pages().unwrap() > 0);
    drop(commands);
    let (writer, recovered) = PartitionPersistence::open_with_storage(
        &directory,
        42,
        7,
        crate::WalStorage::new(DiskIo::Direct),
    )
    .await
    .unwrap();
    assert_eq!(ops(&recovered), [1, 2]);
    assert_eq!(recovered[0].as_slice(), first.as_slice());
    assert_eq!(recovered[1].as_slice(), second.as_slice());
    let third = prepare(3, second.header().checksum);
    let fourth = command(4, third.header().checksum);
    write(&writer, &[(&third, true), (&fourth, true)]).await;
    writer.drain().await.unwrap();
    for path in paths {
        let file = DataFile::open(&path, DiskIo::Direct).await.unwrap();
        assert_eq!(file.cached_pages().unwrap(), 0, "{}", path.display());
    }
    drop(writer);
    let (_, recovered) = PartitionPersistence::open(&directory, 42, 7).await.unwrap();
    assert_eq!(ops(&recovered), [1, 2, 3, 4]);
}

#[compio::test]
async fn given_a_queued_write_when_the_owner_clock_reaches_the_deadline_should_time_out_the_drain()
{
    let partition = tempdir().unwrap();
    let (writer, _) = PartitionPersistence::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    writer.append(prepare(1, 0).into_frozen(), true).unwrap();
    assert!(writer.start());
    let started = Instant::now();
    let drain = writer.begin_drain(started);
    let deadline = started + PERSISTENCE_DRAIN_TIMEOUT;
    assert!(
        !writer
            .observe_drain(
                &drain,
                deadline.checked_sub(Duration::from_nanos(1)).unwrap()
            )
            .unwrap()
    );
    assert_eq!(
        writer.observe_drain(&drain, deadline).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    Rc::clone(&writer).run().await;
    assert!(writer.observe_drain(&drain, deadline).unwrap());
}

#[compio::test]
async fn completion_is_generation_scoped_and_buffered_work_does_not_ack_durability() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    let notifications = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&notifications);
    persistence.set_notifier(Rc::new(move |completion| {
        captured.borrow_mut().push(completion);
    }));
    let first = prepare(1, 0);
    persistence
        .append(first.clone().into_frozen(), false)
        .unwrap();
    assert!(!persistence.is_durable(first.header()));
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(notifications.borrow().is_empty());
    let next = prepare(2, first.header().checksum);
    persistence
        .append(next.clone().into_frozen(), true)
        .unwrap();
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(persistence.is_durable(first.header()));
    assert!(persistence.is_durable(next.header()));
    let completion = notifications.borrow()[0];
    assert!(persistence.accepts_completion(completion));
    persistence.truncate_from(2);
    assert!(!persistence.accepts_completion(completion));
    assert!(!persistence.is_durable(next.header()));
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    persistence.drain().await.unwrap();
    assert!(persistence.is_durable(first.header()));
}

#[compio::test]
async fn truncating_beyond_the_head_does_not_create_an_operation_gap() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    persistence.truncate_from(8);
    assert_eq!(persistence.head(), 0);
    let first = prepare(1, 0);
    persistence.append(first.into_frozen(), true).unwrap();
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.head(), 1);
    assert!(persistence.failure().is_none());
}

/// A cut queued before the writer runs keeps an earlier queued cut, because
/// the queued replacement of the earlier cut's op extends only the shorter log.
#[compio::test]
async fn given_a_queued_truncation_when_a_later_op_is_truncated_should_keep_the_earlier_cut() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    write(&persistence, &[(&first, true), (&second, true)]).await;

    let replaced = replacement(prepare(2, first.header().checksum));
    let third = prepare(3, replaced.header().checksum);
    persistence.truncate_from(2);
    persistence
        .append(replaced.clone().into_frozen(), true)
        .unwrap();
    persistence.append(third.into_frozen(), true).unwrap();
    persistence.truncate_from(3);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(
        persistence.failure().is_none(),
        "{:?}",
        persistence.failure()
    );
    drop(persistence);

    let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert_eq!(ops(&prepares), [1, 2]);
    assert_eq!(persistence.checksum(2), Some(replaced.header().checksum));
}

/// A cut queued before the writer runs keeps a queued reset below it, because
/// the queued appends below the cut extend the reset log.
#[compio::test]
async fn given_a_queued_reset_when_a_later_op_is_truncated_should_keep_the_reset() {
    const BASE: u64 = 5;
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    let first = prepare(1, 0);
    write(&persistence, &[(&first, true)]).await;

    let anchor = prepare(BASE, 0).header().checksum;
    let kept = prepare(BASE + 1, anchor);
    let cut = prepare(BASE + 2, kept.header().checksum);
    persistence.reset(BASE, Some(anchor));
    persistence
        .append(kept.clone().into_frozen(), true)
        .unwrap();
    persistence.append(cut.into_frozen(), true).unwrap();
    persistence.truncate_from(BASE + 2);
    assert!(persistence.checkpoint_pending());
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(
        persistence.failure().is_none(),
        "{:?}",
        persistence.failure()
    );
    drop(persistence);

    let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert_eq!(ops(&prepares), [BASE + 1]);
    assert_eq!(persistence.checksum(BASE + 1), Some(kept.header().checksum));
}

#[compio::test]
async fn given_a_queued_reset_to_an_earlier_op_when_truncating_should_allow_new_checkpoints() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    persistence.reset(3, Some(third.header().checksum));
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 3);

    persistence.reset(1, Some(first.header().checksum));
    persistence.append(second.into_frozen(), true).unwrap();
    persistence.append(third.into_frozen(), true).unwrap();
    persistence.truncate_from(3);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 1);
    assert!(!persistence.checkpoint_pending());

    persistence.checkpoint(2);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 2);
}

#[compio::test]
async fn checkpoint_tracks_only_dirty_files_and_preserves_committed_barriers_on_truncation() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    persistence.mark_segment_dirty(0);
    persistence.mark_segment_dirty(0);
    persistence.mark_offset_dirty(0, 7, true);
    persistence.mark_offset_dirty(0, 7, false);
    persistence.mark_offset_dirty(1, 9, true);
    let (segments, offsets, directories) = persistence.take_dirty_files();
    assert_eq!(segments.into_iter().collect::<Vec<_>>(), vec![0]);
    assert!(offsets[0].is_empty());
    assert!(offsets[1].contains(&9));
    assert_eq!(directories, [true; ConsumerKind::COUNT]);
    let (segments, offsets, directories) = persistence.take_dirty_files();
    assert!(segments.is_empty());
    assert!(offsets.iter().all(BTreeSet::is_empty));
    assert_eq!(directories, [false; ConsumerKind::COUNT]);
    let first = prepare(1, 0);
    let checkpoint_header = *first.header();
    let second = prepare(2, first.header().checksum);
    persistence.append(first.into_frozen(), true).unwrap();
    persistence.append(second.into_frozen(), true).unwrap();
    persistence.checkpoint(1);
    persistence.truncate_from(2);
    assert!(persistence.checkpoint_pending());
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(persistence.failure().is_none());
    assert_eq!(persistence.checkpoint_op(), 1);
    assert!(persistence.is_durable(&checkpoint_header));
    assert!(!persistence.checkpoint_pending());
}

#[compio::test]
async fn dropping_an_unpolled_writer_releases_drain_waiters() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    persistence
        .append(prepare(1, 0).into_frozen(), true)
        .unwrap();
    assert!(persistence.start());
    drop(Rc::clone(&persistence).run());
    assert!(!persistence.running.get());
    assert!(persistence.journal.borrow().is_some());
    assert_eq!(
        persistence.drain().await.unwrap_err().kind(),
        io::ErrorKind::Interrupted
    );
}

#[compio::test]
async fn replacement_waits_for_the_retired_writer_and_rejects_a_live_owner() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let next_incarnation = directory.path().join("prepares-8");
    let (old, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    assert!(
        PartitionPersistence::open(&wal_directory, 42, 7)
            .await
            .is_err()
    );
    assert!(
        PartitionPersistence::open(&next_incarnation, 42, 8)
            .await
            .is_err()
    );
    old.append(prepare(1, 0).into_frozen(), true).unwrap();
    assert!(old.start());
    old.retire();
    let mut replacement = Box::pin(PartitionPersistence::open(&next_incarnation, 42, 8));
    assert!(futures::poll!(&mut replacement).is_pending());
    Rc::clone(&old).run().await;
    let (replacement, _) = replacement.await.unwrap();
    assert_eq!(replacement.head(), 0);
    assert!(replacement.failure().is_none());
}

#[compio::test]
async fn replacement_waiting_on_a_cancelled_writer_preserves_the_restart_fence() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let next_incarnation = directory.path().join("prepares-8");
    let (old, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    old.append(prepare(1, 0).into_frozen(), true).unwrap();
    assert!(old.start());
    let mut writer = Box::pin(Rc::clone(&old).run());
    assert!(futures::poll!(&mut writer).is_pending());
    old.retire();
    let mut replacement = Box::pin(PartitionPersistence::open(&next_incarnation, 42, 8));
    assert!(futures::poll!(&mut replacement).is_pending());

    drop(writer);

    assert_eq!(old.failure().unwrap().kind(), io::ErrorKind::Interrupted);
    assert!(
        replacement.await.is_err(),
        "cancellation must fence an already-waiting replacement"
    );
    drop(old);
    assert!(
        PartitionPersistence::open(&next_incarnation, 42, 8)
            .await
            .is_err_and(|error| error.to_string().contains("requires process restart")),
        "dropping the last owner must preserve the restart fence"
    );
}

#[compio::test]
async fn dirty_file_count_requests_a_checkpoint_below_the_byte_threshold() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    for consumer_id in 0..u32::try_from(CHECKPOINT_DIRTY_FILES_MAX).unwrap() {
        persistence.mark_offset_dirty(0, consumer_id, true);
    }
    assert!(persistence.needs_checkpoint());
    assert_eq!(persistence.disk_bytes.get(), 0);
}

#[compio::test]
async fn given_queued_appends_when_checkpointing_should_skip_the_suffix_after_the_last_barrier() {
    let first = prepare(1, 0);
    let parent = first.header().checksum;
    for (second, durable) in [
        (prepare(2, parent), false),
        (prepare(2, parent), true),
        (command(2, parent), false),
    ] {
        let directory = tempdir().unwrap();
        let wal = directory.path().join("prepares-7");
        let (writer, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
        let third = prepare(3, second.header().checksum);
        let explicit_sync = !durable && second.header().operation != Operation::StateMachineCommand;
        writer.append(first.clone().into_frozen(), false).unwrap();
        writer.append(second.into_frozen(), durable).unwrap();
        if explicit_sync {
            writer.sync();
        }
        writer.append(third.into_frozen(), false).unwrap();
        let observed = Rc::downgrade(&writer);
        let barrier = FileSyncBarrier::from_future("index", async move {
            let writer = observed.upgrade().unwrap();
            assert_eq!(writer.durable_op(), 2, "the earlier sync must run first");
            assert_eq!(writer.written_op(), 2, "op 3 belongs in the new WAL");
            assert!(writer.take_metrics().queued_bytes > 0);
            Ok(())
        });
        writer.checkpoint_files(1, Vec::new(), Vec::new(), vec![barrier]);
        writer.sync();
        assert!(writer.start());
        Rc::clone(&writer).run().await;
        assert!(writer.is_durable_through(3));
        drop(writer);

        let (reopened, recovered) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
        assert_eq!(reopened.checkpoint_op(), 1);
        assert_eq!(ops(&recovered), [1, 2, 3]);
    }
}

#[compio::test]
async fn given_an_older_checkpoint_when_it_finishes_should_still_request_the_activation_barrier() {
    let directory = tempdir().unwrap();
    let (persistence, _) = PartitionPersistence::open(&directory.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    persistence.append(first.into_frozen(), false).unwrap();
    persistence.append(second.into_frozen(), false).unwrap();
    persistence.request_checkpoint_through(2);
    persistence.checkpoint(1);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 1);
    assert!(persistence.needs_checkpoint());
    persistence.checkpoint(2);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 2);
    assert!(!persistence.needs_checkpoint());
}

#[compio::test]
async fn run_ahead_stops_at_the_backlog_bound_and_while_a_checkpoint_is_due() {
    let directory = tempdir().unwrap();
    let wal_directory = directory.path().join("prepares-7");
    let (persistence, _) = PartitionPersistence::open(&wal_directory, 42, 7)
        .await
        .unwrap();
    let record_bytes = u64::try_from(
        journal::partition_journal::record_length(size_of::<PrepareHeader>()).unwrap(),
    )
    .unwrap();
    let mut head = 0;
    let mut parent = 0;
    while persistence.can_run_ahead() {
        head += 1;
        let next = prepare(head, parent);
        parent = next.header().checksum;
        persistence.append(next.into_frozen(), false).unwrap();
    }
    assert_eq!(head, RUN_AHEAD_BYTES_MAX.div_ceil(record_bytes));

    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(persistence.can_run_ahead());

    persistence.request_checkpoint();
    assert!(
        !persistence.can_run_ahead(),
        "a due checkpoint must wait for the writer to reach commit_min"
    );

    persistence.checkpoint(head);
    let bound_ops = head;
    for _ in 0..bound_ops {
        head += 1;
        let next = prepare(head, parent);
        parent = next.header().checksum;
        persistence.append(next.into_frozen(), false).unwrap();
    }
    assert!(
        persistence.can_run_ahead(),
        "a pending checkpoint must leave the backlog to admission"
    );
}

#[cfg(feature = "simulator")]
struct CommitClock(Cell<Instant>);

#[cfg(feature = "simulator")]
impl crate::ReadRuntime for CommitClock {
    fn now(&self) -> Instant {
        self.0.get()
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'_, ()> {
        async move { self.0.set(self.now() + duration) }.boxed_local()
    }

    fn spawn(&self, future: LocalBoxFuture<'static, ()>) {
        compio::runtime::spawn(future).detach();
    }
}

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_a_group_delay_when_arrivals_accelerate_should_wait_on_the_owner_clock() {
    const DELAY: Duration = Duration::from_millis(5);
    let partition = tempdir().unwrap();
    let (writer, _) = PartitionPersistence::open(&partition.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    let start = Instant::now();
    let clock = Rc::new(CommitClock(Cell::new(start)));
    writer.set_group_commit_runtime(clock.clone());
    writer.set_group_commit_delay(DELAY);
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    writer.append(first.into_frozen(), true).unwrap();
    clock.0.set(start + DELAY * 2);
    writer.append(second.into_frozen(), true).unwrap();
    assert!(writer.start());
    Rc::clone(&writer).run().await;
    assert_eq!(writer.take_metrics().group_commit_waits, 0);
    writer.append(third.into_frozen(), true).unwrap();
    assert!(writer.start());
    Rc::clone(&writer).run().await;
    assert!(writer.is_durable_through(3));
    assert_eq!(writer.take_metrics().group_commit_waits, 1);
    assert_eq!(clock.0.get(), start + DELAY * 3);
}

/// The barrier is what groups prepares, so a barrier cheaper than the
/// interval between arrivals leaves every prepare paying its own writes.
/// The delay restores the grouping without changing what the barrier
/// covers, and it must not fire on a partition whose arrivals are spaced
/// wider than the wait.
#[compio::test]
async fn a_group_commit_delay_admits_prepares_that_arrive_during_the_wait() {
    const DELAY: Duration = Duration::from_millis(200);
    let directory = tempdir().unwrap();
    let (persistence, _) = PartitionPersistence::open(&directory.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    persistence.set_group_commit_delay(DELAY);
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    // Two back-to-back submissions put the arrival estimate under the delay.
    persistence.append(first.into_frozen(), true).unwrap();
    persistence.append(second.into_frozen(), true).unwrap();
    assert!(persistence.start());
    let writer = Rc::clone(&persistence);
    let late = async {
        compio::runtime::time::sleep(DELAY / 4).await;
        // Collected bytes stay charged against the budget while the writer
        // waits; they left the queue but have not reached the barrier.
        let waiting = persistence.take_metrics();
        assert_eq!(waiting.group_commit_waits, 1);
        assert_eq!(waiting.queued_bytes, 0);
        assert_eq!(waiting.in_flight_bytes, 2 * 4096);
        persistence.append(third.into_frozen(), true).unwrap();
    };
    futures::future::join(writer.run(), late).await;
    assert!(persistence.failure().is_none());
    assert!(persistence.is_durable_through(3));
    let metrics = persistence.take_metrics();
    assert_eq!(metrics.completed_batches, 1);
    assert_eq!(metrics.batched_prepares, 3);
    assert_eq!(metrics.in_flight_bytes, 0);
}

/// A group with no barrier to amortize gains nothing from waiting, and a
/// wait there would only delay the durable group queued behind it.
#[compio::test]
async fn a_group_commit_delay_is_skipped_for_a_group_without_a_barrier() {
    let directory = tempdir().unwrap();
    let (persistence, _) = PartitionPersistence::open(&directory.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    // Wide apart on purpose: a taken wait is at least the delay, a slow
    // append on a loaded runner is milliseconds, so the bound cannot be
    // crossed by either for the wrong reason.
    persistence.set_group_commit_delay(Duration::from_secs(2));
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    persistence.append(first.into_frozen(), false).unwrap();
    persistence.append(second.into_frozen(), false).unwrap();
    assert!(persistence.start());
    let started = Instant::now();
    Rc::clone(&persistence).run().await;
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(persistence.is_written_through(2));
    assert_eq!(persistence.take_metrics().completed_batches, 0);
}

/// A partition whose prepares arrive further apart than the delay would pay
/// the wait for nothing, so the estimate has to keep it off.
#[compio::test]
async fn a_group_commit_delay_is_skipped_when_arrivals_outlast_it() {
    let directory = tempdir().unwrap();
    let (persistence, _) = PartitionPersistence::open(&directory.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    persistence.set_group_commit_delay(Duration::from_millis(1));
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    persistence.append(first.into_frozen(), true).unwrap();
    compio::runtime::time::sleep(Duration::from_millis(20)).await;
    persistence.append(second.into_frozen(), true).unwrap();
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(persistence.is_durable_through(2));
    // Both were queued before the writer started, so they share one barrier
    // regardless. What matters is that no wait was taken to get there.
    assert_eq!(persistence.take_metrics().completed_batches, 1);
}

fn command(op: u64, parent: u128) -> Message<PrepareHeader> {
    prepare(op, parent).transmute_header(|mut header, next: &mut PrepareHeader| {
        header.operation = Operation::StateMachineCommand;
        header.checksum = header.identity_checksum();
        *next = header;
    })
}

fn ops(prepares: &[Message<PrepareHeader>]) -> Vec<u64> {
    prepares.iter().map(|prepare| prepare.header().op).collect()
}

async fn write(
    persistence: &Rc<PartitionPersistence>,
    prepares: &[(&Message<PrepareHeader>, bool)],
) {
    for (prepare, durable) in prepares {
        persistence
            .append((*prepare).clone().into_frozen(), *durable)
            .unwrap();
    }
    assert!(persistence.start());
    Rc::clone(persistence).run().await;
}

#[compio::test]
async fn given_commands_between_data_ops_when_reopened_should_merge_both_logs() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = prepare(1, 0);
    let second = command(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert!(!persistence.holds_commands());
    write(
        &persistence,
        &[(&first, true), (&second, true), (&third, true)],
    )
    .await;
    assert!(persistence.holds_commands());
    assert!(persistence.is_durable_through(3));
    assert!(wal.join(STATE_MACHINE_LOG_DIRECTORY).is_dir());
    assert!(!persistence.certify_log_view(1, 3, third.header().checksum));
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.certified_log_view(), Some(1));
    drop(persistence);

    let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert!(persistence.holds_commands());
    assert_eq!(ops(&prepares), vec![1, 2, 3]);
    assert_eq!(
        prepares[1].header().operation,
        Operation::StateMachineCommand
    );
    assert_eq!(persistence.head(), 3);
    assert_eq!(persistence.checksum(2), Some(second.header().checksum));
    assert_eq!(persistence.certified_log_view(), Some(1));
}

#[compio::test]
async fn given_a_submission_that_skips_the_command_when_appended_should_refuse_it() {
    let directory = tempdir().unwrap();
    let (persistence, _) = PartitionPersistence::open(&directory.path().join("prepares-7"), 42, 7)
        .await
        .unwrap();
    let first = prepare(1, 0);
    let second = command(2, first.header().checksum);
    persistence.append(first.into_frozen(), true).unwrap();
    persistence.append(second.into_frozen(), true).unwrap();
    let unlinked = prepare(3, 0xbad);
    assert_eq!(
        persistence
            .append(unlinked.into_frozen(), true)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[compio::test]
async fn given_a_checkpoint_at_a_command_when_reopened_should_replay_from_it() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = prepare(1, 0);
    let second = command(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let fourth = command(4, third.header().checksum);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    write(
        &persistence,
        &[
            (&first, true),
            (&second, true),
            (&third, true),
            (&fourth, true),
        ],
    )
    .await;
    persistence.checkpoint(2);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 2);
    drop(persistence);

    let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert_eq!(persistence.checkpoint_op(), 2);
    assert_eq!(persistence.checksum(2), Some(second.header().checksum));
    // The command at the checkpoint is its checkpoint prepare.
    assert_eq!(ops(&prepares), vec![2, 3, 4]);
    assert_eq!(persistence.head(), 4);
}

/// A replicated data op is written without a barrier, and a command's
/// barrier must cover it: the command is durable only once every op below
/// it is.
#[compio::test]
async fn given_unsynced_data_ops_when_commands_are_written_should_make_every_op_durable() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = prepare(1, 0);
    let second = command(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let fourth = command(4, third.header().checksum);
    let fifth = command(5, fourth.header().checksum);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    write(&persistence, &[(&first, false), (&second, true)]).await;
    assert_eq!(persistence.durable_op(), 2);
    write(
        &persistence,
        &[(&third, false), (&fourth, true), (&fifth, true)],
    )
    .await;
    assert_eq!(persistence.durable_op(), 5);
}

/// The first command creates the state-machine log mid-view, and the pair
/// stays certified at the data log's view.
#[compio::test]
async fn given_a_certified_data_log_when_the_first_command_arrives_should_keep_the_certificate() {
    const VIEW: u32 = 3;
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = in_view(prepare(1, 0), VIEW);
    let second = in_view(command(2, first.header().checksum), VIEW);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert!(!persistence.certify_log_view(VIEW, 0, 0));
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.certified_log_view(), Some(VIEW));

    write(&persistence, &[(&first, false), (&second, true)]).await;
    assert!(persistence.holds_commands());
    assert_eq!(persistence.certified_log_view(), Some(VIEW));
    assert!(persistence.is_durable_through(2));
    drop(persistence);
    let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert_eq!(ops(&prepares), vec![1, 2]);
    assert_eq!(persistence.certified_log_view(), Some(VIEW));
}

/// The first command creates the state-machine log directory before any of
/// its files, so a crash in between leaves the directory empty. The boot that
/// publishes the missing frontier must name the data log's view, as the first
/// command would have.
#[compio::test]
async fn given_a_state_machine_log_without_a_frontier_when_reopened_should_keep_the_certificate() {
    const VIEW: u32 = 3;
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = in_view(prepare(1, 0), VIEW);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert!(!persistence.certify_log_view(VIEW, 0, 0));
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    write(&persistence, &[(&first, true)]).await;
    assert_eq!(persistence.certified_log_view(), Some(VIEW));
    drop(persistence);
    std::fs::create_dir(wal.join(STATE_MACHINE_LOG_DIRECTORY)).unwrap();

    for _ in 0..2 {
        let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
        assert_eq!(ops(&prepares), vec![1]);
        assert_eq!(persistence.certified_log_view(), Some(VIEW));
    }
}

/// The view that [`crash_between_command_barriers`] certifies.
const COMMAND_CRASH_VIEW: u32 = 1;

/// A WAL certified through op 3, then a crash between the two barriers of
/// command 5, which left the command durable. The data op 4 below it is
/// in the data log, without a barrier, only if `data_op_written`.
async fn crash_between_command_barriers(wal: &Path, data_op_written: bool) {
    let first = prepare(1, 0);
    let second = command(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let unsynced = prepare(4, third.header().checksum);
    let durable = command(5, unsynced.header().checksum);
    let (persistence, _) = PartitionPersistence::open(wal, 42, 7).await.unwrap();
    write(
        &persistence,
        &[(&first, true), (&second, true), (&third, true)],
    )
    .await;
    persistence.checkpoint(2);
    assert!(!persistence.certify_log_view(COMMAND_CRASH_VIEW, 3, third.header().checksum));
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 2);
    assert_eq!(persistence.certified_log_view(), Some(COMMAND_CRASH_VIEW));
    drop(persistence);

    let (mut data, mut commands) = open_raw_logs(wal).await;
    if data_op_written {
        data.append_buffered(unsynced.into_frozen()).await.unwrap();
    }
    commands.append(durable.into_frozen()).await.unwrap();
}

/// A power loss between the two barriers of a command can leave the
/// command durable above a data op the data log lost. Nothing from the
/// lost op on was acknowledged, so both logs drop it, and what stays is
/// still the certified view's history.
#[compio::test]
async fn given_a_data_op_lost_below_a_durable_command_when_reopened_should_drop_the_tail_and_keep_the_certificate()
 {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    crash_between_command_barriers(&wal, false).await;

    for _ in 0..2 {
        let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
        assert_eq!(ops(&prepares), vec![2, 3]);
        assert_eq!(persistence.head(), 3);
        assert_eq!(persistence.certified_log_view(), Some(COMMAND_CRASH_VIEW));
    }
}

/// The same crash of the process alone: the OS still holds the data op,
/// so no gap opens below the command and both logs keep their records.
#[compio::test]
async fn given_an_unsynced_data_op_below_a_durable_command_when_reopened_should_keep_both_logs() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    crash_between_command_barriers(&wal, true).await;

    for _ in 0..2 {
        let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
        assert_eq!(ops(&prepares), vec![2, 3, 4, 5]);
        assert_eq!(persistence.head(), 5);
        assert_eq!(persistence.certified_log_view(), Some(COMMAND_CRASH_VIEW));
    }
}

/// The data log publishes its checkpoint first: a crash before the
/// state-machine log follows leaves commands below the data checkpoint,
/// which recovery drops, and never a hole above it.
#[compio::test]
async fn given_a_crash_between_the_two_checkpoints_when_reopened_should_keep_every_op() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = prepare(1, 0);
    let second = command(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let fourth = command(4, third.header().checksum);
    let fifth = prepare(5, fourth.header().checksum);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    write(
        &persistence,
        &[
            (&first, true),
            (&second, true),
            (&third, true),
            (&fourth, true),
            (&fifth, true),
        ],
    )
    .await;
    persistence.stop_between_checkpoints.set(true);
    persistence.checkpoint(4);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert!(persistence.failure().is_some());
    drop(persistence);

    let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert_eq!(persistence.checkpoint_op(), 4);
    assert_eq!(ops(&prepares), vec![4, 5]);
    assert_eq!(persistence.head(), 5);
    assert_eq!(persistence.checksum(5), Some(fifth.header().checksum));
}

#[compio::test]
async fn given_a_command_at_the_checkpoint_that_is_not_the_checkpointed_op_when_reopened_should_refuse()
 {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = prepare(1, 0);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    write(&persistence, &[(&first, true)]).await;
    drop(persistence);
    let (mut data, mut commands) = open_raw_logs(&wal).await;
    data.checkpoint_at(2, 0xbad).await.unwrap();
    commands
        .append(command(2, first.header().checksum).into_frozen())
        .await
        .unwrap();
    drop((data, commands));

    let error = PartitionPersistence::open(&wal, 42, 7)
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

/// A checkpoint that would reclaim nothing from the state-machine log
/// leaves it alone, and recovery still merges both logs.
#[compio::test]
async fn given_no_command_below_a_checkpoint_when_checkpointing_should_leave_the_command_log() {
    let directory = tempdir().unwrap();
    let wal = directory.path().join("prepares-7");
    let first = command(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let (persistence, _) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    write(
        &persistence,
        &[(&first, true), (&second, true), (&third, true)],
    )
    .await;
    persistence.checkpoint(2);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    persistence.checkpoint(3);
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    assert_eq!(persistence.checkpoint_op(), 3);
    drop(persistence);

    let (data, commands) = open_raw_logs(&wal).await;
    assert_eq!(data.checkpoint_op(), 3);
    assert_eq!(commands.checkpoint_op(), 2, "nothing left to reclaim at 3");
    drop((data, commands));
    let (persistence, prepares) = PartitionPersistence::open(&wal, 42, 7).await.unwrap();
    assert_eq!(ops(&prepares), vec![3]);
    assert_eq!(persistence.head(), 3);
}

/// Both logs of the partition WAL at `wal`, opened beside a partition that
/// is gone, to shape them the way a crash would leave them.
async fn open_raw_logs(
    wal: &Path,
) -> (
    PartitionPrepareJournal<crate::WalStorage>,
    PartitionPrepareJournal<crate::WalStorage>,
) {
    (
        open_raw_log(wal).await,
        open_raw_log(&wal.join(STATE_MACHINE_LOG_DIRECTORY)).await,
    )
}

async fn open_raw_log(directory: &Path) -> PartitionPrepareJournal<crate::WalStorage> {
    PartitionPrepareJournal::open_with_options(
        directory,
        42,
        7,
        crate::WalStorage::default(),
        WalOpenOptions {
            sparse: true,
            ..WalOpenOptions::default()
        },
    )
    .await
    .unwrap()
}

fn in_view(prepare: Message<PrepareHeader>, view: u32) -> Message<PrepareHeader> {
    prepare.transmute_header(|mut header, next: &mut PrepareHeader| {
        header.view = view;
        header.checksum = header.identity_checksum();
        *next = header;
    })
}

/// `prepare` from another client: another identity at the same op.
fn replacement(prepare: Message<PrepareHeader>) -> Message<PrepareHeader> {
    prepare.transmute_header(|mut header, next: &mut PrepareHeader| {
        header.client += 1;
        header.checksum = header.identity_checksum();
        *next = header;
    })
}

fn prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    let mut owned = Owned::<4096>::zeroed(size_of::<PrepareHeader>());
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(owned.as_mut_slice());
    header.command = Command::Prepare;
    header.operation = Operation::StoreConsumerOffset;
    header.group = 42;
    header.op = op;
    header.parent = parent;
    header.size = u32::try_from(size_of::<PrepareHeader>()).unwrap();
    header.checksum = header.identity_checksum();
    Message::try_from(owned).unwrap()
}

#[test]
fn given_any_budget_when_placing_the_mark_should_leave_room_for_the_largest_prepare() {
    let largest_record = u64::try_from(record_length(PREPARE_BYTES_MAX).unwrap()).unwrap();
    for capacity in [
        PARTITION_WAL_CAPACITY_MIN,
        PARTITION_WAL_BYTES_MAX,
        PARTITION_WAL_CAPACITY_MAX,
    ] {
        for (partition, checkpoint_op) in (0..1024).zip((0..).step_by(997)) {
            let group = IggyNamespace::new(1, 1, partition).inner();
            let mark = checkpoint_bytes(capacity, group, checkpoint_op);
            assert!(mark >= capacity / 8 * 3, "mark {mark} of {capacity}");
            assert!(mark <= capacity / 8 * 5, "mark {mark} of {capacity}");
            assert!(
                mark + largest_record <= capacity,
                "mark {mark} of {capacity}"
            );
        }
    }
}

#[test]
fn given_the_partitions_of_one_topic_when_placing_checkpoint_marks_should_spread_them() {
    const PARTITIONS: usize = 32;
    let largest_record = u64::try_from(record_length(PREPARE_BYTES_MAX).unwrap()).unwrap();
    for capacity in [PARTITION_WAL_CAPACITY_MIN, PARTITION_WAL_BYTES_MAX] {
        let marks: BTreeSet<_> = (0..PARTITIONS)
            .map(|partition| {
                checkpoint_bytes(capacity, IggyNamespace::new(1, 1, partition).inner(), 0)
            })
            .collect();
        // At the minimum budget the range ends at half, so draws clipped
        // there instead of drawn below it would share that one mark.
        assert_eq!(marks.len(), PARTITIONS, "marks of {capacity}");
        let highest = (capacity / 8 * 5).min(capacity - largest_record);
        let middle = (capacity / 8 * 3).midpoint(highest);
        let below_middle = marks.range(..middle).count();
        assert!(
            (PARTITIONS / 4..=PARTITIONS * 3 / 4).contains(&below_middle),
            "{below_middle} of {PARTITIONS} marks of {capacity} below the middle"
        );
    }
}

#[test]
fn given_one_partition_when_it_checkpoints_many_times_should_average_the_rate_of_half() {
    const CHECKPOINTS: u64 = 10_000;
    let capacity = PARTITION_WAL_BYTES_MAX;
    let group = IggyNamespace::new(1, 1, 0).inner();
    // With the mark drawn again at each checkpoint, a partition checkpoints
    // once per mean mark of bytes, as often as with a fixed mark at half.
    // The mean of half / mark, about 1.02, is the rate of marks fixed per
    // partition.
    let bytes: u64 = (0..CHECKPOINTS)
        .map(|checkpoint| checkpoint_bytes(capacity, group, checkpoint * 4096))
        .sum();
    let permille = CHECKPOINTS * (capacity / 2) * 1000 / bytes;
    assert!(
        (990..=1010).contains(&permille),
        "{permille} per mille of half"
    );
}

#[compio::test]
async fn given_sparse_data_and_command_logs_when_command_tail_is_truncated_should_preserve_command_prefix_certificate()
 {
    let partition = tempdir().unwrap();
    let directory = partition.path().join("prepares-7");
    let (writer, _) = PartitionPersistence::open(&directory, 42, 7).await.unwrap();
    let op1 = in_view(prepare(1, 0), 1);
    let op2 = in_view(command(2, op1.header().checksum), 1);
    let op3 = in_view(command(3, op2.header().checksum), 1);
    write(&writer, &[(&op1, true), (&op2, true), (&op3, true)]).await;
    assert!(!writer.certify_log_view(1, 3, op3.header().checksum));
    assert!(writer.start());
    Rc::clone(&writer).run().await;
    assert_eq!(writer.certified_log_view(), Some(1));

    // Truncate op 3 from the sparse command log: op 1 lives in `data` and op 2
    // lives in `commands`, so the merged certified prefix must stay at op 2.
    writer.truncate_from(3);
    assert!(writer.start());
    Rc::clone(&writer).run().await;
    assert_eq!(writer.head(), 2);
    assert_eq!(writer.certified_log_view(), None);
    assert_eq!(writer.certified_prefix(), Some((1, 2)));
    assert_eq!(writer.certified_head_view(), Some(1));
    drop(writer);

    let (reopened, prepares) = PartitionPersistence::open(&directory, 42, 7).await.unwrap();
    assert_eq!(prepares.len(), 2);
    assert_eq!(reopened.head(), 2);
    assert_eq!(reopened.certified_prefix(), Some((1, 2)));
    assert_eq!(reopened.certified_head_view(), Some(1));
    assert_eq!(reopened.truncatable_certified_prefix(&prepares, 3, 1), None);

    // Append an uncertified view-2 command at op 3; the certified prefix must
    // still cover op 2 and identify op 3 as truncatable.
    let op3_v2 = in_view(command(3, op2.header().checksum), 2);
    write(&reopened, &[(&op3_v2, true)]).await;
    drop(reopened);

    let (reopened2, prepares2) = PartitionPersistence::open(&directory, 42, 7).await.unwrap();
    assert_eq!(reopened2.head(), 3);
    assert_eq!(reopened2.certified_prefix(), Some((1, 2)));
    assert_eq!(reopened2.certified_head_view(), None);
    assert_eq!(
        reopened2.truncatable_certified_prefix(&prepares2, 3, 1),
        Some((1, 2))
    );
}
