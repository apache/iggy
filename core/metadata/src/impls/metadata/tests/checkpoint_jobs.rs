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

fn spawn_replicate(md: &Rc<JobMetadata>, op: u64) -> compio::runtime::JoinHandle<()> {
    let prepare = primary_prepare(md, op);
    let md = Rc::clone(md);
    compio::runtime::spawn(async move { md.on_replicate(prepare).await })
}

#[compio::test]
async fn given_half_the_wal_committed_when_the_job_write_is_parked_should_keep_appending_and_trim_once()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let held = SNAPSHOT_IO.lock().await;

    commit_on_primary(&md, 1..=JOB_TRIGGER_OP - 1).await;
    assert!(jobs.borrow().is_empty(), "no job below half the WAL");
    commit_on_primary(&md, JOB_TRIGGER_OP..=JOB_MARGIN_OP - 1).await;

    assert_eq!(
        md.consensus.as_ref().unwrap().commit_min(),
        JOB_MARGIN_OP - 1
    );
    assert_eq!(jobs.borrow().len(), 1, "one job, started at half the WAL");
    assert!(
        md.checkpoint_lock.try_acquire().is_none(),
        "the parked job holds its lease"
    );
    assert_eq!(journal_floor(&md), 0);
    drop(held);
    let (jobs_run, events) = logged_events_while(await_jobs(&jobs)).await;
    assert_eq!(jobs_run, 1);

    assert_eq!(journal_floor(&md), JOB_TRIGGER_OP - 1);
    assert_eq!(coordinator.superblock_checkpoint_op.get(), JOB_TRIGGER_OP);
    assert!(!coordinator.checkpoint_pending.get());
    let (snapshot, _) = IggySnapshot::load(&coordinator.snapshot_path()).unwrap();
    assert_eq!(snapshot.sequence_number(), JOB_TRIGGER_OP);
    assert_eq!(COMPLETED_CHECKPOINTS.get(), 1);
    assert_eq!(
        LAST_COMPLETED_CHECKPOINT.get(),
        Some((CheckpointOrigin::Job, CheckpointTrimmer::Job))
    );
    let checkpoint_op = JOB_TRIGGER_OP.to_string();
    assert_eq!(
        completed_checkpoint_logs(&events),
        [[Some(checkpoint_op.as_str()), Some("job"), Some("job")]]
    );
}

#[allow(clippy::future_not_send)]
async fn persist_initial_snapshot(md: &JobMetadata) {
    IggySnapshot::create(&TestMux::default(), 0, 1)
        .unwrap()
        .persist(&md.coordinator.as_ref().unwrap().snapshot_path())
        .await
        .unwrap();
    seed_checkpoint_ref_from_disk(md);
}

#[compio::test]
async fn given_a_parked_checkpoint_job_when_offering_should_refuse_until_the_job_ends() {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    persist_initial_snapshot(&md).await;
    let held = SNAPSHOT_IO.lock().await;
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(jobs.borrow().len(), 1, "the job waits in its write");

    assert!(
        matches!(
            md.state_transfer_offer().await,
            Err(StateTransferUnavailable::SnapshotReplaced)
        ),
        "the job trims the WAL past the snapshot that is still on disk"
    );
    drop(held);
    assert_eq!(await_jobs(&jobs).await, 1);

    let offer = md.state_transfer_offer().await.unwrap();
    assert_eq!(offer.snapshot_seq, JOB_TRIGGER_OP);
    assert!(journal_floor(&md) <= offer.snapshot_seq);
}

/// An unproven disk keeps applying what commits, but its state may be
/// older than what it acknowledged, so it must not publish it.
#[compio::test]
async fn given_unverified_storage_when_the_wal_fills_should_publish_no_checkpoint_or_snapshot_until_verified()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let consensus = md.consensus.as_ref().unwrap();
    persist_initial_snapshot(&md).await;
    md.applied_frontier().begin_storage_verification();
    consensus.begin_storage_recovery();

    commit_on_primary(&md, 1..=JOB_MARGIN_OP + 1).await;
    assert_eq!(consensus.commit_min(), JOB_MARGIN_OP + 1);
    assert!(jobs.borrow().is_empty(), "no checkpoint job starts");
    assert_eq!(coordinator.superblock_checkpoint_op.get(), 0);
    assert_eq!(COMPLETED_CHECKPOINTS.get(), 0, "no margin checkpoint runs");
    assert!(matches!(
        md.state_transfer_offer().await,
        Err(StateTransferUnavailable::NotCaughtUpPrimary)
    ));

    consensus.settle_view_log_proof();
    md.applied_frontier().finish_storage_verification();
    commit_on_primary(&md, JOB_MARGIN_OP + 2..=JOB_MARGIN_OP + 2).await;
    await_jobs(&jobs).await;
    let checkpoint_op = coordinator.superblock_checkpoint_op.get();
    assert!(
        checkpoint_op > 0,
        "verified storage checkpoints the filled WAL"
    );
    assert_eq!(
        md.state_transfer_offer().await.unwrap().snapshot_seq,
        checkpoint_op
    );
}

/// A stop between pairing and trimming leaves the WAL above a durable
/// checkpoint. An unproven disk publishes nothing, but drains to that one.
#[compio::test]
async fn given_unverified_storage_with_an_untrimmed_pairing_when_the_wal_fills_should_drain_to_the_pairing()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, _jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let consensus = md.consensus.as_ref().unwrap();
    let journal = md.journal.as_ref().unwrap();
    commit_on_primary(&md, 1..=3).await;
    md.set_checkpoint_margin(usize::MAX);
    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::SuperblockWritten));
    md.checkpoint_if_needed(consensus, journal).await;
    let paired = coordinator.superblock_checkpoint_op.get();
    assert_eq!(paired, 3);
    assert_eq!(journal_floor(&md), 0, "the stop came before the drain");

    md.applied_frontier().begin_storage_verification();
    md.checkpoint_if_needed(consensus, journal).await;

    assert_eq!(
        coordinator.superblock_checkpoint_op.get(),
        paired,
        "nothing new is published"
    );
    assert_eq!(journal_floor(&md), paired - 1);
}

/// A restarted primary opens its storage gate once its recovered head
/// commits. With both backups below its WAL floor, only a transfer lets
/// either of them ack that head, so a primary past its own storage recovery
/// serves the transfer from its committed state.
#[compio::test]
async fn given_a_primary_whose_recovered_head_waits_for_a_backup_ack_when_a_backup_asks_for_a_transfer_should_offer_its_snapshot()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, _jobs) = job_metadata(dir.path(), 0, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    persist_initial_snapshot(&md).await;
    md.applied_frontier().begin_storage_verification();
    md.on_replicate(primary_prepare(&md, 1)).await;
    ack_self(&md).await;
    assert_eq!(consensus.commit_min(), 0, "the head waits for a backup ack");

    let offer = md
        .state_transfer_offer()
        .await
        .expect("a primary past its storage recovery serves a transfer");
    assert_eq!(offer.commit_op, 0);
    assert_eq!(offer.snapshot_seq, 0);

    consensus.begin_storage_recovery();
    assert!(matches!(
        md.state_transfer_offer().await,
        Err(StateTransferUnavailable::NotCaughtUpPrimary)
    ));
}

/// A requester that pulls an offer installs its snapshot and then repairs
/// from the op after it. A job that trims the WAL to its own, newer
/// checkpoint meanwhile leaves the requester nothing to repair from, and it
/// starts over. The shard drops a pulled offer after a short time, which
/// can be before the job ends its writes and before the requester asks.
#[compio::test]
async fn given_an_offer_held_at_the_capture_when_it_is_dropped_during_the_job_should_leave_the_wal_to_the_margin()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    persist_initial_snapshot(&md).await;
    let served = md.state_transfer_offer().await.unwrap();
    let served_op = served.snapshot_seq;
    let held = SNAPSHOT_IO.lock().await;
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(jobs.borrow().len(), 1, "the job waits in its write");

    drop(served);
    drop(held);
    assert_eq!(await_jobs(&jobs).await, 1);

    assert_eq!(coordinator.superblock_checkpoint_op.get(), JOB_TRIGGER_OP);
    assert_eq!(
        journal_floor(&md),
        served_op,
        "the requester repairs from the op after the snapshot that it pulled"
    );
    assert_eq!(COMPLETED_CHECKPOINTS.get(), 0);

    commit_on_primary(&md, JOB_TRIGGER_OP + 1..=JOB_MARGIN_OP + 1).await;

    assert_eq!(
        journal_floor(&md),
        JOB_TRIGGER_OP - 1,
        "the journal must not run out of slots for a requester"
    );
    assert_eq!(
        LAST_COMPLETED_CHECKPOINT.get(),
        Some((CheckpointOrigin::Job, CheckpointTrimmer::Margin))
    );
    assert!(jobs.borrow().is_empty(), "the margin trims without a job");
}

/// An offer that nobody holds at the capture needs no WAL.
#[compio::test]
async fn given_an_offer_dropped_before_the_capture_when_a_checkpoint_job_ends_should_trim_the_wal()
{
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    persist_initial_snapshot(&md).await;
    drop(md.state_transfer_offer().await.unwrap());

    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);

    assert_eq!(journal_floor(&md), JOB_TRIGGER_OP - 1);
    assert_eq!(
        LAST_COMPLETED_CHECKPOINT.get(),
        Some((CheckpointOrigin::Job, CheckpointTrimmer::Job))
    );
}

/// The journal already trimmed past the snapshot of this offer, so its
/// requester cannot repair here any more, and a kept WAL gives it nothing.
#[compio::test]
async fn given_a_held_offer_below_the_journal_floor_when_a_checkpoint_job_ends_should_trim_the_wal()
{
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    persist_initial_snapshot(&md).await;
    let served = md.state_transfer_offer().await.unwrap();
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);
    commit_on_primary(&md, JOB_TRIGGER_OP + 1..=JOB_MARGIN_OP + 1).await;
    assert!(served.snapshot_seq < journal_floor(&md));

    commit_on_primary(&md, JOB_MARGIN_OP + 2..=2 * JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);

    assert_eq!(journal_floor(&md), 2 * JOB_TRIGGER_OP - 1);
    assert_eq!(
        LAST_COMPLETED_CHECKPOINT.get(),
        Some((CheckpointOrigin::Job, CheckpointTrimmer::Job))
    );
}

#[compio::test]
async fn given_an_offer_read_in_flight_when_a_checkpoint_job_captures_should_refuse_the_offer() {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    persist_initial_snapshot(&md).await;
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP - 1).await;
    let mut offer = Box::pin(md.state_transfer_offer());
    assert!(
        futures::poll!(&mut offer).is_pending(),
        "the read must suspend"
    );
    let held = SNAPSHOT_IO.lock().await;
    commit_on_primary(&md, JOB_TRIGGER_OP..=JOB_TRIGGER_OP).await;
    assert_eq!(jobs.borrow().len(), 1, "the job captured during the read");

    assert!(matches!(
        offer.await,
        Err(StateTransferUnavailable::SnapshotReplaced)
    ));
    assert!(
        md.transfer_offer_cache.borrow().is_none(),
        "a refused offer must not reach the cache"
    );
    drop(held);
    assert_eq!(await_jobs(&jobs).await, 1);
}

/// A job stopped at any crash boundary releases its lease, and an unstopped one
/// captures exactly the state of the commit that started it.
#[compio::test]
async fn given_a_job_when_it_stops_at_each_boundary_should_release_its_lease() {
    for boundary in [
        None,
        Some(CheckpointBoundary::TableCaptured),
        Some(CheckpointBoundary::TemporaryCreated),
        Some(CheckpointBoundary::Written),
        Some(CheckpointBoundary::FileSynced),
        Some(CheckpointBoundary::Renamed),
        Some(CheckpointBoundary::DirectorySynced),
        Some(CheckpointBoundary::SuperblockWritten),
        Some(CheckpointBoundary::WalDrained),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let superblock = Some(Rc::new(CheckpointSuperblock::default()));
        let (md, jobs) = job_metadata(dir.path(), 0, 1, superblock).await;
        let coordinator = md.coordinator.as_ref().unwrap();
        commit_on_primary(&md, 1..=JOB_TRIGGER_OP - 1).await;
        STOP_CHECKPOINT_AFTER.set(boundary);
        commit_on_primary(&md, JOB_TRIGGER_OP..=JOB_TRIGGER_OP).await;
        let started = await_jobs(&jobs).await;

        assert!(
            STOP_CHECKPOINT_AFTER.get().is_none(),
            "{boundary:?} must be reached"
        );
        assert!(
            md.checkpoint_lock.try_acquire().is_some(),
            "{boundary:?}: the lease must be released"
        );
        let captured = boundary != Some(CheckpointBoundary::TableCaptured);
        assert_eq!(started, usize::from(captured), "{boundary:?}");
        let paired = matches!(
            boundary,
            None | Some(CheckpointBoundary::SuperblockWritten | CheckpointBoundary::WalDrained)
        );
        assert_eq!(
            coordinator.superblock_checkpoint_op.get(),
            if paired { JOB_TRIGGER_OP } else { 0 },
            "{boundary:?}"
        );
        let trimmed = matches!(boundary, None | Some(CheckpointBoundary::WalDrained));
        assert_eq!(
            journal_floor(&md),
            if trimmed { JOB_TRIGGER_OP - 1 } else { 0 },
            "{boundary:?}"
        );
        assert_eq!(
            COMPLETED_CHECKPOINTS.get(),
            u64::from(boundary.is_none()),
            "{boundary:?}"
        );
        if boundary.is_none() {
            assert_snapshot_holds_live_state(&md);
        }
    }
}

#[compio::test]
async fn given_a_parked_job_when_appends_reach_the_margin_should_wait_and_trim_to_the_job_checkpoint_once()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let held = SNAPSHOT_IO.lock().await;
    commit_on_primary(&md, 1..=JOB_MARGIN_OP).await;

    let waiter = spawn_replicate(&md, JOB_MARGIN_OP + 1);
    yield_now().await;
    assert!(
        !journaled(&md, JOB_MARGIN_OP + 1),
        "the append at the margin waits for the job"
    );
    drop(held);
    let (waited, events) = logged_events_while(waiter).await;
    waited.unwrap();

    assert!(journaled(&md, JOB_MARGIN_OP + 1));
    assert_eq!(
        journal_floor(&md),
        JOB_TRIGGER_OP - 1,
        "the waiter trims to the job's checkpoint instead of checkpointing inline"
    );
    assert_eq!(COMPLETED_CHECKPOINTS.get(), 1);
    let checkpoint_op = JOB_TRIGGER_OP.to_string();
    assert_eq!(
        completed_checkpoint_logs(&events),
        [[Some(checkpoint_op.as_str()), Some("job"), Some("margin")]]
    );
    assert_eq!(await_jobs(&jobs).await, 1);
    assert_eq!(journal_floor(&md), JOB_TRIGGER_OP - 1);
    assert_eq!(
        COMPLETED_CHECKPOINTS.get(),
        1,
        "the job must not trim or log a checkpoint the waiter completed"
    );
    assert_eq!(
        LAST_COMPLETED_CHECKPOINT.get(),
        Some((CheckpointOrigin::Job, CheckpointTrimmer::Margin))
    );
    assert!(!md.coordinator.as_ref().unwrap().checkpoint_pending.get());
}

/// A job that fails backs off the next job, and a margin waiter that saw it fail
/// appends into the margin. Nobody trims, and the next prepare at the margin
/// checkpoints inline.
#[compio::test]
async fn given_a_failed_job_when_commits_continue_should_back_off_and_retry_inline_at_the_margin() {
    for superblock_fails in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let superblock = Rc::new(CheckpointSuperblock::default());
        let (md, jobs) = job_metadata(dir.path(), 0, 1, Some(Rc::clone(&superblock))).await;
        let coordinator = md.coordinator.as_ref().unwrap();
        let fail_next_job = || {
            if superblock_fails {
                superblock.fail.set(true);
            } else {
                STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Written));
            }
        };
        let failed_checkpoint = |op| if superblock_fails { op } else { 0 };

        commit_on_primary(&md, 1..=JOB_TRIGGER_OP - 1).await;
        fail_next_job();
        commit_on_primary(&md, JOB_TRIGGER_OP..=JOB_TRIGGER_OP).await;
        assert_eq!(await_jobs(&jobs).await, 1);
        assert_eq!(
            coordinator.last_checkpoint().0,
            failed_checkpoint(JOB_TRIGGER_OP)
        );
        assert_eq!(coordinator.superblock_checkpoint_op.get(), 0);
        assert_eq!(journal_floor(&md), 0, "a failed job trims nothing");
        assert!(coordinator.checkpoint_pending.get());

        let retry_op = JOB_TRIGGER_OP + JOB_RETRY_OPS;
        commit_on_primary(&md, JOB_TRIGGER_OP + 1..=retry_op - 1).await;
        assert!(jobs.borrow().is_empty(), "no job during the backoff");
        let held = SNAPSHOT_IO.lock().await;
        commit_on_primary(&md, retry_op..=JOB_MARGIN_OP).await;
        assert_eq!(
            jobs.borrow().len(),
            1,
            "the next job starts after the backoff"
        );

        let waiter = spawn_replicate(&md, JOB_MARGIN_OP + 1);
        yield_now().await;
        fail_next_job();
        drop(held);
        waiter.await.unwrap();
        assert_eq!(await_jobs(&jobs).await, 1);
        assert!(
            journaled(&md, JOB_MARGIN_OP + 1),
            "the prepare appends into the margin"
        );
        assert_eq!(
            coordinator.last_checkpoint().0,
            failed_checkpoint(retry_op),
            "the waiter must not checkpoint inline after the job failed during its wait"
        );
        assert_eq!(journal_floor(&md), 0, "nobody trims after a failed job");
        assert_eq!(COMPLETED_CHECKPOINTS.get(), 0);

        superblock.fail.set(false);
        ack_self(&md).await;
        let ((), events) = logged_events_while(commit_on_primary(
            &md,
            JOB_MARGIN_OP + 2..=JOB_MARGIN_OP + 2,
        ))
        .await;
        assert_eq!(coordinator.last_checkpoint().0, JOB_MARGIN_OP + 1);
        assert_eq!(journal_floor(&md), JOB_MARGIN_OP, "the inline retry trims");
        assert_eq!(COMPLETED_CHECKPOINTS.get(), 1);
        let checkpoint_op = (JOB_MARGIN_OP + 1).to_string();
        assert_eq!(
            completed_checkpoint_logs(&events),
            [[Some(checkpoint_op.as_str()), Some("inline"), Some("margin")]]
        );
        assert_eq!(
            LAST_COMPLETED_CHECKPOINT.get(),
            Some((CheckpointOrigin::Inline, CheckpointTrimmer::Margin))
        );
        assert!(jobs.borrow().is_empty());
    }
}

#[compio::test]
async fn given_a_quiet_activation_when_pairing_fails_should_retry_the_same_snapshot_after_backoff()
{
    let dir = tempfile::tempdir().unwrap();
    let superblock = Rc::new(CheckpointSuperblock::default());
    let (md, jobs) = job_metadata(dir.path(), 0, 1, Some(Rc::clone(&superblock))).await;
    commit_on_primary(&md, 1..=1).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    superblock.fail.set(true);
    assert!(!md.release_activation_checkpoint_ready(1));
    assert_eq!(await_jobs(&jobs).await, 1);
    let checkpoint = coordinator.last_checkpoint();
    assert_eq!(checkpoint.0, 1);
    let (deadline, delay) = coordinator.activation_retry.get().unwrap();
    assert_eq!(delay, Duration::from_millis(250));
    coordinator
        .activation_retry
        .set(Some((deadline + Duration::from_secs(30), delay)));
    assert!(!md.release_activation_checkpoint_ready(1));
    assert!(jobs.borrow().is_empty());
    superblock.fail.set(false);
    coordinator
        .activation_retry
        .set(Some((deadline.checked_sub(delay).unwrap(), delay)));
    assert!(!md.release_activation_checkpoint_ready(1));
    assert_eq!(await_jobs(&jobs).await, 1);
    assert!(md.release_activation_checkpoint_ready(1));
    assert_eq!(coordinator.last_checkpoint(), checkpoint);
    assert!(coordinator.activation_retry.get().is_none());
}

/// The backoff of a failed job counts from the commit at its failure, so
/// the commits during a slow write do not use it up.
#[compio::test]
async fn given_a_job_that_fails_after_more_commits_when_committing_should_back_off_from_the_failure()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let failed_at = JOB_TRIGGER_OP + JOB_RETRY_OPS;
    let retry_op = failed_at + JOB_RETRY_OPS;
    assert!(retry_op < JOB_MARGIN_OP, "the retry must stay a job");

    let held = SNAPSHOT_IO.lock().await;
    commit_on_primary(&md, 1..=failed_at).await;
    assert_eq!(jobs.borrow().len(), 1, "the job waits in its write");
    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Written));
    drop(held);
    assert_eq!(await_jobs(&jobs).await, 1);
    assert_eq!(md.coordinator.as_ref().unwrap().failed_jobs.get(), 1);

    commit_on_primary(&md, failed_at + 1..=retry_op - 1).await;
    assert!(jobs.borrow().is_empty(), "no job during the backoff");
    commit_on_primary(&md, retry_op..=retry_op).await;
    assert_eq!(await_jobs(&jobs).await, 1, "a job starts after the backoff");
}

/// A backup whose commits lag its journal starts one job per half WAL of
/// commits, not one per commit while its journal stays over half full.
#[compio::test]
async fn given_commits_lagging_the_journal_when_committing_should_start_one_job_per_half_wal() {
    const HEAD: u64 = JOB_MARGIN_OP - 2;
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    for op in 1..=HEAD {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    let mut started = 0;
    for op in 1..=HEAD {
        consensus.advance_commit_max(op);
        md.commit_journal().await;
        started += await_jobs(&jobs).await;
        if op < JOB_TRIGGER_OP {
            assert_eq!(started, 0, "op {op}: a full journal alone starts no job");
        }
        if op == JOB_TRIGGER_OP {
            assert_snapshot_holds_live_state(&md);
        }
    }
    assert_eq!(consensus.commit_min(), HEAD);
    assert_eq!(started, 1);
    assert_eq!(journal_floor(&md), JOB_TRIGGER_OP - 1);
}

/// Damages `segment`, a file that the primary `md` lists, and builds an
/// offer, which reads every listed file. Fails unless the offer is
/// refused and the file is recorded as one that did not read.
#[allow(clippy::future_not_send)]
async fn offer_over_a_damaged_listed_file(md: &JobMetadata, segment: &StreamSegmentRef) {
    let coordinator = md.coordinator.as_ref().unwrap();
    break_listed_file(
        &coordinator.snapshot_path(),
        segment,
        ListedFileFault::Damaged,
    );
    let refused = md.state_transfer_offer().await;
    assert!(
        matches!(
            refused,
            Err(StateTransferUnavailable::SnapshotUnreadable(
                SnapshotError::ChecksumMismatch { .. }
            ))
        ),
        "{:?}",
        refused.err()
    );
    assert!(coordinator.listed_segment_unreadable.get());
}

/// Each root lists the file until a checkpoint writes every stream, and a
/// boot is refused until then, so that checkpoint must not wait for half
/// the WAL. A read fault that lasts brings the file back after each such
/// checkpoint, so the next one waits for the retry distance.
#[compio::test]
async fn given_a_listed_segment_file_that_did_not_read_when_one_op_commits_should_start_a_job_whose_root_lists_no_old_file_and_space_the_next_one()
 {
    const FIRST_OP: u64 = JOB_TRIGGER_OP + 1;
    const RETRY_OP: u64 = FIRST_OP + JOB_RETRY_OPS;
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);
    let old = coordinator.checkpoint_segments.borrow().clone();
    offer_over_a_damaged_listed_file(&md, &old[0]).await;

    commit_on_primary(&md, FIRST_OP..=FIRST_OP).await;

    assert_eq!(
        await_jobs(&jobs).await,
        1,
        "the job must not wait for half the WAL"
    );
    assert_eq!(coordinator.last_checkpoint().0, FIRST_OP);
    assert!(!coordinator.listed_segment_unreadable.get());
    let rewritten = coordinator.checkpoint_segments.borrow().clone();
    assert!(
        rewritten.iter().all(|file| !old.contains(file)),
        "the root of the job lists a file of the list that held the damaged one"
    );
    assert_eq!(segment_file_names(&root), listed_file_names(&rewritten));
    assert_snapshot_holds_live_state(&md);

    offer_over_a_damaged_listed_file(&md, &rewritten[0]).await;
    commit_on_primary(&md, FIRST_OP + 1..=RETRY_OP - 1).await;
    assert!(
        jobs.borrow().is_empty(),
        "the file started a second job inside the retry distance"
    );
    commit_on_primary(&md, RETRY_OP..=RETRY_OP).await;

    assert_eq!(
        await_jobs(&jobs).await,
        1,
        "the file must start a job again after the retry distance"
    );
    assert_eq!(coordinator.last_checkpoint().0, RETRY_OP);
    assert!(!coordinator.listed_segment_unreadable.get());
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert!(listed.iter().all(|file| !rewritten.contains(file)));
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
    assert_snapshot_holds_live_state(&md);
}

/// A journal at the margin gets its room from the next append, which trims
/// or checkpoints inline, so a commit there starts no job.
#[compio::test]
async fn given_a_journal_at_the_margin_when_half_the_wal_commits_should_start_no_job() {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    for op in 1..=JOB_MARGIN_OP {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    for op in 1..=JOB_TRIGGER_OP {
        consensus.advance_commit_max(op);
        md.commit_journal().await;
    }
    assert_eq!(consensus.commit_min(), JOB_TRIGGER_OP);
    assert!(jobs.borrow().is_empty(), "no job at the margin");
    assert!(!md.checkpoint_running());

    md.on_replicate(job_prepare(&md, JOB_MARGIN_OP + 1)).await;
    assert_eq!(
        journal_floor(&md),
        JOB_TRIGGER_OP - 1,
        "the next append checkpoints inline"
    );
    assert!(jobs.borrow().is_empty());
}

/// The install of a state transfer waits for a running job's write on the
/// shard-0 pump, so no job starts while a transfer is armed.
#[compio::test]
async fn given_an_armed_state_transfer_when_half_the_wal_commits_should_start_no_job() {
    const HEAD: u64 = JOB_TRIGGER_OP + 1;
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    for op in 1..=HEAD {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    consensus.begin_state_transfer_await();
    for op in 1..=JOB_TRIGGER_OP {
        consensus.advance_commit_max(op);
        md.commit_journal().await;
    }
    assert_eq!(consensus.commit_min(), JOB_TRIGGER_OP);
    assert!(
        jobs.borrow().is_empty(),
        "no job while the transfer is armed"
    );
    assert!(!md.checkpoint_running());

    consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
    consensus.advance_commit_max(HEAD);
    md.commit_journal().await;
    assert_eq!(
        await_jobs(&jobs).await,
        1,
        "a job starts once the transfer ended"
    );
}

/// A commit walk that waits for a prepare body keeps no borrow of the
/// journal index, so the trim of a checkpoint job can rebuild the index
/// meanwhile.
#[compio::test]
async fn given_a_commit_walk_reading_a_body_when_the_wal_is_trimmed_should_finish_the_walk() {
    const WALKED: u64 = 2;
    const HEAD: u64 = WALKED + 2;
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    for op in 1..=HEAD {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    consensus.advance_commit_max(WALKED);
    assert_eq!(md.commit_journal().await, CommitWalkStop::CaughtUp);

    consensus.advance_commit_max(HEAD);
    let mut walk = std::pin::pin!(md.commit_journal());
    assert!(
        futures::poll!(walk.as_mut()).is_pending(),
        "the walk waits for the body of its first op"
    );
    md.journal
        .as_ref()
        .unwrap()
        .handle()
        .drain(1..=WALKED - 1)
        .await
        .unwrap();

    assert_eq!(walk.await, CommitWalkStop::CaughtUp);
    assert_eq!(consensus.commit_min(), HEAD);
    assert_eq!(journal_floor(&md), WALKED - 1);
    assert!(
        jobs.borrow().is_empty(),
        "no job this far below half the WAL"
    );
}

/// A job that finds `checkpoint_lock` taken once it holds `journal_gate`
/// leaves the trim to the holder.
#[compio::test]
async fn given_a_job_waiting_on_the_journal_gate_when_the_checkpoint_lock_is_taken_should_skip_its_trim()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    let coordinator = md.coordinator.as_ref().unwrap();
    for op in 1..=JOB_TRIGGER_OP {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    let gate = md.journal_gate.try_acquire().unwrap();
    for op in 1..=JOB_TRIGGER_OP {
        consensus.advance_commit_max(op);
        md.commit_journal().await;
    }
    let newer_job = md.checkpoint_lock.acquire().await;
    assert_eq!(
        coordinator.superblock_checkpoint_op.get(),
        JOB_TRIGGER_OP,
        "the job's checkpoint must be durable while it waits on the gate"
    );
    drop(gate);

    let started = compio::time::timeout(Duration::from_secs(10), await_jobs(&jobs))
        .await
        .expect("the job must end without the lock");
    assert_eq!(started, 1);
    assert_eq!(journal_floor(&md), 0, "the trim is the lock holder's");
    assert_eq!(COMPLETED_CHECKPOINTS.get(), 0);
    drop(newer_job);
}

/// The shard 0 pump keeps its appends for later only while a trim is
/// pending. The gate serves its waiters in arrival order, so the job must
/// report its trim before it waits: an append that arrives behind the
/// waiting job waits for the whole rewrite.
#[compio::test]
async fn given_a_job_waiting_on_the_journal_gate_when_asked_should_report_a_pending_trim_until_it_ends()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    for op in 1..=JOB_TRIGGER_OP {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    let gate = md.journal_gate.try_acquire().unwrap();
    for op in 1..=JOB_TRIGGER_OP {
        consensus.advance_commit_max(op);
        md.commit_journal().await;
    }
    assert!(
        !md.checkpoint_trim_pending(),
        "a held gate alone is no pending trim"
    );
    drop(md.checkpoint_lock.acquire().await);
    assert!(
        md.checkpoint_trim_pending(),
        "a job that waits for the gate must report its trim"
    );

    drop(gate);
    assert_eq!(await_jobs(&jobs).await, 1);
    assert!(!md.checkpoint_trim_pending());
    assert_eq!(journal_floor(&md), JOB_TRIGGER_OP - 1);
}

/// An install waits for a running job's durable part, then moves the floor past
/// the job's checkpoint, so the job's later trim does nothing.
#[compio::test]
async fn given_a_running_job_when_a_snapshot_is_installed_should_wait_for_its_writes_and_skip_its_trim()
 {
    const HEAD: u64 = JOB_MARGIN_OP - 2;
    const INSTALLED: u64 = JOB_TRIGGER_OP + 10;
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    let coordinator = md.coordinator.as_ref().unwrap();
    for op in 1..=HEAD {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    let held = SNAPSHOT_IO.lock().await;
    for op in 1..=JOB_TRIGGER_OP {
        consensus.advance_commit_max(op);
        md.commit_journal().await;
    }
    assert_eq!(jobs.borrow().len(), 1);

    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    let mut snapshot = IggySnapshot::create(&TestMux::default(), INSTALLED, 1).unwrap();
    snapshot.snapshot_mut().client_table = Some(table.to_snapshot());
    let bytes = snapshot.encode().unwrap();
    let install = compio::runtime::spawn({
        let md = Rc::clone(&md);
        async move {
            md.install_state_transfer(&bytes, Vec::new(), table, INSTALLED, INSTALLED)
                .await
        }
    });
    yield_now().await;
    assert!(
        md.journal_gate.try_acquire().is_none() && md.checkpoint_lock.try_acquire().is_none(),
        "the install holds the gate and waits for the job's lease"
    );
    drop(held);
    install.await.unwrap().unwrap();
    assert_eq!(await_jobs(&jobs).await, 1);

    assert_eq!(consensus.commit_min(), INSTALLED);
    assert_eq!(journal_floor(&md), INSTALLED);
    assert_eq!(coordinator.last_checkpoint().0, INSTALLED);
    assert_eq!(coordinator.superblock_checkpoint_op.get(), INSTALLED);
    let (snapshot, _) = IggySnapshot::load(&coordinator.snapshot_path()).unwrap();
    assert_eq!(
        snapshot.sequence_number(),
        INSTALLED,
        "the job's rename must not land over the installed snapshot"
    );
    assert_eq!(
        COMPLETED_CHECKPOINTS.get(),
        0,
        "the install moved the floor past the job's checkpoint"
    );
}
