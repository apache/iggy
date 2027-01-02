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

use super::{
    CHECKPOINT_JOB_RETRY_DIVISOR, CHECKPOINT_JOB_TRIGGER_DIVISOR, CheckpointJob, CheckpointOrigin,
    CheckpointTimings, CheckpointTrimmer, IggyMetadata, SnapshotCoordinator, StreamsFrontend,
};
#[cfg(test)]
use super::{
    COMPLETED_CHECKPOINTS, CheckpointBoundary, LAST_COMPLETED_CHECKPOINT, LAST_COMPLETED_SIZES,
    checkpoint_boundary,
};
use crate::stm::StateMachine;
use crate::stm::snapshot::MetadataCapture;
use consensus::{Consensus, Pipeline, PipelineEntry, VsrConsensus};
use iggy_binary_protocol::PrepareHeader;

use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use server_common::Message;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tracing::{error, info};

impl<B, P, J, S, M, SB> IggyMetadata<VsrConsensus<B, P>, J, S, M, SB>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
    SB: SuperblockStore,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = crate::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >,
{
    /// The margin checkpoint of `on_replicate` for a shard-side append, as the
    /// journal of a repaired prepare. Call under [`Self::hold_journal_writes`].
    ///
    /// Repair journals a window before the proof of its view lets the commit
    /// walk apply it, so the due point of a background job can pass with the
    /// journal already at the margin, where no job starts. A learner gets no
    /// `Prepare` frames, so this is its only margin path.
    pub async fn make_journal_room(&self) {
        let (Some(consensus), Some(journal)) = (&self.consensus, &self.journal) else {
            return;
        };
        self.checkpoint_if_needed(consensus, journal).await;
    }

    /// Make journal room at the forced-checkpoint margin. Runs under `journal_gate`,
    /// before each append.
    ///
    /// Above the margin it takes no lock. At the margin it waits for
    /// `checkpoint_lock`, so for the durable part of a running job or for an
    /// install, and trims the WAL to the checkpoint the superblock pairs. If the
    /// journal is still at the margin, it checkpoints inline. Without a checkpoint
    /// spawner that is the only path.
    ///
    /// Diagnostic-only outcome: a failure is deliberately not surfaced as control
    /// flow, the prepare being replicated must proceed to its append regardless
    /// (see the phantom-op comment at the call site). A job that failed during the
    /// wait also skips the inline attempt, so that prepare appends into the margin
    /// and the next one retries.
    pub(super) async fn checkpoint_if_needed(&self, consensus: &VsrConsensus<B, P>, journal: &J) {
        let Some(coordinator) = &self.coordinator else {
            return;
        };
        if !coordinator.should_checkpoint(journal) {
            return;
        }
        // An unproven disk publishes nothing, yet the checkpoint its superblock
        // already pairs is durable, so the WAL may still drain to it.
        let verified = self.applied_frontier.storage_verified();
        let failed_jobs = coordinator.failed_jobs.get();
        let wait_started = Instant::now();
        // In-process submits each run on their own task, so several can reach the
        // margin together. Under the lock the later ones find the margin restored
        // by the first and coalesce away.
        let _checkpoint = self.checkpoint_lock.acquire().await;
        let lock_wait = wait_started.elapsed();
        if verified {
            self.pair_checkpoint_at_commit(consensus, coordinator).await;
        }
        self.trim_to_superblock_checkpoint(
            consensus,
            journal,
            coordinator,
            lock_wait,
            CheckpointTrimmer::Margin,
        )
        .await;
        if !verified
            || !coordinator.should_checkpoint(journal)
            || coordinator.failed_jobs.get() != failed_jobs
        {
            return;
        }

        let capture_started = Instant::now();
        let Some(capture) = self.capture_checkpoint(consensus, coordinator) else {
            return;
        };
        let checkpoint_op = capture.sequence_number;
        let Some(timings) = self
            .persist_checkpoint(
                consensus,
                coordinator,
                capture,
                capture_started.elapsed(),
                CheckpointOrigin::Inline,
            )
            .await
        else {
            return;
        };
        #[cfg(test)]
        if checkpoint_boundary(CheckpointBoundary::SuperblockWritten).is_err() {
            return;
        }
        coordinator.activation_retry.set(None);
        coordinator
            .untrimmed_timings
            .set(Some((checkpoint_op, timings)));
        self.drain_checkpointed_prefix(
            consensus,
            journal,
            coordinator,
            checkpoint_op,
            lock_wait,
            CheckpointTrimmer::Margin,
        )
        .await;
    }

    /// Start a checkpoint job once half the WAL committed above the checkpoint the
    /// superblock pairs. Runs right after `advance_commit_min`, with no await in
    /// between, so the capture belongs to that commit.
    ///
    /// Counts committed ops, not journaled ones: a lagging backup that counted its
    /// WAL would stay over the threshold after each job. The journaled ops are the
    /// margin path's concern, so at the margin no job starts. Nor during a state
    /// transfer: its install waits for a running job's write on the shard-0 pump.
    ///
    /// A listed segment file that did not read starts the job at the next
    /// commit, below that threshold. Each root lists the file until this job
    /// writes every stream to new files, and a boot or a state transfer offer
    /// is refused until then. Every other condition holds this job back too.
    ///
    /// A job that starts below the threshold sets the retry distance of a
    /// failed job, see [`CHECKPOINT_JOB_RETRY_DIVISOR`], also when it
    /// succeeds. A read fault that lasts sets the flag again after each such
    /// job, and each one writes every stream. So the distance also spaces the
    /// jobs that an unreadable listed file starts.
    pub(super) fn start_checkpoint_job_if_due(&self, consensus: &VsrConsensus<B, P>, journal: &J) {
        self.start_checkpoint_job(consensus, journal, false);
    }

    /// Ask for a checkpoint covering a committed activation barrier and
    /// return whether the local superblock already pairs such a checkpoint.
    pub fn release_activation_checkpoint_ready(&self, barrier_op: u64) -> bool {
        let (Some(consensus), Some(journal), Some(coordinator)) =
            (&self.consensus, &self.journal, &self.coordinator)
        else {
            return false;
        };
        if coordinator.superblock_checkpoint_op.get() >= barrier_op {
            return true;
        }
        if consensus.commit_min() >= barrier_op
            && coordinator
                .activation_retry
                .get()
                .is_none_or(|(deadline, _)| consensus.message_bus().monotonic_now() >= deadline)
        {
            self.start_checkpoint_job(consensus, journal, true);
        }
        false
    }

    fn start_checkpoint_job(&self, consensus: &VsrConsensus<B, P>, journal: &J, force: bool) {
        if !self.applied_frontier.storage_verified() {
            return;
        }
        let Some(coordinator) = &self.coordinator else {
            return;
        };
        let Some(slot_count) = journal.handle().slot_count() else {
            return;
        };
        let commit_min = consensus.commit_min();
        let committed = commit_min.saturating_sub(coordinator.superblock_checkpoint_op.get());
        let below_threshold = committed < slot_count as u64 / CHECKPOINT_JOB_TRIGGER_DIVISOR;
        if (!force
            && ((below_threshold && !coordinator.listed_segment_unreadable.get())
                || commit_min < coordinator.job_retry_op.get()
                || coordinator.should_checkpoint(journal)))
            || consensus.is_transferring()
        {
            return;
        }
        let Some(spawner) = self.checkpoint_spawner.borrow().as_ref().map(Rc::clone) else {
            return;
        };
        // Held by a running job or by an install.
        let Some(lease) = self.checkpoint_lock.try_acquire_owned() else {
            return;
        };
        let capture_started = Instant::now();
        let retry_pairing = force
            && coordinator.checkpoint_unpaired()
            && coordinator.last_checkpoint().0 == commit_min;
        let capture = if retry_pairing {
            None
        } else if let Some(capture) = self.capture_checkpoint(consensus, coordinator) {
            Some(capture)
        } else {
            if force {
                coordinator.back_off_activation_checkpoint(consensus.message_bus().monotonic_now());
            }
            lease.release();
            return;
        };
        if below_threshold {
            coordinator.hold_next_job_back(commit_min, slot_count as u64);
        }
        spawner(CheckpointJob {
            lease,
            capture,
            capture_time: capture_started.elapsed(),
            // After the capture, which dropped the cache: only a shard that
            // serves an offer holds one now, and no offer is built before the
            // superblock write of this job.
            keeps_wal: self.offer_needs_wal_above(journal.handle().snapshot_op()),
        });
    }

    /// Make a captured checkpoint durable, then trim the WAL to it. The server
    /// spawns this on shard 0 through [`Self::set_checkpoint_spawner`].
    ///
    /// The job trims nothing when a requester held an offer of the replaced
    /// snapshot at the capture. That requester installs the snapshot and then
    /// repairs from the op after it, also when its offer expires during the
    /// writes of this job. A trim past that op sends it into another transfer,
    /// and under a steady load into one after the other. The trim falls to the
    /// margin, which the journal reaches before the next job is due: that trim
    /// is short, and it bounds the time that the requester has.
    ///
    /// The job holds its lease of `checkpoint_lock` through the snapshot and
    /// superblock writes and releases it before it waits for `journal_gate`. A margin
    /// waiter holds that gate while it waits for the lock, so the job never waits
    /// for the gate while holding the lock.
    ///
    /// Then the job merges segment files, see
    /// `SnapshotCoordinator::merge_segments`, unless its checkpoint failed. A
    /// merge after a failed checkpoint would write its outputs to the disk
    /// that just refused a write, and again after each retry. The merge holds
    /// neither the lock nor the gate, so it can take long. The margin path
    /// never merges: it holds `journal_gate`.
    pub async fn run_checkpoint_job(&self, job: CheckpointJob) {
        if !self.persist_checkpoint_job(job).await {
            return;
        }
        if let (Some(consensus), Some(coordinator)) =
            (self.consensus.as_ref(), self.coordinator.as_ref())
        {
            coordinator
                .merge_segments(consensus.message_bus(), consensus.replica())
                .await;
        }
    }

    /// The durable part and the trim of [`Self::run_checkpoint_job`]. Returns
    /// whether the checkpoint is durable, also when another path trims to it.
    async fn persist_checkpoint_job(&self, job: CheckpointJob) -> bool {
        let CheckpointJob {
            lease,
            capture,
            capture_time,
            keeps_wal,
        } = job;
        let (Some(consensus), Some(journal), Some(coordinator)) = (
            self.consensus.as_ref(),
            self.journal.as_ref(),
            self.coordinator.as_ref(),
        ) else {
            lease.release();
            return false;
        };
        let checkpoint_op = capture.as_ref().map_or_else(
            || coordinator.last_checkpoint().0,
            |capture| capture.sequence_number,
        );
        let persisted = if let Some(capture) = capture {
            let timings = self
                .persist_checkpoint(
                    consensus,
                    coordinator,
                    capture,
                    capture_time,
                    CheckpointOrigin::Job,
                )
                .await;
            if let Some(timings) = timings {
                coordinator
                    .untrimmed_timings
                    .set(Some((checkpoint_op, timings)));
            }
            timings.is_some()
        } else {
            self.pair_checkpoint_at_commit(consensus, coordinator).await;
            coordinator.superblock_checkpoint_op.get() >= checkpoint_op
        };
        if !persisted {
            let slot_count = journal.handle().slot_count().unwrap_or(0);
            coordinator.record_failed_job(consensus.commit_min(), slot_count as u64);
            coordinator.back_off_activation_checkpoint(consensus.message_bus().monotonic_now());
            lease.release();
            return false;
        }
        coordinator.activation_retry.set(None);
        lease.release();
        #[cfg(test)]
        if checkpoint_boundary(CheckpointBoundary::SuperblockWritten).is_err() {
            return true;
        }
        if keeps_wal {
            return true;
        }

        let _trim = self.announce_checkpoint_trim();
        let wait_started = Instant::now();
        let _journal_writes = self.journal_gate.acquire().await;
        // Margin waiters and installs take `journal_gate` first, so only a newer job
        // can hold the lock here. It trims further itself, and a trim here would
        // mark its pending checkpoint complete.
        let Some(_checkpoint) = self.checkpoint_lock.try_acquire() else {
            return true;
        };
        self.trim_to_superblock_checkpoint(
            consensus,
            journal,
            coordinator,
            wait_started.elapsed(),
            CheckpointTrimmer::Job,
        )
        .await;
        true
    }

    /// Capture a checkpoint at `commit_min`, or `None` when none is due. The caller
    /// holds `checkpoint_lock`.
    fn capture_checkpoint(
        &self,
        consensus: &VsrConsensus<B, P>,
        coordinator: &SnapshotCoordinator<M>,
    ) -> Option<MetadataCapture> {
        // Use commit_min (locally executed), not commit_max. WAL entries
        // between commit_min+1 and commit_max haven't been applied to the
        // state machine yet, draining them would lose data on crash.
        let snap_op = consensus.commit_min();
        let checkpoint = coordinator.last_checkpoint();
        // The snapshot of the last checkpoint is durable. A second capture of
        // its op gets another `created_at`, so another checksum, and replaces
        // that snapshot. A superblock write may pair the first one on disk, also
        // a write that reported an error. A crash before the next superblock
        // write then leaves a pairing that recovery refuses. So a pending
        // checkpoint retries its superblock write and its trim, never its
        // capture.
        if snap_op <= checkpoint.0 {
            return None;
        }
        // A transferred table may include replies above the restored STM floor.
        // Recovery must never replay that interval against its later protection.
        if snap_op < self.client_table_frontier.get() {
            return None;
        }
        coordinator.checkpoint_pending.set(true);
        // An offer whose read is in flight holds the file that this checkpoint
        // replaces and trims past.
        self.clear_state_transfer_offer_cache();
        // Stamp created_at from the injected consensus clock (seed-derived
        // under the simulator), not the wall clock, so replayed snapshots are
        // byte-identical.
        let created_at = consensus.clock_realtime_micros();
        let client_table = self.client_table.borrow().to_snapshot();
        let change_log = self.change_log.snapshot();
        #[cfg(test)]
        if checkpoint_boundary(CheckpointBoundary::TableCaptured).is_err() {
            return None;
        }
        match coordinator.capture(
            &*self.mux_stm,
            snap_op,
            created_at,
            Some(client_table),
            change_log,
        ) {
            Ok(capture) => Some(capture),
            Err(e) => {
                error!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    checkpoint_op = snap_op,
                    error = %e,
                    "checkpoint snapshot capture failed"
                );
                None
            }
        }
    }

    /// Persist `capture`, then durably record its pairing in the superblock.
    /// Returns the step timings, or `None` after a logged failure. The caller holds
    /// `checkpoint_lock`.
    ///
    /// Durability ordering, must not be reordered: persist the snapshot, durably
    /// record the `(checkpoint_op, checksum, commit_max)` pairing in the superblock,
    /// THEN drain the snapshotted prefix from the WAL. A crash before the superblock
    /// write recovers the prior checkpoint with the WAL intact; a crash after it
    /// recovers the new one. Draining before the superblock points at the new
    /// snapshot could strand committed ops on a crash. A failure leaves the
    /// checkpoint pending, so a later attempt retries it from the top.
    async fn persist_checkpoint(
        &self,
        consensus: &VsrConsensus<B, P>,
        coordinator: &SnapshotCoordinator<M>,
        capture: MetadataCapture,
        capture_time: Duration,
        origin: CheckpointOrigin,
    ) -> Option<CheckpointTimings> {
        let checkpoint_op = capture.sequence_number;
        let write_started = Instant::now();
        // The margin path holds `journal_gate`, so each append would wait for
        // each removal. The next job removes the files instead. Without a
        // spawner no job runs, and the files would stay until the next boot.
        let leftovers_wait_for_job =
            origin == CheckpointOrigin::Inline && self.checkpoint_spawner.borrow().is_some();
        // Boxed, so that no caller of a commit holds the encoders of the write inline.
        let persisted =
            Box::pin(coordinator.persist_capture(capture, leftovers_wait_for_job)).await;
        // Also on an error, which can come after the rename.
        self.clear_state_transfer_offer_cache();
        let write = write_started.elapsed();
        let (checksum, sizes) = match persisted {
            Ok(persisted) => persisted,
            Err(e) => {
                error!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    checkpoint_op,
                    error = %e,
                    "checkpoint snapshot persist failed"
                );
                return None;
            }
        };

        let superblock_started = Instant::now();
        if let Some(superblock) = self.superblock.as_ref() {
            // `persist_capture` already recorded the new pairing on the coordinator, so
            // `write_superblock` picks it up from there. A view persist that interleaves
            // between those two steps writes the same new pairing, which only makes it
            // durable sooner.
            debug_assert_eq!(
                coordinator.last_checkpoint(),
                (checkpoint_op, checksum),
                "the checkpoint's pairing must be what the superblock write records"
            );
            let _superblock = self.superblock_lock.acquire().await;
            if !self.write_superblock(consensus, superblock.as_ref()).await {
                error!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    checkpoint_op,
                    "checkpoint superblock write failed; withholding WAL drain"
                );
                return None;
            }
        } else {
            coordinator.superblock_checkpoint_op.set(checkpoint_op);
        }
        Some(CheckpointTimings {
            origin,
            capture: capture_time,
            write,
            superblock: superblock_started.elapsed(),
            sizes,
        })
    }

    /// Write the superblock again for a checkpoint at `commit_min` whose earlier
    /// write failed. No capture replaces the snapshot of that op, see
    /// [`Self::capture_checkpoint`], so this write is its retry. A checkpoint
    /// below `commit_min` is left to the next capture. The caller holds
    /// `checkpoint_lock`.
    async fn pair_checkpoint_at_commit(
        &self,
        consensus: &VsrConsensus<B, P>,
        coordinator: &SnapshotCoordinator<M>,
    ) {
        if !coordinator.checkpoint_pending.get()
            || !coordinator.checkpoint_unpaired()
            || coordinator.last_checkpoint().0 != consensus.commit_min()
        {
            return;
        }
        let Some(superblock) = self.superblock.as_ref() else {
            return;
        };
        let _superblock = self.superblock_lock.acquire().await;
        if !self.write_superblock(consensus, superblock.as_ref()).await {
            error!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                checkpoint_op = coordinator.last_checkpoint().0,
                "checkpoint superblock write failed again; withholding WAL drain"
            );
        }
    }

    /// Trim the WAL to the checkpoint the superblock pairs, if the floor is still
    /// below it. The caller holds `journal_gate` and `checkpoint_lock`.
    async fn trim_to_superblock_checkpoint(
        &self,
        consensus: &VsrConsensus<B, P>,
        journal: &J,
        coordinator: &SnapshotCoordinator<M>,
        gate_wait: Duration,
        trimmed_by: CheckpointTrimmer,
    ) {
        let checkpoint_op = coordinator.superblock_checkpoint_op.get();
        // A failed install can leave the pairing ahead of the applied state, and a
        // drain there would remove this replica's commit point.
        if checkpoint_op > consensus.commit_min() {
            return;
        }
        let Some(drain_to) = checkpoint_op.checked_sub(1) else {
            return;
        };
        if journal.handle().snapshot_op() >= drain_to {
            // An install trims by itself. Nothing is left of a checkpoint that
            // is paired and trimmed.
            if coordinator.last_checkpoint().0 == checkpoint_op {
                coordinator.checkpoint_pending.set(false);
            }
            return;
        }
        self.drain_checkpointed_prefix(
            consensus,
            journal,
            coordinator,
            checkpoint_op,
            gate_wait,
            trimmed_by,
        )
        .await;
    }

    /// Drain the WAL below `checkpoint_op`, whose pairing is durable, and log the
    /// checkpoint as completed. The caller holds `journal_gate` and `checkpoint_lock`.
    async fn drain_checkpointed_prefix(
        &self,
        consensus: &VsrConsensus<B, P>,
        journal: &J,
        coordinator: &SnapshotCoordinator<M>,
        checkpoint_op: u64,
        gate_wait: Duration,
        trimmed_by: CheckpointTrimmer,
    ) {
        let trim_started = Instant::now();
        let drained = coordinator.drain(journal, checkpoint_op).await;
        // On the error path too: a drain that fails part-way still removed
        // whatever it reached, and a snapshot left offering those bodies strands
        // the peer that picks this replica as a repair source.
        consensus.note_journal_mutation();
        if let Err(e) = drained {
            error!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                checkpoint_op,
                error = %e,
                "checkpoint WAL drain failed"
            );
            return;
        }
        if coordinator.last_checkpoint().0 == checkpoint_op {
            coordinator.checkpoint_pending.set(false);
        }

        #[cfg(test)]
        if checkpoint_boundary(CheckpointBoundary::WalDrained).is_err() {
            return;
        }
        let timings = coordinator
            .untrimmed_timings
            .take()
            .filter(|(op, _)| *op == checkpoint_op)
            .map_or_else(CheckpointTimings::default, |(_, timings)| timings);
        #[cfg(test)]
        {
            COMPLETED_CHECKPOINTS.set(COMPLETED_CHECKPOINTS.get() + 1);
            LAST_COMPLETED_CHECKPOINT.set(Some((timings.origin, trimmed_by)));
            LAST_COMPLETED_SIZES.set(Some(timings.sizes));
        }
        // Info, not debug: checkpoints are rare and change what a restart can
        // recover locally, and spec tests pin checkpoint placement by grepping
        // this line off stdout at the default `info` level
        // (`metadata_checkpoint_restart`, `metadata_changes`).
        info!(
            target: "iggy.metadata.diag",
            plane = "metadata",
            replica_id = consensus.replica(),
            checkpoint_op,
            origin = %timings.origin,
            trimmed_by = %trimmed_by,
            capture = ?timings.capture,
            write = ?timings.write,
            superblock = ?timings.superblock,
            trim = ?trim_started.elapsed(),
            gate_wait = ?gate_wait,
            changed_streams = timings.sizes.changed_streams,
            segment_bytes = timings.sizes.segment_bytes,
            root_bytes = timings.sizes.root_bytes,
            listed_segments = timings.sizes.listed_segments,
            "forced checkpoint completed"
        );
    }
}

impl<M> SnapshotCoordinator<M> {
    /// Back off job starts after a job failed with `commit_min` committed.
    /// Counted from the failure, not from the capture: the commits during a
    /// slow write would otherwise use the backoff up.
    fn record_failed_job(&self, commit_min: u64, slot_count: u64) {
        self.failed_jobs.set(self.failed_jobs.get() + 1);
        self.hold_next_job_back(commit_min, slot_count);
    }

    fn back_off_activation_checkpoint(&self, now: Instant) {
        let delay = self
            .activation_retry
            .get()
            .map_or(Duration::from_millis(250), |(_, previous)| {
                (previous * 2).min(Duration::from_secs(30))
            });
        self.activation_retry.set(Some((now + delay, delay)));
    }

    /// Let no job start until `slot_count / CHECKPOINT_JOB_RETRY_DIVISOR`
    /// more ops are committed above `commit_min`.
    fn hold_next_job_back(&self, commit_min: u64, slot_count: u64) {
        self.job_retry_op
            .set(commit_min.saturating_add(slot_count / CHECKPOINT_JOB_RETRY_DIVISOR));
    }
}
