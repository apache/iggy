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
    CommitPhase, ConsumerOffsetAction, ConsumerOffsetPlan, IggyPartition, PartitionShutdownPhase,
    PendingCheckpoint, PendingPartitionTransition, PendingWireActions, QuarantinePhase,
    SuperblockIntent, checkpoint_policy::CheckpointTrigger, peek_operation,
};
use crate::PartitionsConfig;
use crate::journal::BodyPosition;
use crate::persistence::{
    FileSyncBarrier, PartitionPersistence, PersistenceCompletion, PersistenceNotifier,
};
use crate::producer_state::{ProducerEntry, ProducerTable};
use crate::segment::SegmentLocation;
use crate::types::FatalCommit;
use consensus::{ClientTable, Consensus, Sequencer, VsrConsensus};
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{ConsumerKind, IggyError};
use journal::Journal;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::disk_io::DiskIo;
use server_common::iobuf::Frozen;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;
use tracing::{error, warn};

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The VSR consensus that orders this partition's operations.
    #[must_use]
    pub const fn consensus(&self) -> &VsrConsensus<B> {
        &self.consensus
    }

    pub(crate) const fn consensus_mut(&mut self) -> &mut VsrConsensus<B> {
        &mut self.consensus
    }

    /// Whether this replica left storage recovery since a previous call found
    /// it recovering. Each exit answers true once.
    pub const fn take_storage_recovery_exit(&self) -> bool {
        let recovering = self.consensus.is_storage_recovering();
        self.storage_recovery_seen.replace(recovering) && !recovering
    }

    /// Borrowed iterator over the committed producer table, ascending by
    /// producer id.
    pub(crate) fn producer_entries_iter(&self) -> impl Iterator<Item = (u64, &ProducerEntry)> {
        self.producers.entries()
    }

    /// The committed producer table, ascending by producer id, as a
    /// checkpoint or a transfer offer carries it.
    pub(crate) fn producer_entries(&self) -> Vec<(u64, ProducerEntry)> {
        self.producer_entries_iter()
            .map(|(producer_id, entry)| (producer_id, *entry))
            .collect()
    }

    /// Replace the committed producer table with the one a checkpoint or a
    /// transfer carried.
    pub(crate) fn restore_producers(&mut self, entries: Vec<(u64, ProducerEntry)>) {
        self.install_producers(ProducerTable::from_entries(entries));
    }

    pub(super) fn install_producers(&mut self, producers: ProducerTable) {
        self.producers = producers;
        self.stats.set_has_producers(self.holds_producers());
    }

    /// This group's dedup slice. Read at admission to classify a request,
    /// written only from the commit path.
    #[must_use]
    pub(crate) const fn dedup(&self) -> &ClientTable {
        &self.dedup
    }

    /// Mutable slice, for the commit path and state-transfer install.
    pub(crate) const fn dedup_mut(&mut self) -> &mut ClientTable {
        &mut self.dedup
    }

    /// Size the dedup slice to `[partition] dedup_clients_max`. Boot-only:
    /// `set_capacity` replaces the table rather than evicting into the new
    /// bound, and panics if the slice already holds an entry. Config
    /// validation rejects a zero cap before it can reach here.
    pub fn set_dedup_clients_max(&mut self, clients_max: usize) {
        self.dedup.set_capacity(clients_max);
    }

    /// Set the per-kind durable consumer-offset limit for this partition.
    pub fn set_consumer_offsets_max(&mut self, offsets_max: usize) {
        for capacity in &self.consumer_offset_capacities {
            capacity.set_limit(offsets_max);
        }
    }

    pub(crate) fn set_persistence_notifier(&self, notifier: PersistenceNotifier) {
        if let Some(persistence) = &self.persistence {
            persistence.set_notifier(notifier);
        }
    }

    /// Marks the I/O of this partition as deleting and returns the handle
    /// that drains it.
    pub fn capture_teardown(&self) -> crate::PartitionTeardown {
        let teardown = self.teardown_handle();
        teardown.delete();
        teardown
    }

    pub(crate) fn teardown_handle(&self) -> crate::PartitionTeardown {
        crate::PartitionTeardown {
            io: Rc::clone(&self.io_active),
            persistence: self.persistence.clone(),
            offset_files: Rc::clone(&self.workerless_offset_files),
        }
    }

    /// Starts to quarantine this partition at `frontier`, unless a quarantine
    /// already runs, drops a superblock write that is not final, and retires
    /// the I/O lane.
    pub fn begin_quarantine(&mut self, frontier: u64) {
        self.cancel_primary_transfer(crate::iggy_partition::TransferCancel::Quarantine);
        if self
            .superblock_intent
            .get()
            .is_some_and(|intent| !intent.final_write())
        {
            self.superblock_intent.set(None);
        }
        if !matches!(
            self.transition,
            Some(PendingPartitionTransition::Quarantine { .. })
        ) {
            self.transition = Some(PendingPartitionTransition::Quarantine {
                frontier,
                drain: None,
                phase: QuarantinePhase::Drain,
            });
        }
        self.io_active.retire();
        self.notify_io();
    }

    #[expect(
        clippy::expect_used,
        reason = "the branch above stores a drain when the quarantine has none"
    )]
    pub(super) async fn drive_quarantine_io(&mut self) -> crate::PartitionIoStep {
        let Some(PendingPartitionTransition::Quarantine {
            frontier,
            mut drain,
            mut phase,
        }) = self.transition.take()
        else {
            return crate::PartitionIoStep::Pending;
        };
        let mut step = crate::PartitionIoStep::Progress;
        match phase {
            QuarantinePhase::Drain => {
                self.pending_commit = None;
                self.materialization = None;
                self.no_ack.clear();
                self.workerless_offset_files.clear();
                if let Some(persistence) = &self.persistence {
                    let now = self.consensus.message_bus().monotonic_now();
                    if drain.is_none() {
                        persistence.retire();
                        drain = Some(persistence.begin_drain(now));
                    }
                    match persistence
                        .observe_drain(drain.as_ref().expect("quarantine drain exists"), now)
                    {
                        Ok(true) => phase = QuarantinePhase::Frontier,
                        Ok(false) => step = crate::PartitionIoStep::Pending,
                        Err(error) => phase = QuarantinePhase::Done(Err(error)),
                    }
                } else {
                    phase = QuarantinePhase::Frontier;
                }
            }
            QuarantinePhase::Frontier => match self
                .transition_superblock(SuperblockIntent::Quarantine(frontier))
                .await
            {
                crate::PartitionIoVerdict::Pending => step = crate::PartitionIoStep::Pending,
                crate::PartitionIoVerdict::Ready => phase = QuarantinePhase::Files,
                crate::PartitionIoVerdict::Failed => {
                    if self.has_io_dispatcher() {
                        step = crate::PartitionIoStep::Pending;
                    } else {
                        error!(
                            target: "partitions::iggy_partition",
                            namespace_raw = self.namespace().inner(),
                            "quarantine frontier write failed; refusing to move files with a stale frontier"
                        );
                        phase = QuarantinePhase::Done(Err(std::io::Error::other(
                            "quarantine frontier write failed",
                        )));
                    }
                }
            },
            QuarantinePhase::Files => {
                if self.partition_dir.is_none() {
                    phase = QuarantinePhase::Done(Ok(None));
                } else {
                    match self.io_plan(crate::PartitionIoContinuation::Quarantine) {
                        Ok(ready) => step = ready,
                        Err(error) => {
                            phase = QuarantinePhase::Done(Err(std::io::Error::other(error)));
                        }
                    }
                }
            }
            QuarantinePhase::Submitted => step = crate::PartitionIoStep::Pending,
            QuarantinePhase::Done(outcome) => {
                self.maintenance.shutdown = Some(PartitionShutdownPhase::Complete);
                return crate::PartitionIoStep::QuarantineFinished(outcome);
            }
        }
        self.transition = Some(PendingPartitionTransition::Quarantine {
            frontier,
            drain,
            phase,
        });
        step
    }

    /// # Errors
    /// Returns an error if durable prepare history cannot be opened or replayed.
    pub async fn open_persistence(&mut self) -> Result<(), IggyError> {
        self.open_persistence_with_capacity(
            journal::partition_journal::PARTITION_WAL_BYTES_MAX,
            Duration::ZERO,
        )
        .await
    }

    /// # Errors
    /// Returns an error if durable prepare history cannot be opened or replayed.
    pub async fn open_persistence_with_capacity(
        &mut self,
        capacity: u64,
        group_commit_delay: Duration,
    ) -> Result<(), IggyError> {
        self.open_persistence_with_recovered(capacity, group_commit_delay, None)
            .await
    }

    /// Open prepare history for every disk partition, including replicated topics.
    ///
    /// `prepares-{created_revision}/` holds `prepares-{generation}.wal`, the
    /// published `frontier`, and `segment-{generation}-{start_offset}.log` hard
    /// links retaining message bodies. In both I/O modes a replicated send
    /// can be acknowledged while its WAL write is queued.
    /// Persisted messages, persisted consumer offsets and session retirement request
    /// sync barriers; checkpoints also sync before reclaiming history.
    ///
    /// A supplied WAL has already had its receipt checkpoint restored before
    /// segment recovery. Pass its recovered prepares unchanged so replay can
    /// reuse the WAL's verification of segment bodies.
    ///
    /// # Errors
    /// Returns an error if durable history cannot be opened, migrated, or replayed.
    pub async fn open_persistence_with_recovered(
        &mut self,
        capacity: u64,
        group_commit_delay: Duration,
        recovered: Option<(Rc<PartitionPersistence>, Vec<Message<PrepareHeader>>)>,
    ) -> Result<(), IggyError> {
        self.open_persistence_on(
            &crate::WalStorage::new(self.disk_io()),
            capacity,
            group_commit_delay,
            recovered,
            #[cfg(feature = "simulator")]
            None,
        )
        .await
    }

    /// Attach the WAL on the storage that supplied the segments and receipts.
    /// A recovered WAL already had its receipt checkpoint restored before segment recovery.
    ///
    /// # Errors
    /// Returns an error if durable history cannot be opened, migrated or replayed.
    pub async fn open_persistence_with_storage(
        &mut self,
        storage: &crate::WalStorage,
        capacity: u64,
        group_commit_delay: Duration,
        recovered: Option<(Rc<PartitionPersistence>, Vec<Message<PrepareHeader>>)>,
    ) -> Result<(), IggyError>
    where
        B: Clone + 'static,
    {
        #[cfg(feature = "simulator")]
        // Inline installs also need the injected clock for offset retries.
        let runtime = (!group_commit_delay.is_zero()
            || matches!(storage, crate::WalStorage::Injected(_)))
        .then(|| Rc::new(self.consensus.message_bus().clone()) as Rc<dyn crate::ReadRuntime>);
        self.open_persistence_on(
            storage,
            capacity,
            group_commit_delay,
            recovered,
            #[cfg(feature = "simulator")]
            runtime,
        )
        .await
    }

    async fn open_persistence_on(
        &mut self,
        storage: &crate::WalStorage,
        capacity: u64,
        group_commit_delay: Duration,
        recovered: Option<(Rc<PartitionPersistence>, Vec<Message<PrepareHeader>>)>,
        #[cfg(feature = "simulator")] runtime: Option<Rc<dyn crate::ReadRuntime>>,
    ) -> Result<(), IggyError> {
        let partition_directory = self
            .partition_dir
            .as_ref()
            .ok_or(IggyError::CannotReadFile)?;
        let directory = std::path::Path::new(partition_directory)
            .join(format!("prepares-{}", self.created_revision()));
        if recovered.is_none()
            && (self.consensus.replica_count() > 1 || self.consensus.is_learner())
            && !self.consensus.recovery_election_allowed()
        {
            PartitionPersistence::fence_missing_history_with_storage(storage, &directory, self.created_revision())
                .await
                .map_err(|error| {
                    warn!(target: "partitions::iggy_partition", %error, "cannot fence missing partition prepare history");
                    IggyError::CannotSyncFile
                })?;
        }
        self.materialization_missing = crate::state_transfer::missing_with_storage(
            storage,
            partition_directory,
            self.created_revision(),
        )
        .await
        .map_err(|error| {
            warn!(target: "partitions::iggy_partition", %error, "cannot read the recovery fence of missing partition files");
            IggyError::CannotReadFile
        })?;
        self.ensure_materialization_recovery();
        let restore_receipts = recovered.is_none();
        let (persistence, mut prepares) = if let Some(recovered) = recovered {
            recovered
        } else {
            PartitionPersistence::open_with_timer(
                &directory,
                self.namespace().inner(),
                self.created_revision(),
                storage,
                capacity,
                self.runtime_options
                    .preallocate_segments
                    .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS),
                |timeout| self.consensus.message_bus().sleep(timeout),
            )
            .await
            .map_err(|error| {
                warn!(target: "partitions::iggy_partition", %error, "cannot open partition prepare WAL");
                IggyError::CannotReadFile
            })?
        };
        #[cfg(feature = "simulator")]
        if let Some(runtime) = runtime {
            persistence.set_group_commit_runtime(runtime);
        }
        persistence.set_group_commit_delay(group_commit_delay);
        if restore_receipts {
            self.restore_retry_checkpoint_with_storage(storage, persistence.checkpoint_op())
                .await
                .map_err(|error| {
                    warn!(target: "partitions::iggy_partition", %error, checkpoint_op = persistence.checkpoint_op(), "cannot restore partition retry protection");
                    IggyError::StateFileCorrupted
                })?;
        }
        self.enable_segment_persistence(&persistence).await?;
        self.restore_certified_log_view(&persistence, &mut prepares)
            .await?;
        if !self.materialization_missing && persistence.recovered_frontier() {
            self.consensus.set_recovery_election_allowed(true);
        }
        self.workerless_offset_files.clear();
        let checkpoint = persistence.checkpoint_op();
        let head = persistence.head();
        if self.materialization_missing {
            persistence.track_unreplayed_messages(&prepares)?;
            self.unreplayed_commit = persistence.prepare_commit(&prepares);
            self.log
                .journal_mut()
                .inner
                .track_replay(&persistence, &prepares);
            self.persistence = Some(persistence);
            self.report_wal_backlog_to_reserve();
            self.consensus.resume_adopted_view();
            return Ok(());
        }
        let commit = persistence.replay_commit(&prepares, self.consensus.replica_count());
        self.replay_recovered_prepares(persistence, prepares, checkpoint, head, commit)
            .await
    }

    /// Opens segment storage at the active segment, so sends write their bodies
    /// there, and waits until the persistence worker drains.
    async fn enable_segment_persistence(
        &self,
        persistence: &Rc<PartitionPersistence>,
    ) -> Result<(), IggyError> {
        if self.materialization_missing {
            // An empty roster can clear the fence without an install. If the
            // segment has no body writer, the WAL must handle the first append.
            // Never adopt existing bodies while their history is unproven.
            let wal_owned = self.disk_io() == DiskIo::Direct
                || (matches!(self.log.messages_writers().as_slice(), [None])
                    && matches!(self.log.index_writers().as_slice(), [Some(_)]));
            let initial = matches!(self.log.segments().as_slice(), [segment]
                if segment.start_offset == 0 && segment.size.as_bytes_u64() == 0);
            if !wal_owned || persistence.head() != 0 || !initial {
                return Ok(());
            }
        }
        let segment = self.log.active_segment();
        let length = segment.size.as_bytes_u64();
        let initial = journal::partition_journal::SegmentPosition {
            start_offset: segment.start_offset,
            length,
            next_offset: if length == 0 {
                segment.start_offset
            } else {
                segment
                    .end_offset
                    .checked_add(1)
                    .ok_or(IggyError::CannotReadFile)?
            },
            first_timestamp: segment.start_timestamp,
        };
        let (max_size, max_age) = (
            segment.max_size.as_bytes_u64(),
            self.effective_segment_max_age(),
        );
        // Before WAL replay, only the restored reservation can move the append
        // point past the committed frontier. A newly enabled WAL must remember it.
        let initial_reserved = length == 0
            && initial.start_offset == self.mint_frontier()
            && initial.start_offset == self.durable_offset_reserved.get()
            && initial.start_offset > self.offset_frontier();
        persistence.enable_segment_storage_at(
            initial,
            max_size,
            max_age,
            self.segment_bodies(),
            initial_reserved,
        );
        if persistence.start() {
            self.consensus
                .message_bus()
                .spawn(Rc::clone(persistence).run());
        }
        persistence
            .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
            .await
            .map_err(|error| {
                warn!(target: "partitions::iggy_partition", %error, "cannot enable partition segment persistence");
                IggyError::CannotSyncFile
            })
    }

    /// Replays the recovered `prepares` into the journal and the partition
    /// state, restores the commit state through `head`, and installs
    /// `persistence`.
    async fn replay_recovered_prepares(
        &mut self,
        persistence: Rc<PartitionPersistence>,
        prepares: Vec<Message<PrepareHeader>>,
        checkpoint: u64,
        head: u64,
        commit: u64,
    ) -> Result<(), IggyError> {
        for message in prepares {
            let header = *message.header();
            if header.op == checkpoint {
                self.log.journal().inner.restore_checkpoint_prepare(
                    checkpoint,
                    message.into_frozen(),
                    persistence
                        .segment_reference(checkpoint)
                        .map(BodyPosition::from),
                )?;
                continue;
            }
            if header.operation == Operation::SendMessages {
                // The WAL verifies segment bodies on read or migration.
                // Sends left inline still need full validation here.
                self.append_stored_send_messages(message, Some(&persistence))
                    .await?;
            } else {
                let _: Frozen<4096> = self.apply_replicated_operation(message).await?;
            }
        }
        if persistence.holds_commands() {
            self.log.journal().inner.retain_commands_from(checkpoint);
        }
        self.forget_whole_end();
        if head > 0 {
            self.consensus.sequencer().set_sequence(head);
            if let Some(checksum) = persistence.checksum(head) {
                self.consensus.set_last_prepare_checksum(checksum);
            }
            self.consensus.restore_commit_state(checkpoint, commit);
            self.recovered_commit = commit;
        }
        self.observe_restored_timestamp(head);
        // Recovery can reuse completed writes whose last barrier was interrupted.
        // Include them once before reclaiming any recovered WAL history.
        for segment in self.log.segments() {
            persistence.mark_segment_dirty(segment.start_offset);
        }
        for kind in ConsumerKind::ALL {
            self.durable_consumer_offsets.with_entries(kind, |entries| {
                for consumer_id in entries.keys() {
                    persistence.mark_offset_dirty(kind.index(), *consumer_id, true);
                }
            });
        }
        self.log.journal_mut().inner.track_replay(&persistence, &[]);
        self.persistence = Some(persistence);
        self.report_wal_backlog_to_reserve();
        self.consensus.resume_adopted_view();
        Ok(())
    }

    /// An imported batch keeps its source timestamp, which can exceed the
    /// local time on the checkpoint command or the WAL head.
    pub(crate) fn observe_restored_timestamp(&self, op: u64) {
        let journal = self.log.journal();
        let head = journal
            .inner
            .repair_header(op)
            .map_or(0, |header| header.timestamp);
        let floor = self
            .log
            .segments()
            .iter()
            .map(|segment| segment.max_timestamp)
            .fold(head.max(journal.info.max_timestamp), u64::max);
        self.consensus.observe_prepare_timestamp(floor);
    }

    async fn restore_certified_log_view(
        &mut self,
        persistence: &Rc<PartitionPersistence>,
        prepares: &mut Vec<Message<PrepareHeader>>,
    ) -> Result<(), IggyError> {
        // New empty WALs carry view zero; positive certificates belong to recovered history.
        if !self.materialization_missing
            && self.recovered_log_view.is_none()
            && persistence.head() == 0
            && matches!(persistence.certified_log_view(), None | Some(0))
        {
            let _: bool = persistence.certify_log_view(self.consensus.log_view(), 0, 0);
            if persistence.start() {
                self.consensus
                    .message_bus()
                    .spawn(Rc::clone(persistence).run());
            }
            persistence
                .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
                .await
                .map_err(|_| IggyError::CannotSyncFile)?;
        }
        // Drop any uncertified higher-view tail above a preserved prefix
        // certificate directly on the reopened WAL before restoring `log_view`,
        // so no unacknowledged op of a newer view remains above the certified
        // view.
        let durable_commit = self
            .consensus
            .commit_min()
            .max(self.consensus.commit_max())
            .max(self.recovered_superblock_commit);
        if !self.materialization_missing
            && let Some((_, through)) = persistence.truncatable_certified_prefix(
                prepares,
                self.consensus.replica_count(),
                durable_commit,
            )
            && let Some(from_op) = through.checked_add(1)
        {
            persistence.truncate_from(from_op);
            if persistence.start() {
                self.consensus
                    .message_bus()
                    .spawn(Rc::clone(persistence).run());
            }
            persistence
                .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
                .await
                .map_err(|_| IggyError::CannotSyncFile)?;
            prepares.retain(|message| message.header().op <= through);
        }
        let epoch = self.consensus.configuration_epoch();
        let epoch_view = top_view_in_epoch(prepares.iter().map(Message::header).copied(), epoch);
        self.restore_recovered_log_view(persistence, !self.materialization_missing, epoch_view);
        Ok(())
    }

    /// Restores the log view that the WAL certifies, within
    /// [`WalViewBound`]. `epoch_view` is the highest view among the prepares
    /// of the configuration epoch of consensus that the WAL holds.
    pub(super) fn restore_recovered_log_view(
        &mut self,
        persistence: &PartitionPersistence,
        restore_certificate: bool,
        epoch_view: Option<u32>,
    ) {
        if restore_certificate {
            let wal_view = persistence.certified_head_view();
            let certified = wal_view.map(|view| {
                self.wal_view_bound
                    .restores(view, persistence.head(), epoch_view)
            });
            match certified {
                Some(view) if view >= self.consensus.log_view() => {
                    if view > self.consensus.view() {
                        self.consensus.set_view(view);
                    }
                    self.consensus.set_log_view(view);
                }
                _ => {
                    self.materialization_missing = true;
                    self.ensure_materialization_recovery();
                }
            }
        }
        self.recovered_unproven = persistence.head() > 0;
    }

    /// Whether the materialized history is missing, so only a state transfer
    /// can restore this partition.
    pub const fn requires_state_transfer(&self) -> bool {
        self.materialization_missing
    }

    /// A copy of a wider group that a prior process may have run, that waits
    /// for its history or that lost its storage counts only once fresh answers
    /// from its peers bound its view. See [`copy_has_prior_life`](super::copy_has_prior_life).
    pub fn fence_restarted_copy(&self, prior_life: bool) {
        let consensus = &self.consensus;
        if consensus.replica_count() > 1
            && (prior_life || self.requires_state_transfer() || consensus.is_storage_recovering())
        {
            consensus.require_recovery_view();
        }
    }

    /// Refreshes whether the recovered log is complete. While materialized
    /// history is missing and no state transfer runs, or a view change runs,
    /// it also stops recovery elections, probes the view, and waits for a
    /// state transfer when none started.
    pub fn ensure_materialization_recovery(&self) {
        self.refresh_recovered_log_complete();
        if self.materialization_missing
            && (self.consensus.state_transfer_stage() == consensus::StateTransferStage::Idle
                || self.consensus.status() == consensus::Status::ViewChange)
        {
            // Without a certified log this replica has nothing to elect on, and
            // the shard drops its votes, so an election after unanswered probes
            // only lifts its view above the primary that must answer them.
            self.consensus.set_recovery_election_allowed(false);
            self.consensus.begin_view_probe();
            if self.consensus.state_transfer_stage() == consensus::StateTransferStage::Idle {
                self.consensus.begin_state_transfer_await();
            }
        }
    }

    /// Applies a completion of the persistence worker: sends the acks it
    /// allows, reclaims the receipt checkpoints that the WAL checkpoint passed,
    /// resumes commits and wakes the I/O lane.
    pub async fn on_persistence_completed(
        &mut self,
        completion: PersistenceCompletion,
        config: &PartitionsConfig,
    ) {
        if !self
            .persistence
            .as_ref()
            .is_some_and(|persistence| persistence.accepts_completion(completion))
        {
            return;
        }
        self.drive_persistence().await;
        self.finish_retry_checkpoint().await;
        if self.consensus.is_normal()
            && !self.consensus.is_transferring()
            && self.consensus.commit_min() < self.consensus.commit_max()
        {
            self.commit_journal(config).await;
        }
        self.flush_held_by_checkpoint(config).await;
        self.notify_io();
    }

    pub(super) async fn finish_retry_checkpoint(&mut self) {
        if self.fatal.is_none()
            && let Some(through_op) = self.pending_retry_checkpoint
            && let Some(persistence) = &self.persistence
            && persistence.checkpoint_op() >= through_op
        {
            let checkpoint_op = persistence.checkpoint_op();
            self.pending_retry_checkpoint = None;
            if let Err(error) = self.reclaim_retry_checkpoints(checkpoint_op).await {
                warn!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "cannot reclaim obsolete receipt checkpoints");
            }
        }
    }

    /// Whether a persistence checkpoint is due now.
    pub fn needs_persistence_checkpoint(&self) -> bool {
        self.persistence_checkpoint_through().is_some()
    }

    /// The op a checkpoint started now would cover. The shard tick starts one
    /// whenever this holds, so a checkpoint that declined where this says yes
    /// would spend every tick on a no-op.
    ///
    /// Receipts are captured at `commit_min`, so the checkpoint covers exactly
    /// that op, and only once the WAL holds it.
    ///
    /// In a graceful stop, one starts only while the stop holds the
    /// partition for it: past the hold the exit can cut it.
    fn persistence_checkpoint_through(&self) -> Option<u64> {
        let persistence = self.persistence.as_ref()?;
        let through_op = self.consensus.commit_min();
        (self.fatal.is_none()
            && !matches!(
                self.transition,
                Some(PendingPartitionTransition::Install(_))
            )
            // A local expiry can have unlinked a dirty front that is still live in memory.
            && !self.local_expiry_pending()
            && (self.maintenance.shutdown.is_none() || self.holds_shutdown_for_checkpoint())
            && self.maintenance.checkpoint.is_none()
            && !self.checkpoint_waits_for_commit()
            && (!self.has_rewindable_segment_wal()
                || !self.materialization_overtook_checkpoint(through_op))
            && !self.checkpoint_waits_for_advances()
            && persistence.needs_checkpoint()
            && self.has_uncheckpointed_commits()
            && through_op <= persistence.head())
        .then_some(through_op)
    }

    fn has_rewindable_segment_wal(&self) -> bool {
        self.consensus.replica_count() > 1
            && self
                .persistence
                .as_ref()
                .is_some_and(|persistence| persistence.segment_checkpoint().is_some())
    }

    fn materialization_overtook_checkpoint(&self, through: u64) -> bool {
        // A seal may already be on disk while its rotation I/O is in flight.
        // A finished flush can also lead commit_min; the journal records its
        // evicted prefix, or the pending commit still holds the eviction.
        self.log.journal().inner.evicted_through() > through
            || self
                .materialization
                .as_ref()
                .is_some_and(|running| running.through_op > through)
            || self
                .pending_commit
                .as_ref()
                .is_some_and(|pending| pending.materialize || pending.evictable != 0)
    }

    /// A later flush must not seal a boundary an unqueued checkpoint can still
    /// land on. Once enqueued, rotations order their pin behind the WAL rewrite.
    pub(super) fn checkpoint_staging_precedes(&self, through: u64) -> bool {
        let staged = match self.maintenance.checkpoint.as_ref() {
            Some(
                PendingCheckpoint::Receipts(op, _)
                | PendingCheckpoint::ReceiptsWriting(op)
                | PendingCheckpoint::Flush(op)
                | PendingCheckpoint::Index(op)
                | PendingCheckpoint::Syncing(op)
                | PendingCheckpoint::Enqueue(op, _),
            ) => *op,
            _ => return false,
        };
        through > staged && self.has_rewindable_segment_wal()
    }

    /// Starts a checkpoint if one is due. Returns why it started.
    pub async fn checkpoint_persistence(
        &mut self,
        config: &PartitionsConfig,
    ) -> Option<CheckpointTrigger> {
        let (Some(through_op), Some(persistence)) = (
            self.persistence_checkpoint_through(),
            self.persistence.clone(),
        ) else {
            return None;
        };
        if self.has_io_dispatcher() {
            return match self.encode_retry_checkpoint(through_op) {
                Ok(receipts) => {
                    self.maintenance.checkpoint =
                        Some(PendingCheckpoint::Receipts(through_op, receipts));
                    self.notify_io();
                    Some(self.settle_checkpoint_start(through_op))
                }
                Err(error) => {
                    error!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "partition receipt checkpoint failed");
                    self.fatal = Some(FatalCommit {
                        namespace_raw: self.namespace().inner(),
                        op: through_op,
                        operation: None,
                    });
                    None
                }
            };
        }
        match self.commit_messages_inner(config, true, through_op).await {
            Ok(true) => {}
            Ok(false) => return None,
            Err(error) => {
                error!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "partition checkpoint failed");
                self.fatal = Some(FatalCommit {
                    namespace_raw: self.namespace().inner(),
                    op: through_op,
                    operation: None,
                });
                return None;
            }
        }
        let mut barriers = Vec::new();
        if let Some(writer) = self.log.index_writers().last().and_then(Option::as_ref) {
            if let Err(error) = writer.fsync().await {
                error!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "partition checkpoint index sync failed");
                self.fatal = Some(FatalCommit {
                    namespace_raw: self.namespace().inner(),
                    op: through_op,
                    operation: None,
                });
                return None;
            }
            // [`IggyIndexWriter::fsync`] used the original descriptor above.
            // The marker tells [`PartitionPersistence::checkpoint_files`] not
            // to replace that proof with a fresh-handle sync.
            barriers.push(FileSyncBarrier::already_synced(writer.path()));
        }
        if let Err(error) = self.persist_retry_checkpoint(through_op).await {
            error!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "partition receipt checkpoint failed");
            self.fatal = Some(FatalCommit {
                namespace_raw: self.namespace().inner(),
                op: through_op,
                operation: None,
            });
            return None;
        }
        // Receipt publication already syncs the file and its directory.
        let (files, directories) = self.persistence_checkpoint_files(config);
        persistence.checkpoint_files(through_op, files, directories, barriers);
        self.pending_retry_checkpoint = Some(through_op);
        self.start_persistence();
        Some(self.settle_checkpoint_start(through_op))
    }

    /// Queue original-writer syncs before the install backup is published.
    /// This runs even when the checkpoint frontier cannot advance.
    pub(crate) fn barrier_install_files_locked(&self) -> BTreeSet<PathBuf> {
        let Some(persistence) = &self.persistence else {
            return BTreeSet::new();
        };
        let mut barriers = Vec::with_capacity(2);
        if let Some(writer) = self.log.messages_writers().last().and_then(Option::as_ref) {
            let path = writer.path();
            let writer = Rc::clone(writer);
            barriers.push(FileSyncBarrier::from_future(path, async move {
                writer.fsync().await.map_err(std::io::Error::other)
            }));
        }
        if let Some(writer) = self.log.index_writers().last().and_then(Option::as_ref) {
            let path = writer.path().to_owned();
            let writer = Rc::clone(writer);
            barriers.push(FileSyncBarrier::from_future(path, async move {
                writer.fsync().await.map_err(std::io::Error::other)
            }));
        }
        persistence.barrier_files(barriers)
    }

    pub(super) fn persistence_checkpoint_files(
        &self,
        config: &PartitionsConfig,
    ) -> (Vec<std::path::PathBuf>, Vec<std::path::PathBuf>) {
        let namespace = self.namespace();
        let Some(persistence) = &self.persistence else {
            return (Vec::new(), Vec::new());
        };
        let (segments, offsets, dirty_directories) = persistence.take_dirty_files();
        let mut paths = Vec::with_capacity(
            segments.len() * 2
                + offsets
                    .iter()
                    .map(std::collections::BTreeSet::len)
                    .sum::<usize>(),
        );
        for start_offset in segments {
            // Retention may already have removed a dirty sealed segment, and
            // an evicted one has no `.log` left to sync: boot marks every
            // recovered segment dirty, remote ones included.
            let local = self
                .log
                .segments()
                .binary_search_by_key(&start_offset, |segment| segment.start_offset)
                .is_ok_and(|slot| self.log.segments()[slot].location != SegmentLocation::Remote);
            if !local {
                continue;
            }
            paths.push(config.get_messages_path(
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
                start_offset,
            ));
            paths.push(config.get_index_path(
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
                start_offset,
            ));
        }
        for (kind, consumers) in ConsumerKind::ALL.into_iter().zip(offsets) {
            for consumer_id in consumers {
                if self.durable_consumer_offsets.contains(kind, consumer_id)
                    && let Some(path) = self.persisted_offset_path(kind, consumer_id)
                {
                    paths.push(path);
                }
            }
        }
        let mut directories = Vec::with_capacity(ConsumerKind::COUNT + 2);
        for (directory, dirty) in self.consumer_offset_dirs.iter().zip(dirty_directories) {
            let Some(directory) = directory.as_ref().filter(|_| dirty) else {
                continue;
            };
            let path = std::path::PathBuf::from(directory);
            directories.push(path.clone());
            if let Some(parent) = path.parent()
                && !directories.iter().any(|existing| existing == parent)
            {
                directories.push(parent.to_path_buf());
            }
        }
        if let Some(directory) = &self.partition_dir {
            directories.push(std::path::PathBuf::from(directory));
        }
        (
            paths.into_iter().map(std::path::PathBuf::from).collect(),
            directories,
        )
    }

    pub(super) fn drive_checkpoint_io(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Option<crate::PartitionIoStep>, IggyError> {
        let Some(checkpoint) = &self.maintenance.checkpoint else {
            return Ok(None);
        };
        match *checkpoint {
            PendingCheckpoint::Receipts(..) | PendingCheckpoint::Reclaim(_) => self
                .io_plan(crate::PartitionIoContinuation::Checkpoint)
                .map(Some),
            PendingCheckpoint::ReceiptsWriting(_)
            | PendingCheckpoint::Syncing(_)
            | PendingCheckpoint::Reclaiming => Ok(Some(crate::PartitionIoStep::Pending)),
            PendingCheckpoint::Flush(through) => {
                if !self.begin_materialization(
                    through,
                    self.effective_size_of_messages_required_to_save(config),
                )? {
                    return Ok(Some(crate::PartitionIoStep::Pending));
                }
                if self.materialization.is_none() {
                    self.maintenance.checkpoint = Some(PendingCheckpoint::Index(through));
                }
                Ok(Some(crate::PartitionIoStep::Progress))
            }
            PendingCheckpoint::Index(through) => {
                if self
                    .log
                    .index_writers()
                    .last()
                    .and_then(Option::as_ref)
                    .is_some()
                {
                    self.io_plan(crate::PartitionIoContinuation::Checkpoint)
                        .map(Some)
                } else {
                    self.maintenance.checkpoint = Some(PendingCheckpoint::Enqueue(through, None));
                    Ok(Some(crate::PartitionIoStep::Progress))
                }
            }
            PendingCheckpoint::Enqueue(through, ref synced_index) => {
                if self
                    .persistence
                    .as_ref()
                    .is_some_and(|persistence| persistence.accepts_checkpoint(through))
                {
                    let barriers = synced_index
                        .iter()
                        .map(FileSyncBarrier::already_synced)
                        .collect();
                    let (files, directories) = self.persistence_checkpoint_files(config);
                    if let Some(persistence) = &self.persistence {
                        persistence.checkpoint_files(through, files, directories, barriers);
                        self.start_persistence();
                    }
                }
                self.maintenance.checkpoint = Some(PendingCheckpoint::Wal(through));
                Ok(Some(crate::PartitionIoStep::Progress))
            }
            PendingCheckpoint::Wal(through) => {
                let Some(persistence) = &self.persistence else {
                    self.maintenance.checkpoint = None;
                    return Ok(None);
                };
                let checkpoint_op = persistence.checkpoint_op();
                if checkpoint_op < through {
                    return Ok(None);
                }
                self.log.journal().inner.checkpoint_durable(checkpoint_op);
                self.maintenance.checkpoint = Some(PendingCheckpoint::Reclaim(checkpoint_op));
                Ok(Some(crate::PartitionIoStep::Progress))
            }
        }
    }

    pub(crate) fn cancel_history_maintenance(&mut self) {
        self.maintenance.checkpoint = None;
        self.maintenance.clear_retention();
        self.stop_eviction();
        self.maintenance.flush_after_checkpoint = None;
    }

    pub(super) fn capture_checkpoint_phase(
        &mut self,
    ) -> Result<Option<crate::io::PartitionIoJob<SB>>, IggyError> {
        let job = match &mut self.maintenance.checkpoint {
            Some(PendingCheckpoint::Receipts(through, _)) => {
                let through = *through;
                let path = self
                    .retry_checkpoint_path(through)
                    .map_err(|_| IggyError::CannotWriteToFile)?;
                let Some(PendingCheckpoint::Receipts(_, bytes)) = self
                    .maintenance
                    .checkpoint
                    .replace(PendingCheckpoint::ReceiptsWriting(through))
                else {
                    unreachable!("checkpoint phase is unchanged during capture");
                };
                crate::PartitionIoJob::RetryCheckpoint { path, bytes }
            }
            Some(PendingCheckpoint::Index(through)) => {
                let through = *through;
                let writer = self
                    .log
                    .index_writers()
                    .last()
                    .and_then(Option::as_ref)
                    .ok_or(IggyError::CannotSyncFile)?;
                let job = crate::PartitionIoJob::IndexSync(Rc::clone(writer));
                self.maintenance.checkpoint = Some(PendingCheckpoint::Syncing(through));
                job
            }
            Some(PendingCheckpoint::Reclaim(through)) => {
                let through = *through;
                let current = self
                    .retry_checkpoint_path(through)
                    .map_err(|_| IggyError::CannotDeleteFile)?;
                self.maintenance.checkpoint = Some(PendingCheckpoint::Reclaiming);
                crate::PartitionIoJob::ReclaimRetryCheckpoints {
                    current,
                    keep_current: through > 0,
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(job))
    }

    pub(super) fn accept_checkpoint_io(
        &mut self,
        result: crate::PartitionIoResult,
    ) -> Result<(), IggyError> {
        match (self.maintenance.checkpoint.take(), result) {
            (
                Some(PendingCheckpoint::ReceiptsWriting(through)),
                crate::PartitionIoResult::RetryCheckpoint(outcome),
            ) => {
                if let Err(error) = outcome {
                    error!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "partition receipt checkpoint failed");
                    return Err(IggyError::CannotSyncFile);
                }
                self.maintenance.checkpoint = Some(PendingCheckpoint::Flush(through));
                Ok(())
            }
            (
                Some(PendingCheckpoint::Syncing(through)),
                crate::PartitionIoResult::IndexSync { writer, outcome },
            ) => {
                outcome?;
                if !self
                    .log
                    .index_writers()
                    .last()
                    .and_then(Option::as_ref)
                    .is_some_and(|installed| Rc::ptr_eq(installed, &writer))
                {
                    return Err(IggyError::CannotSyncFile);
                }
                self.maintenance.checkpoint = Some(PendingCheckpoint::Enqueue(
                    through,
                    Some(writer.path().to_owned()),
                ));
                Ok(())
            }
            (
                Some(PendingCheckpoint::Reclaiming),
                crate::PartitionIoResult::ReclaimRetryCheckpoints(outcome),
            ) => {
                if let Err(error) = outcome {
                    warn!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "cannot reclaim obsolete receipt checkpoints");
                }
                Ok(())
            }
            (checkpoint, _) => {
                self.maintenance.checkpoint = checkpoint;
                Err(IggyError::CannotSyncFile)
            }
        }
    }

    /// The persistence gauges now and its counters since the previous call,
    /// `None` without persistence.
    pub fn take_persistence_metrics(&self) -> Option<crate::persistence::PersistenceMetrics> {
        self.persistence
            .as_ref()
            .map(|persistence| persistence.take_metrics())
    }

    /// Entries and bytes this partition's repair ring pins right now.
    pub fn repair_ring_occupancy(&self) -> (usize, u64) {
        self.log.journal().inner.evicted_ring_occupancy()
    }

    pub(super) fn persistence_checkpoint_pending(&self) -> bool {
        self.persistence
            .as_ref()
            .is_some_and(|persistence| persistence.checkpoint_pending())
    }

    /// Persisted commits keep their earned quorum and reply slots in the
    /// pipeline while the checkpoint worker synchronizes this partition's
    /// materialized files. Replicated commits continue, and so do offset
    /// stores, see [`passes_checkpoint`].
    pub(super) fn messages_wait_for_checkpoint(&self) -> bool {
        self.durability().is_persisted() && self.persistence_checkpoint_pending()
    }

    /// Whether a pending checkpoint holds the running commit, or the op that
    /// commits next. True as well while the offset writes of the commit run or
    /// wait for room on the I/O lane: the lane resumes the commit, and until
    /// then a scan of the run gains nothing. A view fence proves its window
    /// before it commits more, so it waits for the checkpoint too.
    pub(super) fn commit_waits_for_checkpoint(&self) -> bool {
        if !self.messages_wait_for_checkpoint() {
            return false;
        }
        if let Some(pending) = &self.pending_commit {
            let lane_resumes = match pending.phase {
                CommitPhase::OffsetSubmitted(_) => true,
                CommitPhase::OffsetReady(_) => self.has_io_dispatcher(),
                CommitPhase::Start
                | CommitPhase::Materialize
                | CommitPhase::Offsets
                | CommitPhase::SegmentDirectory
                | CommitPhase::SegmentDirectorySubmitted
                | CommitPhase::OffsetDirectories
                | CommitPhase::OffsetDirectoriesSubmitted
                | CommitPhase::Publish => false,
            };
            return lane_resumes
                || pending.materialize
                || !pending.headers.iter().all(passes_checkpoint);
        }
        self.view_fenced()
            || !self
                .log
                .journal()
                .inner
                .header_by_op(self.consensus.commit_min() + 1)
                .is_some_and(|next| passes_checkpoint(&next))
    }

    /// A lifecycle fence applies its owner and history state before its commit
    /// publishes `commit_min`. Receipts captured in between would hold an op
    /// past their own frontier, which recovery refuses.
    fn checkpoint_waits_for_commit(&self) -> bool {
        self.pending_commit.as_ref().is_some_and(|pending| {
            pending
                .headers
                .iter()
                .any(|header| header.operation.is_partition_lifecycle())
        })
    }

    /// A checkpoint may still need to open the deleted path. In-place writes
    /// preserve that path and remain covered by the uncheckpointed WAL tail.
    pub(super) fn offset_effect_waits_for_checkpoint(&self, plan: &ConsumerOffsetPlan) -> bool {
        matches!(plan.action, ConsumerOffsetAction::Delete) && self.persistence_checkpoint_pending()
    }

    /// Fences the partition after a persistence failure. Otherwise sends the
    /// held prepare acks that the WAL now covers, in op order, until one
    /// cannot leave.
    pub async fn drive_persistence(&mut self) {
        self.refresh_proof_walk_memory();
        if self.fatal.is_some() {
            return;
        }
        let Some(persistence) = self.persistence.clone() else {
            return;
        };
        if let Some(error) = persistence.failure() {
            error!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "partition prepare persistence failed");
            if self.fatal.is_none() {
                self.fatal = Some(FatalCommit {
                    namespace_raw: self.namespace().inner(),
                    op: persistence.head(),
                    operation: Some(persistence.failure_operation()),
                });
            }
            return;
        }
        if self.materialization_missing || !self.ensure_wal_view() {
            return;
        }
        if self
            .pending_retry_checkpoint
            .is_some_and(|through| persistence.checkpoint_op() >= through)
        {
            self.log
                .journal()
                .inner
                .checkpoint_durable(persistence.checkpoint_op());
        }
        // The file lane must persist the superblock before WAL acks can advance.
        if self.superblock.is_some() && self.consensus.needs_superblock_persist() {
            return;
        }
        self.schedule_held_flush();
        loop {
            let pending = self
                .pending_persisted_acks
                .borrow()
                .first_key_value()
                .map(|(_, header)| *header);
            let Some(header) = pending else {
                break;
            };
            if header.op > persistence.head() {
                break;
            }
            if persistence.checksum(header.op) == Some(header.checksum)
                && !self.send_prepare_ok(&header).await
            {
                break;
            }
            let _: Option<PrepareHeader> =
                self.pending_persisted_acks.borrow_mut().remove(&header.op);
        }
    }

    /// `VsrAction::RetryLocalWrite`: re-submit the journaled WAL tail, then
    /// re-arm the self-ack for `op` unless it is already armed.
    pub async fn retry_local_write(&self, op: u64) {
        // Only a primary in normal status owns a self-ack to re-drive.
        if !self.consensus.is_primary() || !self.consensus.is_normal() {
            return;
        }
        self.persist_repaired_prefix();
        if self.pending_persisted_acks.borrow().contains_key(&op) {
            return;
        }
        self.acknowledge_prepare(op).await;
    }

    /// Submits the journaled WAL tail and sends the prepare ack of `op`. A
    /// missing or malformed journal entry sends nothing.
    pub async fn acknowledge_prepare(&self, op: u64) {
        let Some(prepare) = self.log.journal().inner.repair_entry(op) else {
            return;
        };
        let Ok(header) = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &prepare.as_slice()[..size_of::<PrepareHeader>()],
        ) else {
            return;
        };
        let header = *header;
        self.persist_repaired_prefix();
        let _: bool = self.send_prepare_ok(&header).await;
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "the `Operation`s named here have a fixed answer, and every other operation of \
                  the protocol needs persistence only when it is a partition lifecycle operation"
    )]
    const fn requires_persistence(&self, operation: Operation) -> bool {
        match operation {
            Operation::RetireSession | Operation::StateMachineCommand | Operation::RollSegment => {
                true
            }
            Operation::SendMessages => self.durability().is_persisted(),
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset => {
                self.consumer_offset_durability().is_persisted()
            }
            _ => operation.is_partition_lifecycle(),
        }
    }

    /// Whether the WAL still certifies `log_view` over this journal. A truncation
    /// clears the certificate at once. An entry of a later view clears it when
    /// the WAL writes that entry, and before that the journal already holds a log
    /// that `log_view` does not name.
    #[must_use]
    pub fn wal_keeps_log_view(&self) -> bool {
        let Some(persistence) = &self.persistence else {
            return true;
        };
        let log_view = self.consensus.log_view();
        let journal = &self.log.journal().inner;
        let floor = self.consensus.commit_min().max(journal.evicted_through());
        persistence.certified_log_view() == Some(log_view)
            && journal.last_op().is_none_or(|last| {
                (floor.saturating_add(1)..=last)
                    .filter_map(|op| journal.header_by_op(op))
                    .all(|header| header.view <= log_view)
            })
    }

    pub(super) fn ensure_wal_view(&self) -> bool {
        // A backup goes Normal on StartView before it proves the adopted
        // suffix. Its applied prefix alone cannot certify that view.
        if self.consensus.view_log_unproven() {
            return false;
        }
        let Some(persistence) = &self.persistence else {
            return true;
        };
        if persistence.certified_log_view() == Some(self.consensus.log_view()) {
            return true;
        }
        // Outside `Normal` the journal stays the log of `log_view` once that log is
        // proven, unless it is a primary-elect's merge, which `log_view` names only
        // once the view starts.
        if !self.consensus.is_normal() && self.consensus.view_log_merged() {
            return false;
        }
        // An install certifies the WAL it reset. Until it publishes its consensus,
        // the sequencer still names the history that the install replaces. Until a
        // view's truncation lands, the WAL still holds the ops that the view replaced.
        if self.materialization_missing
            || matches!(
                self.transition,
                Some(
                    PendingPartitionTransition::Install(_)
                        | PendingPartitionTransition::Truncate { .. }
                )
            )
        {
            return false;
        }
        self.persist_repaired_prefix();
        let (op, checksum) = if let Some(fence) = self
            .view_fence
            .as_deref()
            .copied()
            .filter(|_| self.view_fenced())
        {
            // The certificate covers the whole WAL, so while fenced it may only
            // vouch for a WAL holding nothing above `commit_min`, and only when
            // the window sits below the suffix a `DoViewChange` reports.
            let floor = self.consensus.commit_min();
            if persistence.head() != floor || fence.through >= self.consensus.commit_max() {
                return false;
            }
            let checksum = if floor == 0 {
                0
            } else {
                let Some(checksum) = persistence.checksum(floor) else {
                    return false;
                };
                checksum
            };
            (floor, checksum)
        } else {
            (
                self.consensus.sequencer().current_sequence(),
                self.consensus.last_prepare_checksum(),
            )
        };
        let ready = persistence.certify_log_view(self.consensus.log_view(), op, checksum);
        self.start_persistence();
        ready
    }

    /// Records `header` as acknowledged when its ack may leave now, or holds
    /// it until persistence covers it. Returns whether the ack may leave now.
    pub fn register_rebuilt_ack(&self, header: &PrepareHeader) -> bool {
        let ready = self.prepare_ack_ready(header);
        if ready {
            self.record_acknowledged_op(header.op);
        } else {
            let _: Option<PrepareHeader> = self
                .pending_persisted_acks
                .borrow_mut()
                .insert(header.op, *header);
        }
        ready
    }

    pub(super) fn prepare_ack_ready(&self, header: &PrepareHeader) -> bool {
        // State-transfer admission uses the accepted WAL head to protect every
        // acknowledged op, including replicated prepares adopted in a new view.
        let accepted = self
            .persistence
            .as_ref()
            .is_none_or(|persistence| header.op <= persistence.head());
        accepted
            && (!self.requires_persistence(header.operation)
                || self.persistence.as_ref().is_some_and(|persistence| {
                    persistence.is_durable(header)
                        && persistence.certified_log_view() == Some(self.consensus.log_view())
                }))
    }

    pub(super) fn record_acknowledged_op(&self, op: u64) {
        self.acknowledged_op.set(self.acknowledged_op.get().max(op));
    }

    pub(super) fn submit_prepare_persistence(
        &self,
        prepare: Frozen<4096>,
        operation: Operation,
    ) -> bool {
        let Some(persistence) = &self.persistence else {
            return self.consensus.replica_count() == 1 || !self.requires_persistence(operation);
        };
        // A previous admission may have stopped at capacity. Preserve the
        // ordered prefix before submitting a newer forwarded prepare.
        let op = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &prepare.as_slice()[..size_of::<PrepareHeader>()],
        )
        .map_or(u64::MAX, |header| header.op);
        // Same cap as `persist_repaired_prefix_through`: a held entry can sit at
        // the WAL head, and a prepare chaining to the view's entry instead would
        // fail the WAL's parent check. The proof's release writes the journal's
        // copy once the window is proven.
        if self.view_fenced() && op > self.consensus.commit_min() {
            return false;
        }
        if op > persistence.head().saturating_add(1) {
            self.persist_repaired_prefix_through(op.saturating_sub(1));
            if op > persistence.head().saturating_add(1) {
                return false;
            }
        }
        // A retransmitted prepare the WAL already holds leaves the head where it
        // is, and noting it again would not track anything new.
        let fresh = op > persistence.head();
        if let Err(error) = persistence.append(prepare, self.requires_persistence(operation)) {
            warn!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "partition WAL refused prepare");
            if error.kind() != std::io::ErrorKind::WouldBlock {
                persistence.fail(error);
            }
            return false;
        }
        if fresh {
            self.note_submitted(persistence, op, operation);
        }
        self.start_persistence();
        true
    }

    /// Have the WAL remember `op`, which it just took as a new op, until it
    /// makes it durable when its prepare needs persistence.
    fn note_submitted(&self, persistence: &PartitionPersistence, op: u64, operation: Operation) {
        if self.requires_persistence(operation) {
            persistence.note_required(op);
        }
    }

    /// The highest op through which the WAL holds every op that needs
    /// persistence durable, `None` when it holds all of them.
    pub(super) fn synced_required_through(&self) -> Option<u64> {
        self.persistence
            .as_ref()?
            .first_unsynced_required()
            .map(|op| op - 1)
    }

    pub(super) fn persist_repaired_prefix(&self) {
        self.persist_repaired_prefix_through(u64::MAX);
    }

    fn persist_repaired_prefix_through(&self, through: u64) {
        let Some(persistence) = &self.persistence else {
            return;
        };
        // A held entry can sit at the WAL head, where a repaired successor that
        // chains to the view's entry instead would fail the WAL's parent check.
        let through = if self.view_fenced() {
            through.min(self.consensus.commit_min())
        } else {
            through
        };
        while let Some(op) = persistence.head().checked_add(1) {
            if op > through
                || op > self.consensus.sequencer().current_sequence()
                || !self.consensus.view_log_entry_proven(op)
            {
                break;
            }
            let Some(prepare) = self.log.journal().inner.repair_entry(op) else {
                break;
            };
            if let Err(error) = journal::partition_journal::record_length(prepare.len()) {
                persistence.fail(error);
                break;
            }
            if !persistence.has_capacity(prepare.len()) {
                break;
            }
            let operation = peek_operation(&prepare);
            // A completed repair may immediately vote in a new view.
            if let Err(error) = persistence.append(prepare, true) {
                warn!(target: "partitions::iggy_partition", %error, op, "cannot persist repaired partition history");
                if error.kind() != std::io::ErrorKind::WouldBlock {
                    persistence.fail(error);
                }
                break;
            }
            self.note_submitted(persistence, op, operation);
        }
        self.start_persistence();
    }

    pub(crate) fn start_persistence(&self) {
        if let Some(persistence) = &self.persistence
            && persistence.start()
        {
            self.consensus
                .message_bus()
                .spawn(Rc::clone(persistence).run());
        }
    }

    /// Sets the directory that holds the files of this partition, and marks
    /// its segment file names as not yet synced to that directory.
    pub fn set_partition_dir(&mut self, partition_dir: String) {
        self.partition_dir = Some(partition_dir);
        self.segment_names_dirty.set(true);
    }

    /// Attach the durable superblock store the boot path opened for this
    /// partition's group, along with the record it read back. Boot seeds
    /// consensus with the recovered `(view, log_view)` and marks them durable
    /// before attaching; from then on [`Self::persist_superblock_if_needed`]
    /// keeps the record current.
    ///
    /// The record is a PARAMETER rather than a follow-up seeding call because
    /// the advance direction maxes against its frontier: an attach that left
    /// that at zero against a record naming N would let the first write after a
    /// fence lower it, which is the whole defect the field exists to prevent.
    /// As a separate call it was silently optional, and one of the three attach
    /// sites dropped it.
    ///
    /// Views count within one configuration epoch, and a crash while
    /// entering the target of a move leaves the record of the source, and
    /// possibly a WAL certificate of a source view, both of which can lie
    /// above the first view of the target. So the adopted view comes back
    /// only from a record of the epoch that consensus runs, and
    /// `WalViewBound` keeps a source view of the WAL out of the target. A
    /// source view kept in the target would reach its first record, which
    /// then does not decode, or rank the source log above the target's in a
    /// view change.
    pub fn set_superblock(&mut self, superblock: Rc<SB>, recovered: Option<&consensus::VsrState>)
    where
        SB: 'static,
    {
        self.recovered_log_view = recovered.map(|state| state.log_view);
        self.recovered_superblock_commit = recovered.map_or(0, |state| state.commit_max);
        let installed_epoch = self.consensus.configuration_epoch();
        let installed =
            recovered.filter(|state| u64::from(state.configuration_epoch()) == installed_epoch);
        self.consensus
            .restore_adopted_view(installed.and_then(|state| state.adopted_view.as_ref()));
        self.wal_view_bound = match installed {
            Some(state) if installed_epoch != 0 => WalViewBound::Recorded {
                log_view: state.log_view,
            },
            None if recovered.is_some() || installed_epoch != 0 => WalViewBound::FirstView {
                view: self.consensus.view(),
                adopted_head: recovered
                    .and_then(|state| state.adopted_view.as_ref())
                    .map(|adopted| adopted.op_head),
            },
            _ => WalViewBound::Unbounded,
        };
        self.superblock = Some(Box::new(super::PartitionSuperblock {
            store: superblock,
            start_install: super::offset_frontier::start_install_superblock,
        }));
        self.durable_offset_frontier
            .set(recovered.map_or(0, |state| state.offset_frontier));
        self.durable_offset_reserved
            .set(recovered.map_or(0, |state| state.offset_reserved));
    }

    /// Persist this group's VSR state to its superblock when the view changed
    /// since the last write. The split-brain gate, partition edition: callers
    /// MUST invoke this before dispatching any view-scoped VSR message for
    /// this partition, so a replica that acted in a view can never recover an
    /// older one after a crash.
    ///
    /// It fences the SEND, not the ACT. By the time a caller reaches here the
    /// handler has already moved `view`, `log_view`, `status`, the sequencer
    /// and the pipeline, and the commit walk runs outside the gate, so a
    /// failed persist still applies committed ops locally. That is the VSR
    /// fence and it is sufficient: local state a crash forgets is state no
    /// peer ever saw, whereas an externalized view must be recoverable.
    ///
    /// `true` when the send may proceed, either because the state is now
    /// durable or because there was nothing to persist (no store attached
    /// or an unchanged view). `false`
    /// while a write is queued, in progress, or failed. Callers retain wire
    /// actions with [`Self::defer_wire_actions`] until persistence completes.
    #[must_use = "the bool is the durability verdict; dropping it silently ignores a failed write"]
    pub async fn persist_superblock_if_needed(&self) -> bool {
        self.publish_poll_role_change();
        if !self.materialization_missing
            && !self.consensus.view_log_unproven()
            && !self.ensure_wal_view()
        {
            return false;
        }
        if self.superblock.is_none() {
            let state = self.consensus.vsr_state(0, 0);
            self.consensus
                .mark_superblock_durable(state.view, state.log_view);
            self.consensus
                .mark_adopted_view_durable(state.adopted_view.as_ref());
            return true;
        }
        if !self.consensus.needs_superblock_persist() {
            return true;
        }
        self.complete_superblock_intent(SuperblockIntent::Advance {
            frontier: self.offset_frontier(),
            reserved: 0,
        })
        .await
            && !self.consensus.needs_superblock_persist()
    }

    /// Whether the view state of this replica waits for a superblock write
    /// that is queued, runs, or is due for a retry. Every view-scoped send of
    /// the replica waits with it.
    ///
    /// Only the local superblock I/O counts. A persist that waits for anything
    /// else, such as a proof from a peer, is not pending here.
    #[must_use]
    pub fn view_persist_pending(&self) -> bool {
        self.consensus.needs_superblock_persist()
            && (self.superblock_intent.get().is_some()
                || self.superblock_running.get().is_some()
                || self.superblock_write_is_backed_off())
    }

    /// Holds `actions` until the I/O lane persists the superblock of the
    /// current view. A batch from another epoch or view is dropped, and a timer
    /// action replaces its held copy.
    pub fn defer_wire_actions(&self, actions: Vec<consensus::VsrAction>) {
        if actions.is_empty() || !self.has_io_dispatcher() {
            return;
        }
        let mut pending = self.pending_wire_actions.borrow_mut();
        if pending
            .as_ref()
            .is_some_and(|pending| !pending.matches(&self.consensus))
        {
            *pending = None;
        }
        let pending = pending.get_or_insert_with(|| {
            Box::new(PendingWireActions {
                configuration_epoch: self.consensus.configuration_epoch(),
                view: self.consensus.view(),
                log_view: self.consensus.log_view(),
                actions: Vec::new(),
            })
        });
        for action in actions {
            // Timers keep firing during a held write. Retain only their latest snapshot.
            let previous = match action {
                // A `Commit` to one backup must not displace the heartbeat to all.
                consensus::VsrAction::SendCommit { target, .. } => {
                    pending.actions.iter_mut().find(|pending| {
                        matches!(
                            pending,
                            consensus::VsrAction::SendCommit { target: held, .. } if *held == target
                        )
                    })
                }
                consensus::VsrAction::SendStartViewChange { .. }
                | consensus::VsrAction::SendDoViewChange { .. }
                | consensus::VsrAction::SendRequestStartView { .. }
                | consensus::VsrAction::RetransmitPrepares { .. } => {
                    pending.actions.iter_mut().find(|pending| {
                        std::mem::discriminant(*pending) == std::mem::discriminant(&action)
                    })
                }
                consensus::VsrAction::SendStartView { .. }
                | consensus::VsrAction::SendPrepareOk { .. }
                | consensus::VsrAction::RetryLocalWrite { .. }
                | consensus::VsrAction::RebuildPipeline { .. }
                | consensus::VsrAction::CommitJournal
                | consensus::VsrAction::SendRecoveryChallenge { .. } => None,
                consensus::VsrAction::SendCommitReply { .. } => {
                    let held = pending
                        .actions
                        .iter_mut()
                        .find(|held| matches!(held, consensus::VsrAction::SendCommitReply { .. }));
                    if held
                        .as_deref()
                        .is_some_and(|held| !action.supersedes_commit_reply(held))
                    {
                        continue;
                    }
                    held
                }
            };
            if let Some(previous) = previous {
                *previous = action;
            } else {
                pending.actions.push(action);
            }
        }
        self.notify_io();
    }
}

/// Whether an op commits while a checkpoint is pending under any durability.
///
/// The op a checkpoint truncates the WAL through is fixed when it is
/// requested, and an op that commits meanwhile is above it, so the checkpoint
/// never drops the entry of an offset store that passes it.
///
/// That says nothing about whether the entry is on this disk yet. Under the
/// persisted offset policy each replica counted in the quorum synced the entry
/// before it voted, and the primary need not be one of them. A replicated
/// store may commit with its append still queued behind the checkpoint.
pub(super) fn passes_checkpoint(header: &PrepareHeader) -> bool {
    header.operation == Operation::StoreConsumerOffset
}

/// How far the view that the WAL certifies restores consensus at boot. Views
/// count within one configuration epoch, and the WAL of a moved copy can
/// still certify a view of an earlier epoch: its superblock moves to the
/// target only after the WAL, and a superblock written while the log of its
/// view was unproven does not move the WAL at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WalViewBound {
    /// A copy of a static group: the certificate restores its view.
    Unbounded,
    /// A copy of a moved group without a record of its epoch. Consensus
    /// starts at `view`, the first view of the group, and the certificate
    /// restores no view above it. While the WAL ends below `adopted_head`,
    /// the head of the log that the record of an earlier epoch adopted, the
    /// WAL holds only a prefix of that log, possibly short of the cut, and
    /// the copy claims no log view, so a view change ranks every complete log
    /// above it.
    FirstView {
        view: u32,
        adopted_head: Option<u64>,
    },
    /// A copy with a record of its moved group: the certificate restores no
    /// view above `log_view` of the record and the views of the prepares of
    /// this epoch in the WAL.
    Recorded { log_view: u32 },
}

impl WalViewBound {
    /// The log view that a WAL certifying `certified`, whose last op is
    /// `wal_head`, restores. `epoch_view` is the highest view among the
    /// prepares of the epoch of consensus in that WAL.
    pub(super) fn restores(self, certified: u32, wal_head: u64, epoch_view: Option<u32>) -> u32 {
        match self {
            Self::Unbounded => certified,
            Self::FirstView {
                adopted_head: Some(head),
                ..
            } if wal_head < head => 0,
            Self::FirstView { view, .. } => certified.min(view),
            Self::Recorded { log_view } => {
                certified.min(epoch_view.map_or(log_view, |view| view.max(log_view)))
            }
        }
    }
}

/// The highest view among `headers` of configuration `epoch`.
pub(super) fn top_view_in_epoch(
    headers: impl IntoIterator<Item = PrepareHeader>,
    epoch: u64,
) -> Option<u32> {
    headers
        .into_iter()
        .filter(|header| header.configuration_epoch == epoch)
        .map(|header| header.view)
        .max()
}

#[cfg(test)]
mod tests {
    use super::{WalViewBound, top_view_in_epoch};
    use iggy_binary_protocol::PrepareHeader;

    const FIRST_VIEW: u32 = 2;
    const SOURCE_VIEW: u32 = 4;

    #[test]
    fn given_a_static_group_when_restoring_the_wal_view_should_keep_the_certificate() {
        assert_eq!(
            WalViewBound::Unbounded.restores(SOURCE_VIEW, 0, None),
            SOURCE_VIEW
        );
    }

    #[test]
    fn given_no_record_of_the_epoch_when_restoring_the_wal_view_should_stop_at_the_first_view() {
        for adopted_head in [None, Some(3)] {
            let bound = WalViewBound::FirstView {
                view: FIRST_VIEW,
                adopted_head,
            };
            assert_eq!(bound.restores(SOURCE_VIEW, 3, None), FIRST_VIEW);
            assert_eq!(bound.restores(1, 3, None), 1);
        }
    }

    #[test]
    fn given_a_wal_below_the_log_an_earlier_epoch_adopted_when_restoring_the_wal_view_should_claim_none()
     {
        let bound = WalViewBound::FirstView {
            view: FIRST_VIEW,
            adopted_head: Some(3),
        };
        assert_eq!(bound.restores(SOURCE_VIEW, 2, None), 0);
    }

    #[test]
    fn given_a_record_of_the_epoch_when_restoring_the_wal_view_should_stop_at_its_prepares() {
        let bound = WalViewBound::Recorded {
            log_view: FIRST_VIEW,
        };
        assert_eq!(bound.restores(SOURCE_VIEW, 0, None), FIRST_VIEW);
        assert_eq!(bound.restores(SOURCE_VIEW, 0, Some(3)), 3);
        assert_eq!(bound.restores(3, 0, Some(SOURCE_VIEW)), 3);
        assert_eq!(bound.restores(1, 0, None), 1);
    }

    #[test]
    fn given_prepares_of_two_epochs_when_finding_the_top_view_should_read_only_the_epoch() {
        let header = |view, configuration_epoch| PrepareHeader {
            view,
            configuration_epoch,
            ..PrepareHeader::default()
        };
        let headers = [header(SOURCE_VIEW, 0), header(FIRST_VIEW, 1), header(3, 1)];
        assert_eq!(top_view_in_epoch(headers, 1), Some(3));
        assert_eq!(top_view_in_epoch(headers, 2), None);
    }
}
