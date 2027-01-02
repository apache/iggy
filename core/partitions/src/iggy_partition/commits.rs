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
    CommitPhase, CommitStep, CommittedBatchStats, ConsumerOffsetAction, ConsumerOffsetEffect,
    ConsumerOffsetPlan, IggyPartition, MaterializationStep, PartitionLifecycle, PendingCommit,
    PendingConsumerOffsetCommit, PendingConsumerOffsetMutation, ReliefFlush, committed_reply_body,
    persistence_state::passes_checkpoint, send_messages_reply_body,
};
use crate::PartitionsConfig;
use crate::producer_state::StampedBatch;
use crate::state_transfer::TransferPlanSlot;
use crate::types::FatalCommit;
use consensus::client_table::{CachedReply, ClientTableWireError};
use consensus::{
    CommitLogEvent, Consensus, PartitionDiagEvent, Pipeline, PipelineEntry, PlaneKind,
    ReplicaLogContext, SimEventKind, VsrConsensus, build_deny_reply_from_request,
    build_reply_message, emit_namespace_progress_event, emit_partition_diag, emit_sim_event,
};
use iggy_binary_protocol::placement::Placement;
use iggy_binary_protocol::requests::consumer_offsets::{
    DeleteConsumerOffsetRequest, PREPARED_OFFSET_TAG, StoreConsumerOffsetRequest,
    StoreLinkOffsetRequest, split_prepared_offset,
};
use iggy_binary_protocol::requests::system::RetireSessionsRequest;
use iggy_binary_protocol::{
    AckLevel, Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader, WireDecode,
    WireIdentifier,
};
use iggy_common::{ConsumerKind, IggyError};
use iggy_object_store::{FreshObjectId, FreshProofRow};
use journal::superblock::SuperblockStore;
use message_bus::{MessageBus, is_auto_commit_client};
use server_common::Message;
use server_common::send_messages::decode_prepare_batch_trusted;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use tracing::{debug, error, warn};

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) fn drive_commit(&mut self) -> Result<CommitStep, IggyError> {
        if !self.pending_commit_is_current() {
            return Err(IggyError::CannotWriteToFile);
        }
        self.drive_validated_commit()
    }

    #[expect(
        clippy::expect_used,
        reason = "`pending_commit` was found at the top of this synchronous phase, and only \
                  `publish_pending_commit`, from the async `finish_pending_commit`, and the async \
                  `drive_quarantine_io` clear it"
    )]
    pub(super) fn drive_validated_commit(&mut self) -> Result<CommitStep, IggyError> {
        // A commit that passes a checkpoint runs while the WAL writer works, so
        // the WAL can fail during its offset I/O. It must not publish then.
        if self
            .persistence
            .as_ref()
            .is_some_and(|persistence| persistence.failure().is_some())
        {
            return Err(IggyError::CannotSyncFile);
        }
        // Selection bounds the commit run. Revalidate after yielding or I/O,
        // while CPU-only phases can share this validation in the same turn.
        loop {
            let selected = self
                .pending_commit
                .as_ref()
                .ok_or(IggyError::CannotWriteToFile)?;
            let step = match selected.phase {
                CommitPhase::Start => self.start_commit_materialization(),
                CommitPhase::Materialize => match self.drive_materialization()? {
                    MaterializationStep::Progress => Ok(CommitStep::Progress),
                    MaterializationStep::Pending => Ok(CommitStep::Pending),
                    MaterializationStep::Ready => Ok(CommitStep::Ready),
                    MaterializationStep::Complete => {
                        let pending = self
                            .pending_commit
                            .as_mut()
                            .expect("selected commit exists");

                        pending.phase = CommitPhase::Offsets;
                        Ok(CommitStep::Progress)
                    }
                },
                CommitPhase::Offsets => self.drive_committed_offsets(),
                CommitPhase::OffsetReady(plan)
                    if self.offset_effect_waits_for_checkpoint(&plan) =>
                {
                    Ok(CommitStep::Pending)
                }
                CommitPhase::OffsetReady(_) => Ok(CommitStep::Ready),
                CommitPhase::SegmentDirectory => {
                    if (selected.has_sends() || selected.materialize)
                        && self.consensus.replica_count() == 1
                        && self.durability().is_persisted()
                        && self.segment_names_dirty.get()
                        && self.partition_dir.is_some()
                    {
                        return Ok(CommitStep::Ready);
                    }
                    self.pending_commit
                        .as_mut()
                        .expect("selected commit exists")
                        .phase = CommitPhase::OffsetDirectories;
                    Ok(CommitStep::Progress)
                }
                CommitPhase::OffsetDirectories => {
                    let dirty = self
                        .consumer_offset_dirs_touched
                        .iter()
                        .zip(&self.consumer_offset_dirs_dirty)
                        .any(|(touched, dirty)| touched.get().is_some() && dirty.get());
                    if dirty {
                        return Ok(CommitStep::Ready);
                    }
                    self.pending_commit
                        .as_mut()
                        .expect("selected commit exists")
                        .phase = CommitPhase::Publish;
                    Ok(CommitStep::Publish)
                }
                CommitPhase::Publish => Ok(CommitStep::Publish),
                CommitPhase::OffsetSubmitted(_)
                | CommitPhase::SegmentDirectorySubmitted
                | CommitPhase::OffsetDirectoriesSubmitted => Ok(CommitStep::Pending),
            }?;
            if !matches!(step, CommitStep::Progress) {
                return Ok(step);
            }
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "`pending_commit` was found at the top of this synchronous phase, and only \
                  `publish_pending_commit`, from the async `finish_pending_commit`, and the async \
                  `drive_quarantine_io` clear it"
    )]
    fn start_commit_materialization(&mut self) -> Result<CommitStep, IggyError> {
        let selected = self
            .pending_commit
            .as_ref()
            .ok_or(IggyError::CannotWriteToFile)?;

        #[cfg(any(test, feature = "fault-injection"))]
        if (selected.has_sends() || selected.materialize)
            && std::mem::take(&mut self.injected_commit_failure)
        {
            return Err(IggyError::CannotSaveMessagesToSegment);
        }
        let has_sends = selected.has_sends();
        if selected.materialize {
            let through_op = selected
                .headers
                .last()
                .ok_or(IggyError::CannotWriteToFile)?
                .op;
            if !self.begin_materialization(through_op, selected.index_span_limit)? {
                if has_sends {
                    return Ok(CommitStep::Pending);
                }
                self.defer_flush(through_op);
            }
            if self.materialization.is_some() {
                self.pending_commit
                    .as_mut()
                    .expect("selected commit exists")
                    .phase = CommitPhase::Materialize;
                return Ok(CommitStep::Progress);
            }
        }
        let pending = self
            .pending_commit
            .as_mut()
            .expect("selected commit exists");

        pending.phase = CommitPhase::Offsets;
        Ok(CommitStep::Progress)
    }

    #[expect(
        clippy::expect_used,
        reason = "`pending_commit` was found at the top of this synchronous phase, and only \
                  `publish_pending_commit`, from the async `finish_pending_commit`, and the async \
                  `drive_quarantine_io` clear it"
    )]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the two consumer offset `Operation`s named here join an offset batch, and \
                  the walk skips every other operation of the protocol"
    )]
    fn drive_committed_offsets(&mut self) -> Result<CommitStep, IggyError> {
        let selected = self
            .pending_commit
            .as_ref()
            .ok_or(IggyError::CannotWriteToFile)?;
        let Some(next_header) = selected.headers.get(selected.next_entry).copied() else {
            self.pending_commit
                .as_mut()
                .expect("selected commit exists")
                .phase = CommitPhase::SegmentDirectory;
            return Ok(CommitStep::Progress);
        };
        if next_header.operation.is_partition_lifecycle() {
            self.apply_committed_lifecycle(next_header)?;
        }
        let commit = self
            .pending_commit
            .as_ref()
            .expect("selected commit exists");
        if !matches!(
            next_header.operation,
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
        ) {
            self.pending_commit
                .as_mut()
                .expect("selected commit exists")
                .next_entry += 1;
            return Ok(CommitStep::Progress);
        }
        let first_plan = self.plan_committed_offset(&next_header, commit)?;
        if let Some(effect) = first_plan.ready_effect() {
            self.accept_committed_offset_effect(&first_plan, effect)?;
        } else {
            let mut batch = Vec::new();
            // A batch writes concurrently, so a store that retires the marker
            // runs alone to keep the removal ahead of every write.
            if matches!(first_plan.action, ConsumerOffsetAction::Write { .. })
                && first_plan.emptied_at.is_none()
            {
                for (entry, header) in commit
                    .headers
                    .iter()
                    .enumerate()
                    .skip(commit.next_entry + 1)
                {
                    if batch.len() + 1 >= crate::state_transfer::OFFSET_PERSIST_CONCURRENCY {
                        break;
                    }
                    match header.operation {
                        Operation::StoreConsumerOffset => {}
                        Operation::DeleteConsumerOffset => break,
                        _ => continue,
                    }
                    let next = self.plan_committed_offset(header, commit)?;
                    if !matches!(next.action, ConsumerOffsetAction::Write { .. })
                        || std::iter::once(&first_plan)
                            .chain(batch.iter().map(|(_, plan)| plan))
                            .any(|earlier| {
                                earlier.pending.kind == next.pending.kind
                                    && earlier.pending.consumer_id == next.pending.consumer_id
                            })
                    {
                        break;
                    }
                    batch.push((entry, next));
                }
            }
            let pending = self
                .pending_commit
                .as_mut()
                .expect("selected commit exists");
            pending.offset_batch = batch;
            pending.phase = CommitPhase::OffsetReady(first_plan);
        }
        Ok(CommitStep::Progress)
    }

    fn apply_committed_lifecycle(&mut self, header: PrepareHeader) -> Result<(), IggyError> {
        let prepare = self
            .log
            .journal()
            .inner
            .repair_entry(header.op)
            .ok_or(IggyError::InvalidCommand)?;
        let body = prepare
            .as_slice()
            .get(iggy_binary_protocol::HEADER_SIZE..)
            .ok_or(IggyError::InvalidCommand)?;
        match PartitionLifecycle::decode(header.operation, body)? {
            PartitionLifecycle::Owner(installation) => {
                self.apply_consumer_group_owner(installation, header.op)?;
                if let Some(pending) = self.pending_commit.as_mut() {
                    pending.owner_install = Some(installation);
                }
            }
            PartitionLifecycle::History(transition) => {
                self.apply_history_transition(transition, header.op)?;
            }
            PartitionLifecycle::OwnerRetirement(catalog) => {
                self.apply_consumer_group_owner_retirement(catalog)?;
            }
        }
        Ok(())
    }

    fn plan_committed_offset(
        &self,
        header: &PrepareHeader,
        pending: &PendingCommit,
    ) -> Result<ConsumerOffsetPlan, IggyError> {
        let offset = self
            .pending_consumer_offset_commits
            .get(&header.op)
            .copied()
            .map_or_else(|| self.restage_consumer_offset_from_journal(header.op), Ok)?;
        if !self.matches_consumer_owner(
            offset.kind,
            offset.consumer_id,
            header.client,
            header.session,
            offset.owner_generation,
            header.operation,
        ) {
            return Err(IggyError::InvalidCommand);
        }
        let tracked = pending
            .offset_effects
            .iter()
            .rev()
            .find(|(_, effect)| {
                effect.pending.kind == offset.kind
                    && effect.pending.consumer_id == offset.consumer_id
            })
            .map_or_else(
                || {
                    self.durable_consumer_offsets
                        .get(offset.kind, offset.consumer_id)
                },
                |(_, effect)| effect.state,
            );
        let emptied_at = pending.emptied_at.unwrap_or(pending.initial_emptied_at);
        let mut plan = self.plan_consumer_offset_effect(offset, tracked, emptied_at);
        if matches!(offset.mutation, PendingConsumerOffsetMutation::Delete) {
            // Only a delete of the last key the table holds empties it. An
            // absent key may be one whose file boot lost, and a stranded file
            // may hold an offset the table never loaded.
            //
            // Accepted limit: a donor whose boot lost offsets (one file, every
            // file or a kind directory) still marks the table emptied when it
            // deletes the last key it holds, even one stored after the boot.
            // A receiver that missed that delete then drops the lost keys too.
            // A non-empty offer from that donor already drops them the same way.
            let no_stranded = ConsumerKind::ALL
                .into_iter()
                .all(|kind| self.consumer_offset_capacity_for(kind).stranded_count() == 0);
            let empties_table = emptied_at == 0 && tracked.is_some() && pending.offset_count == 1;
            let raises_marker = emptied_at != 0
                && emptied_at < header.op
                && tracked.is_none()
                && pending.offset_count == 0;
            plan.emptied_at =
                ((empties_table || raises_marker) && no_stranded).then_some(header.op);
        }
        Ok(plan)
    }

    #[expect(
        clippy::expect_used,
        reason = "`pending_commit` was found at the top of this synchronous phase, and only \
                  `publish_pending_commit`, from the async `finish_pending_commit`, and the async \
                  `drive_quarantine_io` clear it"
    )]
    pub(super) fn capture_commit_phase(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Option<crate::io::PartitionIoJob<SB>>, IggyError> {
        let phase = self
            .pending_commit
            .as_ref()
            .ok_or(IggyError::CannotWriteToFile)?
            .phase;
        let (job, submitted) = match phase {
            CommitPhase::Materialize => return self.capture_materialization(config),
            CommitPhase::OffsetReady(first_plan) => {
                let first = self.capture_consumer_offset_effect(&first_plan)?;
                let batch = &self
                    .pending_commit
                    .as_ref()
                    .expect("selected commit exists")
                    .offset_batch;
                let job = if batch.is_empty() {
                    first
                } else {
                    let crate::io::PartitionIoJob::OffsetWrite(first) = first else {
                        return Err(IggyError::CannotWriteToFile);
                    };
                    let mut jobs = Vec::with_capacity(batch.len() + 1);
                    jobs.push(first);
                    for (_, plan) in batch {
                        let crate::io::PartitionIoJob::OffsetWrite(job) =
                            self.capture_consumer_offset_effect(plan)?
                        else {
                            return Err(IggyError::CannotWriteToFile);
                        };
                        jobs.push(job);
                    }
                    crate::io::PartitionIoJob::OffsetBatch(jobs)
                };
                (job, CommitPhase::OffsetSubmitted(first_plan))
            }
            CommitPhase::SegmentDirectory => (
                crate::io::PartitionIoJob::SegmentDirectory(
                    self.partition_dir
                        .clone()
                        .ok_or(IggyError::CannotSyncFile)?,
                ),
                CommitPhase::SegmentDirectorySubmitted,
            ),
            CommitPhase::OffsetDirectories => (
                crate::io::PartitionIoJob::OffsetDirectories(
                    self.prepare_consumer_offset_directories(
                        self.consumer_offset_dirs_touched
                            .each_ref()
                            .map(|touched| touched.get().is_some()),
                    ),
                ),
                CommitPhase::OffsetDirectoriesSubmitted,
            ),
            CommitPhase::Start
            | CommitPhase::Offsets
            | CommitPhase::OffsetSubmitted(_)
            | CommitPhase::SegmentDirectorySubmitted
            | CommitPhase::OffsetDirectoriesSubmitted
            | CommitPhase::Publish => return Err(IggyError::CannotWriteToFile),
        };
        self.pending_commit
            .as_mut()
            .expect("selected commit exists")
            .phase = submitted;
        Ok(Some(job))
    }

    #[expect(
        clippy::expect_used,
        reason = "`pending_commit` was found at the top of this synchronous phase, and only \
                  `publish_pending_commit`, from the async `finish_pending_commit`, and the async \
                  `drive_quarantine_io` clear it"
    )]
    pub(super) fn accept_commit_phase(
        &mut self,
        phase_result: crate::io::PartitionIoResult,
    ) -> Result<(), IggyError> {
        let phase = self
            .pending_commit
            .as_ref()
            .ok_or(IggyError::CannotWriteToFile)?
            .phase;
        match (phase, phase_result) {
            (CommitPhase::Materialize, result) => self.accept_materialization_phase(result),
            (CommitPhase::OffsetSubmitted(first_plan), io_result) => {
                let pending = self
                    .pending_commit
                    .as_mut()
                    .expect("selected commit exists");
                pending.phase = CommitPhase::OffsetReady(first_plan);
                if let crate::io::PartitionIoResult::OffsetBatch(results) = io_result {
                    let batch = std::mem::take(&mut pending.offset_batch);
                    if results.len() != batch.len() + 1 {
                        return Err(IggyError::CannotWriteToFile);
                    }
                    let first_entry = pending.next_entry;
                    let mut first_error = None;
                    for ((entry, plan), result) in std::iter::once((first_entry, first_plan))
                        .chain(batch)
                        .zip(results)
                    {
                        self.pending_commit
                            .as_mut()
                            .expect("selected commit exists")
                            .next_entry = entry;
                        let outcome = self
                            .accept_consumer_offset_effect(
                                plan,
                                crate::io::PartitionIoResult::OffsetWrite(result),
                            )
                            .and_then(|effect| self.accept_committed_offset_effect(&plan, effect));
                        if let Err(error) = outcome {
                            let _: &mut (usize, IggyError) =
                                first_error.get_or_insert((entry, error));
                        }
                    }
                    if let Some((entry, error)) = first_error {
                        self.pending_commit
                            .as_mut()
                            .expect("selected commit exists")
                            .next_entry = entry;
                        Err(error)
                    } else {
                        Ok(())
                    }
                } else {
                    let effect = self.accept_consumer_offset_effect(first_plan, io_result)?;
                    self.accept_committed_offset_effect(&first_plan, effect)
                }
            }
            (
                CommitPhase::SegmentDirectorySubmitted,
                crate::io::PartitionIoResult::SegmentDirectory(outcome),
            ) => {
                self.pending_commit
                    .as_mut()
                    .expect("selected commit exists")
                    .phase = CommitPhase::SegmentDirectory;
                outcome.map_err(|_| IggyError::CannotSyncFile)?;
                self.segment_names_dirty.set(false);
                self.pending_commit
                    .as_mut()
                    .expect("selected commit exists")
                    .phase = CommitPhase::OffsetDirectories;
                Ok(())
            }
            (
                CommitPhase::OffsetDirectoriesSubmitted,
                crate::io::PartitionIoResult::OffsetDirectories(result),
            ) => {
                self.pending_commit
                    .as_mut()
                    .expect("selected commit exists")
                    .phase = CommitPhase::OffsetDirectories;
                self.accept_consumer_offset_directories(&result);
                if let Some((op, operation)) = result
                    .failed
                    .iter()
                    .zip(&self.consumer_offset_dirs_touched)
                    .find_map(|(failed, touched)| if *failed { touched.get() } else { None })
                {
                    self.fatal = Some(FatalCommit {
                        namespace_raw: self.namespace().inner(),
                        op,
                        operation: Some(operation),
                    });
                    return Err(IggyError::CannotSyncFile);
                }
                self.pending_commit
                    .as_mut()
                    .expect("selected commit exists")
                    .phase = CommitPhase::Publish;
                Ok(())
            }
            _ => Err(IggyError::CannotWriteToFile),
        }
    }

    fn accept_committed_offset_effect(
        &mut self,
        plan: &ConsumerOffsetPlan,
        effect: ConsumerOffsetEffect,
    ) -> Result<(), IggyError> {
        let pending = self
            .pending_commit
            .as_mut()
            .ok_or(IggyError::CannotWriteToFile)?;
        let header = pending
            .headers
            .get(pending.next_entry)
            .ok_or(IggyError::CannotWriteToFile)?;
        if let Some(persistence) = &self.persistence {
            persistence.mark_offset_dirty(
                effect.pending.kind.index(),
                effect.pending.consumer_id,
                effect.state.is_some(),
            );
        }
        self.consumer_offset_dirs_touched[effect.pending.kind.index()]
            .set(Some((header.op, header.operation)));
        pending.offset_count = (pending.offset_count + usize::from(effect.state.is_some()))
            .saturating_sub(usize::from(plan.tracked.is_some()));
        if let Some(emptied_at) = plan.emptied_at {
            pending.emptied_at = Some(emptied_at);
        }
        pending.offset_effects.push((header.op, effect));
        pending.next_entry += 1;
        pending.phase = CommitPhase::Offsets;
        Ok(())
    }

    pub(super) fn fail_pending_commit(&mut self, error: &IggyError) {
        warn!(target: "partitions::iggy_partition", namespace_raw = self.namespace().inner(), %error, "committed partition phase failed");
        if self.fatal.is_none()
            && let Some(pending) = &self.pending_commit
            && let Some(header) = pending
                .headers
                .get(pending.next_entry)
                .or_else(|| pending.headers.last())
        {
            self.fence_failed_commit(*header);
        }
    }

    pub(super) fn select_commit(
        &mut self,
        mut headers: Vec<PrepareHeader>,
        config: &PartitionsConfig,
        send_client_replies: bool,
    ) -> bool {
        // Lifecycle fences apply between complete commit walks, so owner changes
        // cannot overtake offsets.
        if let Some(index) = headers
            .iter()
            .position(|header| header.operation.is_partition_lifecycle())
        {
            headers.truncate(index.max(1));
        }
        let during_checkpoint = self.messages_wait_for_checkpoint();
        if during_checkpoint
            && let Some(index) = headers.iter().position(|header| !passes_checkpoint(header))
        {
            headers.truncate(index);
        }
        let applied_floor = self.consensus.commit_min();
        let apply_unblocks_flush = self
            .maintenance
            .flush_through
            .is_some_and(|through| through > applied_floor);
        if self.transition.is_some()
            || self.commit_waits_for_checkpoint()
            // An offer cannot drive a parked flush, and shutdown no longer
            // drives offers. In either case the apply walk can go first.
            || (!self.is_shutting_down()
                && !apply_unblocks_flush
                && matches!(*self.transfer_plan.borrow(), Some(TransferPlanSlot::Wanted)))
            || self.consensus.is_transferring()
            || self.io_active.is_retiring()
            || headers
                .first()
                .is_none_or(|first| Some(first.op) != applied_floor.checked_add(1))
            || headers
                .windows(2)
                .any(|pair| pair[0].op.checked_add(1) != Some(pair[1].op))
            || headers
                .iter()
                .any(|header| !self.consensus.view_log_entry_proven(header.op))
        {
            return false;
        }
        let has_sends = headers
            .iter()
            .any(|header| header.operation == Operation::SendMessages);
        let flush_due = self.commit_flush_due(has_sends, config);
        let materialize = flush_due && self.commit_materializes();
        if headers.last().is_some_and(|last| {
            self.running_flush_blocks_commit(last.op, has_sends, config)
                || (materialize
                    && self.checkpoint_staging_precedes(last.op)
                    && self.materialization_may_rotate(self.materializable_prefix_len(last.op)))
        }) {
            return false;
        }
        let from_pipeline = self.consensus.pipeline_head_header().as_ref() == headers.first();
        let journal_headers = self
            .log
            .journal()
            .inner
            .headers_for_commit(headers[0].op, headers.len());
        let batch_stats = self.resolve_committed_batch_stats(&headers);
        let Some(retirements) = self.validate_committed_entries(&headers, &batch_stats) else {
            return false;
        };
        if !has_sends && during_checkpoint && self.control_ops_due(config) {
            // The flush would write the files that the checkpoint syncs.
            self.maintenance.flush_after_checkpoint = headers.last().map(|last| last.op);
        }
        if flush_due
            && !materialize
            && let Some(last) = headers.last()
        {
            self.defer_flush(last.op);
            self.notify_io();
        }
        self.pending_commit = Some(PendingCommit {
            headers,
            journal_headers,
            batch_stats,
            retirements,
            owner_install: None,
            offset_effects: Vec::new(),
            offset_batch: Vec::new(),
            offset_count: ConsumerKind::ALL
                .into_iter()
                .map(|kind| self.durable_consumer_offsets.count(kind))
                .sum(),
            initial_emptied_at: self.durable_consumer_offsets.emptied_at(),
            emptied_at: None,
            incarnation: self.incarnation,
            poll_history: self.poll_history,
            applied_floor,
            from_pipeline,
            send_client_replies,
            materialize,
            index_span_limit: self.effective_size_of_messages_required_to_save(config),
            phase: CommitPhase::Start,
            next_entry: 0,
            evictable: 0,
        });
        for touched in &self.consumer_offset_dirs_touched {
            touched.set(None);
        }
        true
    }

    /// Whether a commit through `last_op` has to wait for the running flush.
    /// It would take the end of that flush for its own, and publish ops whose
    /// index the flush never wrote. The I/O lane selects the commit again once
    /// the flush ends.
    pub(super) fn running_flush_blocks_commit(
        &self,
        last_op: u64,
        has_sends: bool,
        config: &PartitionsConfig,
    ) -> bool {
        self.materialization
            .as_ref()
            .is_some_and(|running| last_op > running.through_op)
            && self.commit_materializes()
            && self.commit_flush_due(has_sends, config)
    }

    /// Whether a commit flushes its own messages when a flush is due.
    /// Replicated sends defer message materialization to maintenance. A commit
    /// run containing offset writes still needs the partition's slot before it
    /// can publish its replies.
    fn commit_materializes(&self) -> bool {
        self.durability().is_persisted() || !self.has_io_dispatcher()
    }

    fn commit_flush_due(&self, has_sends: bool, config: &PartitionsConfig) -> bool {
        if has_sends {
            self.should_persist_messages(config)
                || (self.consensus.replica_count() == 1 && self.durability().is_persisted())
        } else {
            self.control_ops_due(config) && !self.messages_wait_for_checkpoint()
        }
    }

    fn pending_commit_is_current(&self) -> bool {
        let Some(pending) = &self.pending_commit else {
            return false;
        };
        if pending.incarnation != self.incarnation
            || pending.poll_history != self.poll_history
            || pending.applied_floor != self.consensus.commit_min()
        {
            return false;
        }
        if !self
            .log
            .journal()
            .inner
            .commit_headers_match(pending.headers[0].op, &pending.journal_headers)
        {
            return false;
        }
        !pending.from_pipeline
            || self.consensus.with_pipeline(|pipeline| {
                pending.headers.iter().all(|header| {
                    pipeline
                        .entry_by_op(header.op)
                        .is_some_and(|entry| entry.header == *header)
                })
            })
    }

    fn fence_failed_commit(&mut self, header: PrepareHeader) {
        error!(
            target: "partitions::iggy_partition",
            namespace_raw = self.namespace().inner(),
            op = header.op, operation = ?header.operation,
            "partition local commit failed for a cluster-committed operation"
        );
        self.fatal = Some(FatalCommit {
            namespace_raw: self.namespace().inner(),
            op: header.op,
            operation: Some(header.operation),
        });
    }

    pub(super) fn publish_pending_commit(
        &mut self,
    ) -> Option<Vec<(PipelineEntry, Option<CachedReply>)>> {
        let pending = self.pending_commit.take()?;
        let entries = if pending.from_pipeline {
            self.consensus.with_pipeline_mut(|pipeline| {
                let mut entries = Vec::with_capacity(pending.headers.len());
                for _ in &pending.headers {
                    entries.push(pipeline.pop()?);
                }
                Some(entries)
            })
        } else {
            Some(
                pending
                    .headers
                    .iter()
                    .copied()
                    .map(PipelineEntry::new)
                    .collect(),
            )
        };
        let Some(entries) = entries else {
            self.fence_failed_commit(*pending.headers.first()?);
            return None;
        };

        for (_, effect) in &pending.offset_effects {
            self.publish_consumer_offset_effect(*effect);
            self.apply_consumer_offset_commit(effect.pending);
        }
        if let Some(emptied_at) = pending.emptied_at {
            self.durable_consumer_offsets.set_emptied_at(emptied_at);
        }
        let mut retirements = pending.retirements.into_iter().peekable();
        let mut committed = Vec::with_capacity(entries.len());
        let mut offset_keys = HashSet::new();
        for ((entry, header), batch_stats) in entries
            .into_iter()
            .zip(&pending.headers)
            .zip(&pending.batch_stats)
        {
            if let Some(batch_stats) = *batch_stats {
                self.publish_committed_batch_stats(batch_stats);
            }
            if let Some(offset) = self.pending_consumer_offset_commits.remove(&header.op) {
                let _: bool = offset_keys.insert((offset.kind, offset.consumer_id));
            }
            if let Some((_, retirement)) = retirements.next_if(|(op, _)| *op == header.op) {
                self.apply_session_retirement(retirement, pending.send_client_replies);
            }
            let reply = match self.commit_receipt(
                &entry,
                header,
                *batch_stats,
                pending.send_client_replies,
            ) {
                Ok(reply) => reply,
                Err(error) => {
                    error!(
                        target: "partitions::iggy_partition",
                        namespace_raw = self.namespace().inner(),
                        op = header.op,
                        %error,
                        "cannot retain committed partition receipt"
                    );
                    self.fence_failed_commit(*header);
                    return None;
                }
            };
            // After the receipt, so a commit that fences never leaves the
            // machines applied past `commit_min`.
            if !self.apply_post_receipt_state(header, &pending.offset_effects) {
                return None;
            }
            self.consensus.advance_commit_min(header.op);
            self.log.journal().inner.mark_committed(header.op);
            // A lifecycle completion counts only once the reporter commits the
            // fence locally, so the backups must not wait for the heartbeat.
            // Data commits are too frequent to announce one by one.
            if header.operation.is_partition_lifecycle() {
                self.consensus.request_eager_commit();
            }
            self.emit_commit_events(header);
            committed.push((entry, reply));
        }
        for (kind, consumer_id) in offset_keys {
            self.refresh_consumer_offset_reservation(kind, consumer_id);
        }
        // Released at publish, not at apply: until commit_min passes the
        // install, a reservation rescan still finds it and re-arms the latch.
        if pending.owner_install.is_some()
            && pending.owner_install == self.pending_owner_install.get()
        {
            self.pending_owner_install.set(None);
        }
        self.consensus.sync_prepare_timeout();
        self.evict_committed_prefix(pending.evictable);
        self.release_checkpointed_commands();
        for touched in &self.consumer_offset_dirs_touched {
            touched.set(None);
        }
        Some(committed)
    }

    /// Apply state-machine commands and geo position resets after the receipt
    /// of `header` is retained. Returns `false` when a command fenced the
    /// partition.
    fn apply_post_receipt_state(
        &mut self,
        header: &PrepareHeader,
        offset_effects: &[(u64, ConsumerOffsetEffect)],
    ) -> bool {
        if header.operation == Operation::StateMachineCommand {
            if !self.apply_committed_command(header) {
                return false;
            }
            self.publish_poll_visibility();
        } else if matches!(
            header.operation,
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
        ) && let Some((_, effect)) =
            offset_effects.iter().find(|(op, _)| *op == header.op)
            && effect.pending.geo_effects
        {
            let pending = effect.pending;
            match pending.mutation {
                PendingConsumerOffsetMutation::Upsert(offset) => {
                    self.apply_geo_store(header.op, pending.kind, pending.consumer_id, offset);
                }
                PendingConsumerOffsetMutation::Delete => {
                    self.apply_geo_delete(header.op, pending.kind, pending.consumer_id);
                }
            }
        }
        true
    }

    /// Forgets the sessions that a committed retirement ended, and raises the
    /// frontiers that keep them from writing here again. `as_primary` is set
    /// on the replica that committed the retirement from its pipeline, which
    /// counts the debt that it pays.
    fn apply_session_retirement(&mut self, retirement: RetireSessionsRequest, as_primary: bool) {
        for identity in retirement.identities {
            let _: bool = self
                .dedup
                .forget_session(identity.client_id, identity.session);
            self.required_metadata_frontier = self
                .required_metadata_frontier
                .max(identity.metadata_watermark);
        }
        // A finalized session absent from the slice still must not
        // start writing here, so the frontier covers the whole debt,
        // and a walk barrier covers its whole batch.
        if retirement.paid_through > self.retirement_paid_through {
            self.retirement_paid_through = retirement.paid_through;
            if as_primary {
                let paid = &self.commit_signals.retirement_debts_paid;
                paid.set(paid.get() + 1);
            }
        }
        self.required_metadata_frontier = self
            .required_metadata_frontier
            .max(retirement.paid_through)
            .max(retirement.retired_through);
    }

    /// Emits the simulator events of the local commit of `header`.
    fn emit_commit_events(&self, header: &PrepareHeader) {
        let event = CommitLogEvent {
            replica: ReplicaLogContext::from_consensus(&self.consensus, PlaneKind::Partitions),
            op: header.op,
            client_id: header.client,
            request_id: header.request,
            operation: header.operation,
            pipeline_depth: self.consensus.pipeline_len(),
        };
        emit_sim_event(SimEventKind::OperationCommitted, &event);
        emit_namespace_progress_event(
            SimEventKind::NamespaceProgressUpdated,
            &event.replica,
            header.op,
            event.pipeline_depth,
        );
    }

    /// Commands leave memory only once a checkpoint covers them, so a repair
    /// floor they lift sits where the WALs dropped them too. Past the
    /// retention caps with nothing checkpointed to drop, ask for the
    /// checkpoint.
    fn release_checkpointed_commands(&self) {
        let over = self
            .log
            .journal()
            .inner
            .release_checkpointed_commands(self.command_release_op());
        if over && let Some(persistence) = &self.persistence {
            persistence.request_checkpoint();
        }
    }

    /// The highest op whose commands may leave memory: the WAL checkpoint,
    /// which drops them too, and never past the commit point.
    fn command_release_op(&self) -> u64 {
        let commit_min = self.consensus.commit_min();
        self.persistence
            .as_ref()
            .map_or(commit_min, |persistence| persistence.checkpoint_op())
            .min(commit_min)
    }

    /// Releases checkpointed commands for `excess` bytes of the shard budget,
    /// past the retention caps. Returns how many went, and whether committed
    /// commands wait above the checkpoint, which only a checkpoint lets go.
    ///
    /// Keeps the command at the commit point: a view change reads its header
    /// from memory, and a transfer donor sends its prepare.
    pub(crate) fn release_commands_for(&self, excess: usize) -> (usize, bool) {
        let journal = &self.log.journal().inner;
        let below_commit = self.consensus.commit_min().saturating_sub(1);
        let released =
            journal.release_commands_for(self.command_release_op().min(below_commit), excess);
        let wants_checkpoint = !self.is_shutting_down()
            && self.persistence.as_ref().is_some_and(|persistence| {
                journal.commands_in(persistence.checkpoint_op() + 1..=below_commit) > 0
            });
        (released, wants_checkpoint)
    }

    /// Defers a flush through the commit point for the shard budget, only
    /// when the I/O lane starts it on its next turn. A deferred flush that
    /// the lane cannot start keeps the history busy, which blocks a transfer.
    pub(crate) fn ask_relief_flush(&mut self) -> ReliefFlush {
        if self.fatal.is_some()
            || self.materialization_missing
            || self.persistence.is_none()
            || self.is_shutting_down()
            || self.io_active.is_retiring()
        {
            return ReliefFlush::Never;
        }
        if self.maintenance.flush_through.is_some() {
            return ReliefFlush::Pending;
        }
        let commit_min = self.consensus.commit_min();
        if self.consensus.status() != consensus::Status::Normal
            || self.pending_commit.is_some()
            || self.materialization.is_some()
            || self.transition.is_some()
            || self.flushable_through(commit_min) < commit_min
        {
            return ReliefFlush::Blocked;
        }
        // Committed resident messages with no prefix to flush sit above a
        // hole, which repair or a state transfer closes.
        if self.materializable_prefix_len(commit_min) == 0 {
            return ReliefFlush::Never;
        }
        self.defer_flush(commit_min);
        self.notify_io();
        ReliefFlush::Asked
    }

    /// Every replica retains the committed result, so a promoted primary answers
    /// a retry with the original append. Returns the reply this replica sends.
    ///
    /// # Errors
    /// The receipt table refused the result, which fences the partition.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only `SendMessages` of `Operation` has a reply body of its own, and \
                  `committed_reply_body` answers every other operation"
    )]
    fn commit_receipt(
        &mut self,
        entry: &PipelineEntry,
        header: &PrepareHeader,
        batch_stats: Option<CommittedBatchStats>,
        send_client_replies: bool,
    ) -> Result<Option<CachedReply>, ClientTableWireError> {
        let auto_commit = is_auto_commit_client(header.client);
        if auto_commit && !entry.has_reply_sender() {
            return Ok(None);
        }
        let body = match header.operation {
            Operation::SendMessages => send_messages_reply_body(header.group, batch_stats),
            operation => committed_reply_body(operation),
        };
        let reply = build_reply_message(header, &body);
        if auto_commit {
            return Ok(Some(CachedReply::from(reply)));
        }
        let cached = self
            .dedup
            .commit_partition_reply(header.user_id, header.session, reply)?;
        Ok(send_client_replies.then_some(cached))
    }

    /// Captures each retirement before the walk evicts the journal prefix.
    /// Missing retry protection or append results fence the partition before
    /// apply, because an incomplete receipt cannot safely answer a retry.
    fn validate_committed_entries(
        &mut self,
        headers: &[PrepareHeader],
        batch_stats_by_entry: &[Option<CommittedBatchStats>],
    ) -> Option<Vec<(u64, RetireSessionsRequest)>> {
        let namespace_raw = self.namespace().inner();
        let mut retirements = Vec::new();
        for (header, batch_stats) in headers.iter().zip(batch_stats_by_entry) {
            if matches!(
                header.operation,
                Operation::SendMessages
                    | Operation::StoreConsumerOffset
                    | Operation::DeleteConsumerOffset
                    | Operation::InstallConsumerGroupOwner
                    | Operation::RetireConsumerGroupOwners
                    | Operation::StateMachineCommand
            ) && (header.partition_incarnation != self.created_revision()
                || self.history_deleted())
            {
                self.fence_failed_commit(*header);
                return None;
            }
            let configured_capacity =
                (!self.dedup.capacity_committed()).then(|| self.dedup.capacity());
            let retirement = (header.operation == Operation::RetireSession)
                .then(|| {
                    let prepare = self.log.journal().inner.repair_entry(header.op)?;
                    RetireSessionsRequest::decode_from(
                        prepare
                            .as_slice()
                            .get(iggy_binary_protocol::HEADER_SIZE..)?,
                    )
                    .ok()
                })
                .flatten();
            if self
                .dedup
                .commit_capacity(header.retry_capacity as usize)
                .is_err()
                || (header.operation == Operation::SendMessages && batch_stats.is_none())
                || (header.operation == Operation::RetireSession && retirement.is_none())
                || (header.operation == Operation::StateMachineCommand
                    && !self.committed_command_is_held(header))
            {
                error!(
                    target: "partitions::iggy_partition",
                    namespace_raw,
                    op = header.op,
                    "committed partition entry lacks valid retry protection or append result"
                );
                self.fatal = Some(FatalCommit {
                    namespace_raw,
                    op: header.op,
                    operation: Some(header.operation),
                });
                return None;
            }
            if let Some(configured_capacity) = configured_capacity
                && configured_capacity != self.dedup.capacity()
            {
                warn!(
                    target: "partitions::iggy_partition",
                    namespace_raw,
                    configured_capacity,
                    committed_capacity = self.dedup.capacity(),
                    "partition retry capacity is fixed by committed state; ignoring local configuration"
                );
            }
            if let Some(identity) = retirement {
                retirements.push((header.op, identity));
            }
        }
        Some(retirements)
    }

    pub(super) async fn deliver_commit_replies(
        &self,
        committed: impl IntoIterator<Item = (PipelineEntry, Option<CachedReply>)>,
    ) {
        for (mut entry, reply) in committed {
            let Some(reply) = reply else {
                continue;
            };
            let header = entry.header;
            if is_auto_commit_client(header.client) {
                if let Some(sender) = entry.take_reply_sender() {
                    // A waiter that stopped waiting has no use for the reply.
                    let _: Option<()> = sender.send(reply.into_message()).ok();
                }
                continue;
            }
            let event = CommitLogEvent {
                replica: ReplicaLogContext::from_consensus(&self.consensus, PlaneKind::Partitions),
                op: header.op,
                client_id: header.client,
                request_id: header.request,
                operation: header.operation,
                pipeline_depth: self.consensus.pipeline_len(),
            };
            emit_sim_event(SimEventKind::ClientReplyEmitted, &event);
            if let Some(sender) = entry.take_reply_sender() {
                // A waiter that stopped waiting has no use for the reply.
                let _: Option<()> = sender.send(reply.into_message()).ok();
            } else if let Err(error) = self
                .consensus
                .message_bus()
                .send_to_client(header.client, reply.into_wire_bytes())
                .await
            {
                debug!(
                    target: "partitions::iggy_partition",
                    namespace_raw = self.namespace().inner(),
                    client = header.client, op = header.op, %error,
                    "client reply has no route by client id"
                );
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn flush_consumer_offset_directories_for(
        &self,
        kinds: [bool; ConsumerKind::COUNT],
    ) -> [bool; ConsumerKind::COUNT] {
        let job = self.prepare_consumer_offset_directories(kinds);
        let result = job.execute_with_storage(&self.storage()).await;
        self.accept_consumer_offset_directories(&result);
        result.failed
    }

    /// Selects the dirty offset directories of `kinds`, indexed by
    /// [`ConsumerKind::index`].
    pub(super) fn prepare_consumer_offset_directories(
        &self,
        kinds: [bool; ConsumerKind::COUNT],
    ) -> crate::io::OffsetDirectoriesIoJob {
        let attempted = std::array::from_fn(|index| {
            kinds[index] && self.consumer_offset_dirs_dirty[index].get()
        });
        let paths = std::array::from_fn(|index| {
            if attempted[index] {
                self.consumer_offsets_dir(ConsumerKind::ALL[index])
                    .map(str::to_owned)
            } else {
                None
            }
        });
        crate::io::OffsetDirectoriesIoJob {
            paths,
            attempted,
            #[cfg(test)]
            fault: self.consumer_offset_dir_sync_fault.get(),
        }
    }

    /// A failed directory stays dirty for the next attempt.
    pub(super) fn accept_consumer_offset_directories(
        &self,
        result: &crate::io::OffsetDirectoriesIoResult,
    ) {
        for index in 0..result.attempted.len() {
            if result.synced[index] {
                self.finish_consumer_offset_dir_sync(index);
            } else if result.attempted[index] && !result.failed[index] {
                // A kind without a directory has no entry to make durable.
                self.consumer_offset_dirs_dirty[index].set(false);
            }
        }
    }

    fn finish_consumer_offset_dir_sync(&self, index: usize) {
        #[cfg(test)]
        self.offset_dir_sync_count
            .set(self.offset_dir_sync_count.get() + 1);
        self.consumer_offset_dirs_dirty[index].set(false);
    }

    pub(super) fn mark_consumer_offset_dir_dirty(&self, kind: ConsumerKind) {
        self.consumer_offset_dirs_dirty[kind.index()].set(true);
    }

    /// Keys of `kind` whose offset file could not be loaded or unlinked.
    #[must_use]
    pub fn stranded_consumer_offset_count(&self, kind: ConsumerKind) -> usize {
        self.consumer_offset_capacity_for(kind).stranded_count()
    }

    /// Batch stats for each drained entry, positionally parallel to `drained`.
    /// Every entry contributes exactly one slot (`None` for the operations that
    /// carry no batch), which is what makes the pairing correct by
    /// construction; keying on `op` instead would let a lookup miss attribute
    /// one batch's offsets to another entry's reply.
    fn resolve_committed_batch_stats(
        &self,
        drained: &[PrepareHeader],
    ) -> Vec<Option<CommittedBatchStats>> {
        drained
            .iter()
            .map(|entry| {
                if entry.operation != Operation::SendMessages {
                    return None;
                }
                match self.committed_batch_stats_for_prepare(entry) {
                    Ok(batch_stats) => batch_stats,
                    Err(error) => {
                        warn!(
                            target: "iggy.partitions.diag",
                            plane = "partitions",
                            replica_id = self.consensus.replica(),
                            namespace_raw = self.namespace().inner(),
                            op = entry.op,
                            operation = ?entry.operation,
                            %error,
                            "failed to resolve committed visible offset for partition entry"
                        );
                        None
                    }
                }
            })
            .collect()
    }

    fn publish_committed_batch_stats(&mut self, batch_stats: CommittedBatchStats) {
        if let Some(producer) = batch_stats.producer {
            self.producers.record(&StampedBatch {
                producer,
                message_count: batch_stats.message_count,
                base_offset: batch_stats.base_offset,
                timestamp: batch_stats.timestamp,
            });
            if !self.stats.has_producers() {
                self.stats.set_has_producers(true);
            }
        }
        self.read_policy.note_batch(batch_stats.size_bytes);
        let end_offset = batch_stats.end_offset();
        if let Some((placement, placed_checksum)) = batch_stats.placed {
            self.take_proof_row(&batch_stats, placement, placed_checksum);
        } else if let Some(proofs) = self.fresh_proofs.as_deref_mut() {
            proofs.pass(batch_stats.base_offset, end_offset.saturating_add(1));
        }
        // The committed counter now names data, which is what makes
        // it pollable and persistable. Outside the recovered-offset
        // guard below: that guard only skips re-counting stats a
        // previous life already persisted, and those offsets are
        // committed either way.
        self.note_committed_seeded();
        // A repaired batch at or below the boot-time recovered
        // durable offset was already counted (and persisted)
        // before the restart; skip it. Live traffic always sits
        // above the (immutable) line.
        if self
            .recovered_durable_offset
            .is_none_or(|durable| end_offset > durable)
        {
            self.offset.store(end_offset, Ordering::Release);
            self.committed_bytes = self.committed_bytes.saturating_add(batch_stats.size_bytes);
            self.long_term_backlog.add(batch_stats.size_bytes);
            self.stats.set_current_offset(end_offset);
            // Advance the aggregate stats with the visible offset. Disk
            // persistence is threshold-gated in `commit_messages`, which
            // must not also touch these counters or committed messages
            // would be double-counted once they flush.
            self.stats
                .increment_messages_count(u64::from(batch_stats.message_count));
            self.stats.increment_size_bytes(batch_stats.size_bytes);
        }
    }

    /// Keep the proof row of a placed batch that committed here, on every
    /// replica. The primary's shard is told that one waits.
    fn take_proof_row(
        &mut self,
        batch_stats: &CommittedBatchStats,
        placement: Placement,
        placed_checksum: u64,
    ) {
        let long_term_floor = self.long_term_floor();
        let primary = self.consensus.is_primary();
        let proofs = self.fresh_proofs.get_or_insert_default();
        proofs.commit(
            FreshProofRow {
                object_id: FreshObjectId::from_raw(placement.object_id),
                position: placement.position,
                base_offset: batch_stats.base_offset,
                base_timestamp: batch_stats.timestamp,
                message_count: batch_stats.message_count,
                placed_checksum,
            },
            placement.proven_below,
            long_term_floor,
        );
        if primary {
            proofs.want();
        }
        if let Some(remote) = &self.remote_segments {
            remote.note_fresh_commit(
                self.namespace(),
                placement.object_id,
                batch_stats.end_offset(),
            );
        }
    }

    /// Read the committed batch's own stamps back out of the journal.
    ///
    /// INVARIANT: two replicas can never report a different `base_offset` for
    /// the same batch. Backups do re-stamp from their own `dirty_offset` in
    /// `append_messages`, so the guarantee is not "the bytes are replicated";
    /// it rests on three mechanisms. The backup gap check drops any prepare
    /// that is not `current_op + 1`, so every replica stamps a partition's
    /// batches in the primary's order off the same counter.
    /// `append_repaired_send_messages` journals a repaired prepare with its
    /// embedded stamps instead of re-stamping, so filling a hole out of live
    /// order cannot re-mint offsets. And that same path advances the counter
    /// with `dirty.max(last_offset)`, so a repaired window below the recovered
    /// durable end cannot rewind it and hand the next live batch offsets that
    /// were already issued.
    ///
    /// `repair_entry` is deliberate: it never awaits, and it falls back to the
    /// evicted ring, which the resident-only lookup does not.
    fn committed_batch_stats_for_prepare(
        &self,
        prepare_header: &PrepareHeader,
    ) -> Result<Option<CommittedBatchStats>, IggyError> {
        let entry = self
            .log
            .journal()
            .inner
            .repair_entry(prepare_header.op)
            // A resident slot can read back empty, which the caller must treat
            // as a miss and not as a zero-message batch.
            .filter(|entry| !entry.is_empty())
            .ok_or(IggyError::InvalidCommand)?;
        // Trusted (no batch-hash): the entry was read back from this replica's
        // own journal, where it was stamped/validated at append; only header
        // stats are needed, so re-hashing the ~1 MiB blob is redundant.
        let batch = decode_prepare_batch_trusted(entry.as_slice())
            .map_err(|_| IggyError::InvalidCommand)?;
        let message_count = batch.header.message_count;
        if message_count == 0 {
            return Ok(None);
        }

        // The size is the batch's own, also when only a placed batch stands
        // in for it here: it is what the partition's messages weigh.
        Ok(Some(CommittedBatchStats {
            base_offset: batch.header.base_offset,
            message_count,
            size_bytes: batch.header.total_size() as u64,
            producer: batch.header.producer,
            timestamp: batch.header.base_timestamp,
            placed: batch
                .placement
                .map(|placement| (placement, batch.body_checksum)),
        }))
    }

    pub(super) fn parse_consumer_offset_request(
        operation: Operation,
        message: &Message<RoutedRequestHeader>,
    ) -> Result<(ConsumerKind, u32, Option<u64>, AckLevel), IggyError> {
        let total_size =
            usize::try_from(message.header().size).map_err(|_| IggyError::InvalidCommand)?;
        let body = message
            .as_slice()
            .get(std::mem::size_of::<RoutedRequestHeader>()..total_size)
            .ok_or(IggyError::InvalidCommand)?;
        PendingConsumerOffsetCommit::parse_consumer_offset_payload(operation, body)
    }

    /// Send `header`'s deny reply with `status` on `ReplyHeader.status` (empty
    /// body, op=0), logging a WARN under `send_fail_label` if the reply send
    /// fails. Callers deny on the primary, before the op enters the pipeline,
    /// so nothing replicates. `waiter` is the submit's in-process channel,
    /// taken by the caller.
    pub(super) async fn send_partition_deny_or_log(
        consensus: &VsrConsensus<B>,
        header: &RoutedRequestHeader,
        status: u32,
        send_fail_label: &'static str,
        waiter: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        if waiter.is_none() && is_auto_commit_client(header.client) {
            return;
        }
        let reply = build_deny_reply_from_request(consensus, header, status);
        if let Some(waiter) = waiter {
            // A waiter that stopped waiting has no use for the denial.
            let _: Option<()> = waiter.send(reply).ok();
            return;
        }
        Self::deliver_reply_or_log(consensus, header, reply.into(), None, send_fail_label).await;
    }

    /// Deliver an admission-time reply (a deny, or an absorbed duplicate's
    /// success). When `waiter` is present the reply goes there: `header.client`
    /// is then the VSR consensus id, which the bus cannot route. Otherwise the
    /// bus carries it, and a failed send logs a WARN under `send_fail_label`.
    pub(super) async fn deliver_reply_or_log(
        consensus: &VsrConsensus<B>,
        header: &RoutedRequestHeader,
        reply: CachedReply,
        waiter: Option<consensus::Sender<Message<ReplyHeader>>>,
        send_fail_label: &'static str,
    ) {
        if let Some(waiter) = waiter {
            // A waiter that stopped waiting has no use for the reply.
            let _: Option<()> = waiter.send(reply.into_message()).ok();
            return;
        }
        if let Err(send_error) = consensus
            .message_bus()
            .send_to_client(header.client, reply.into_wire_bytes())
            .await
        {
            emit_partition_diag(
                tracing::Level::WARN,
                &PartitionDiagEvent::new(
                    ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                    send_fail_label,
                )
                .with_operation(header.operation)
                .with_error(send_error.to_string()),
            );
        }
    }

    pub(super) fn restage_consumer_offset_from_journal(
        &self,
        op: u64,
    ) -> Result<PendingConsumerOffsetCommit, IggyError> {
        let entry = self
            .log
            .journal()
            .inner
            .repair_entry(op)
            .ok_or(IggyError::InvalidCommand)?;
        let bytes = entry.as_slice();
        let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            bytes
                .get(..size_of::<PrepareHeader>())
                .ok_or(IggyError::InvalidCommand)?,
        )
        .map_err(|_| IggyError::InvalidCommand)?;
        let body = bytes
            .get(size_of::<PrepareHeader>()..header.size as usize)
            .ok_or(IggyError::InvalidCommand)?;
        PendingConsumerOffsetCommit::decode(header, body)
    }
}

impl PendingConsumerOffsetCommit {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the two consumer offset `Operation`s named here restage an offset commit, \
                  and every other operation of the protocol is refused as `InvalidCommand`"
    )]
    pub(super) fn decode(header: &PrepareHeader, body: &[u8]) -> Result<Self, IggyError> {
        let (payload, owner_generation) =
            split_prepared_offset(body).map_err(|_| IggyError::InvalidCommand)?;
        let (kind, consumer_id, offset, _) =
            Self::parse_consumer_offset_payload(header.operation, payload)?;
        let mut pending = match header.operation {
            Operation::StoreConsumerOffset => {
                let offset = offset.ok_or(IggyError::InvalidCommand)?;
                if is_auto_commit_client(header.client) {
                    Self::upsert_auto_commit(kind, consumer_id, offset)
                } else {
                    Self::upsert(kind, consumer_id, offset)
                }
            }
            Operation::DeleteConsumerOffset => Self::delete(kind, consumer_id),
            _ => return Err(IggyError::InvalidCommand),
        };
        pending.owner_generation = owner_generation;
        pending.link_revision = link_store_revision(header.operation, kind, payload);
        pending.geo_effects = body.first() == Some(&PREPARED_OFFSET_TAG);
        Ok(pending)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the two consumer offset `Operation`s named here carry an offset payload, \
                  and every other operation of the protocol is refused as `InvalidCommand`"
    )]
    fn parse_consumer_offset_payload(
        operation: Operation,
        body: &[u8],
    ) -> Result<(ConsumerKind, u32, Option<u64>, AckLevel), IggyError> {
        // Decode through the typed wire requests: the consumer is a
        // `WireConsumer` (kind + variable-length identifier), not a fixed
        // `[kind, u32]` prefix, so hand-rolled offsets would key the
        // committed offset under a garbled consumer id and reads (which
        // decode properly) would never find it.
        let (consumer, offset, ack) = match operation {
            Operation::StoreConsumerOffset => {
                let request = StoreConsumerOffsetRequest::decode_from(body)
                    .map_err(|_| IggyError::InvalidCommand)?;
                (request.consumer, Some(request.offset), request.ack)
            }
            Operation::DeleteConsumerOffset => {
                let request = DeleteConsumerOffsetRequest::decode_from(body)
                    .map_err(|_| IggyError::InvalidCommand)?;
                (request.consumer, None, request.ack)
            }
            _ => return Err(IggyError::InvalidCommand),
        };
        let kind = ConsumerKind::from_code(consumer.kind)?;
        // Named consumers hash to a stable u32 (mirrors the legacy
        // `PollingConsumer::resolve_consumer_id`), so writes key the offset
        // table identically to the read path's resolution.
        let consumer_id = match &consumer.id {
            WireIdentifier::Numeric(id) => *id,
            WireIdentifier::String(name) => iggy_common::calculate_32(name.as_str().as_bytes()),
        };
        Ok((kind, consumer_id, offset, ack))
    }
}

/// The revision that the body `body` of an `operation` of a `kind` consumer
/// names after the request, which only a link's store of an external group's
/// offset carries, see [`StoreLinkOffsetRequest`].
pub(super) fn link_store_revision(
    operation: Operation,
    kind: ConsumerKind,
    body: &[u8],
) -> Option<u64> {
    (operation == Operation::StoreConsumerOffset && kind == ConsumerKind::ExternalGroup)
        .then(|| StoreLinkOffsetRequest::revision_of(body))
        .flatten()
}
