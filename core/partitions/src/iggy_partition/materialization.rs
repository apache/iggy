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
    CommitStep, IggyPartition, MaterializationChunk, MaterializationPhase, MaterializationStep,
    PendingMaterialization, PendingMaterializationSave, accumulate_committed_info,
    materialization_batch_meta, peek_op, peek_operation, rolls_by_age,
};
use crate::PartitionsConfig;
use crate::journal::BodyPosition;
use crate::log::JournalInfo;
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{IggyByteSize, IggyError};
use journal::partition_journal::SegmentPosition;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::iobuf::Frozen;
use std::rc::Rc;
use std::sync::atomic::Ordering;

use tracing::warn;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    #[cfg(test)]
    pub(super) async fn commit_messages(
        &mut self,
        config: &PartitionsConfig,
        through_op: u64,
    ) -> Result<bool, IggyError> {
        if std::mem::take(&mut self.injected_commit_failure) {
            return Err(IggyError::CannotSaveMessagesToSegment);
        }
        self.commit_messages_inner(
            config,
            self.consensus.replica_count() == 1 && self.durability().is_persisted(),
            through_op,
        )
        .await
    }

    /// Flush the committed journal prefix to segment storage regardless of
    /// the `messages_required_to_save` thresholds.
    ///
    /// Shutdown-path counterpart of the commit-time persist gate: a graceful
    /// stop must not lose committed messages that were still resident in the
    /// in-memory journal (consumer offsets are persisted eagerly, so losing
    /// the messages would fail recovery with an offset ahead of the data).
    ///
    /// Returns `false` while the mounted owner's flush is pending. The caller
    /// retries through its existing protocol state after completion service.
    ///
    /// # Errors
    ///
    /// Returns [`IggyError`] when writing the committed batches or their
    /// index entries to segment storage fails.
    pub async fn flush_committed_messages(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<bool, IggyError> {
        if self.has_io_dispatcher() {
            if self.fatal.is_some() {
                return Err(IggyError::CannotSyncFile);
            }
            if self.history_is_busy() {
                return Ok(false);
            }
            let through = self.consensus.commit_max();
            if self
                .flush_completed_through
                .is_some_and(|completed| completed >= through)
                && self.materializable_prefix_len(through) == 0
            {
                return Ok(true);
            }
            self.request_flush(through);
            return Ok(false);
        }
        if let Some(persistence) = self
            .persistence
            .as_ref()
            .filter(|persistence| persistence.segment_checkpoint().is_some())
        {
            // A power loss can take segment bytes that the published WAL frontier does not cover.
            persistence.sync();
            self.start_persistence();
            // Shutdown and transfer must finish the flush, but never drain while
            // holding the lock used to append new messages.
            persistence
                .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
                .await
                .map_err(|error| {
                    warn!(target: "partitions::iggy_partition", %error, "cannot flush committed partition messages");
                    IggyError::CannotSyncFile
                })?;
        }
        if self
            .commit_messages_inner(config, true, self.consensus.commit_max())
            .await?
        {
            Ok(true)
        } else {
            Err(IggyError::CannotSyncFile)
        }
    }

    pub(super) fn should_persist_messages(&self, config: &PartitionsConfig) -> bool {
        let journal_info = self.log.journal().info;
        // The existing thresholds include both committed and uncommitted batches.
        let messages_due = journal_info.messages_count > 0
            && (self.log.active_segment().is_full()
                || journal_info.messages_count >= self.effective_messages_required_to_save(config)
                || journal_info.size.as_bytes_u64()
                    >= self.effective_size_of_messages_required_to_save(config));
        messages_due || self.control_ops_due(config)
    }

    /// Consumer offset ops count toward no message threshold, yet the flush
    /// is the journal's only eviction, so they get the message-count bound of
    /// their own: without it a consume-only partition keeps one auto-commit
    /// op per poll resident until a producer happens to trip a flush.
    pub(super) fn control_ops_due(&self, config: &PartitionsConfig) -> bool {
        self.log.journal().inner.resident_control_ops()
            >= self.effective_messages_required_to_save(config) as usize
    }

    /// Materialize inline for partitions without a dispatcher. Returns false
    /// while the captured prefix is pending in the WAL. While a view fence is up
    /// it flushes no further than `commit_min`.
    pub(super) async fn commit_messages_inner(
        &mut self,
        config: &PartitionsConfig,
        force: bool,
        through_op: u64,
    ) -> Result<bool, IggyError> {
        self.settle_retention_trim().await?;
        if self.materialization.is_none() {
            if self.log.journal().inner.is_empty()
                || (!force && !self.should_persist_messages(config))
            {
                return Ok(true);
            }
            if !self.begin_materialization(
                through_op,
                self.effective_size_of_messages_required_to_save(config),
            )? {
                return Ok(false);
            }
            if self.materialization.is_none() {
                return Ok(true);
            }
        }
        loop {
            match self.drive_materialization()? {
                MaterializationStep::Progress => {}
                MaterializationStep::Pending => return Ok(false),
                MaterializationStep::Ready => {
                    if let Some(job) = self.capture_materialization(config)? {
                        let result = job.execute().await;
                        self.accept_materialization_phase(result)?;
                    }
                }
                MaterializationStep::Complete => return Ok(true),
            }
        }
    }

    pub(super) fn begin_materialization(
        &mut self,
        through_op: u64,
        index_span_limit: u64,
    ) -> Result<bool, IggyError> {
        if self.materialization.is_some() {
            return Ok(true);
        }
        let mut through_op = self.consensus.commit_max().min(through_op);
        // Forced flushes (shutdown, transfer offers) reach here without the walk:
        // nothing above an unproven window may land in a segment.
        if self.view_fenced() || self.consensus.view_log_unproven() {
            through_op = through_op.min(self.consensus.commit_min());
        }
        let prefix_len = self.materializable_prefix_len(through_op);
        if prefix_len == 0 {
            return Ok(true);
        }
        if !self.materialization_prefix_is_ready(prefix_len, through_op)? {
            return Ok(false);
        }
        self.materialization = Some(Box::new(PendingMaterialization {
            index_span_limit,
            incarnation: self.incarnation,
            poll_history: self.poll_history,
            through_op,
            prefix_len,
            next_entry: 0,
            durable_offset: None,
            phase: MaterializationPhase::Inspect,
            save: None,
            checksum: None,
            digest: None,
        }));
        Ok(true)
    }

    /// Front journal entries a flush through `through` may materialize. Repair
    /// backfill and a live tail during rejoin append below resident ops, so op
    /// order is restored first unless a materialization addresses entries by
    /// position. A commit's deferred eviction count survives the sort: it counts
    /// a written run that started at the lowest resident op, and anything that
    /// sorts ahead of it was absent then and lies at or below the commit point
    /// or the evicted ops, so it is on disk too.
    pub(super) fn materializable_prefix_len(&self, through: u64) -> usize {
        let journal = &self.log.journal().inner;
        if self.materialization.is_none() && journal.sort_by_op() {
            // Sorting moves slots under a suffix snapshot, as eviction does.
            self.consensus.note_journal_mutation();
        }
        journal.committed_prefix_len(self.consensus.commit_min(), through)
    }

    /// Prove that this prefix can be written without changing the active segment.
    /// Used only while a checkpoint is staging, so ordinary commits do not plan
    /// their materialization twice.
    pub(super) fn materialization_may_rotate(&self, prefix_len: usize) -> bool {
        if prefix_len == 0 {
            return false;
        }
        let segment = self.log.active_segment();
        if segment.size >= segment.max_size
            || !matches!(self.next_batch_starts_after_gap(0, prefix_len), Ok(None))
        {
            return true;
        }
        !self
            .plan_materialization_chunk(0, prefix_len, None)
            .is_ok_and(|chunk| {
                chunk.end_entry == prefix_len
                    && segment
                        .size
                        .as_bytes_u64()
                        .saturating_add(chunk.info.size.as_bytes_u64())
                        < segment.max_size.as_bytes_u64()
            })
    }

    #[expect(
        clippy::expect_used,
        reason = "`materialization` was present at the top, and every call before each `expect` \
                  takes `&self`, so none of them cleared it"
    )]
    pub(super) fn drive_materialization(&mut self) -> Result<MaterializationStep, IggyError> {
        let inspected = self
            .materialization
            .as_ref()
            .ok_or(IggyError::CannotWriteToFile)?;
        if inspected.incarnation != self.incarnation || inspected.poll_history != self.poll_history
        {
            return Err(IggyError::CannotWriteToFile);
        }
        match inspected.phase {
            MaterializationPhase::Save(_) | MaterializationPhase::Rotate { .. } => {
                return Ok(MaterializationStep::Ready);
            }
            MaterializationPhase::Saving(_) | MaterializationPhase::Rotating => {
                return Ok(MaterializationStep::Pending);
            }
            MaterializationPhase::Inspect => {}
        }
        if !self.materialization_prefix_is_ready(inspected.prefix_len, inspected.through_op)? {
            return Ok(MaterializationStep::Pending);
        }
        let segment = self.log.active_segment();
        let roll_requested = self.log.journal().inner.with_entries(|entries| {
            inspected.next_entry < inspected.prefix_len
                && entries
                    .get(inspected.next_entry)
                    .is_some_and(|entry| peek_operation(entry) == Operation::RollSegment)
        });
        if roll_requested {
            return self.materialize_roll();
        }
        if let Some(start_offset) =
            self.next_batch_starts_after_gap(inspected.next_entry, inspected.prefix_len)?
        {
            if self.holds_log_in_memory() {
                self.start_in_memory_segment(start_offset, true);
                return Ok(MaterializationStep::Progress);
            }
            self.materialization
                .as_mut()
                .expect("materialization exists")
                .phase = MaterializationPhase::Rotate {
                start_offset,
                after_gap: true,
            };
            return Ok(MaterializationStep::Ready);
        }
        if segment.size.as_bytes_u64() >= segment.max_size.as_bytes_u64()
            || self.next_batch_rolls(inspected.next_entry, inspected.prefix_len)?
        {
            let next_offset = segment
                .end_offset
                .checked_add(1)
                .ok_or(IggyError::CannotWriteToFile)?;
            self.materialization
                .as_mut()
                .expect("materialization exists")
                .phase = MaterializationPhase::Rotate {
                start_offset: next_offset,
                after_gap: false,
            };
            return Ok(MaterializationStep::Ready);
        }
        if inspected.next_entry == inspected.prefix_len {
            let finished = self.materialization.take().expect("materialization exists");
            if self
                .maintenance
                .flush_through
                .is_some_and(|through| through <= finished.through_op)
            {
                self.finish_flush();
            }
            self.evict_committed_prefix(finished.prefix_len);
            if self.pending_commit.is_none()
                && let Some(offset) = finished.durable_offset
            {
                self.note_committed_seeded();
                // A Replicated flush runs behind commits that already
                // published a higher offset.
                let visible = self.offset.fetch_max(offset, Ordering::AcqRel).max(offset);
                self.stats.set_current_offset(visible);
            }
            return Ok(MaterializationStep::Complete);
        }
        self.stage_materialization_chunk(inspected.next_entry, inspected.prefix_len)
    }

    #[expect(
        clippy::expect_used,
        reason = "the caller found a pending materialization before dispatching its next step"
    )]
    fn materialize_roll(&mut self) -> Result<MaterializationStep, IggyError> {
        let segment = self.log.active_segment();
        let in_memory = self.holds_log_in_memory();
        let segment_is_empty = segment.size.as_bytes_u64() == 0;
        let next_offset = segment
            .end_offset
            .checked_add(1)
            .ok_or(IggyError::CannotWriteToFile)?;
        let pending = self
            .materialization
            .as_mut()
            .expect("materialization exists");
        pending.next_entry += 1;
        if segment_is_empty {
            // The WAL treats consecutive rolls at an empty tail as one
            // boundary. Consume the marker without creating another
            // empty segment, so materialization keeps the same layout.
            return Ok(MaterializationStep::Progress);
        }
        if in_memory {
            self.start_in_memory_segment(next_offset, false);
            return Ok(MaterializationStep::Progress);
        }
        pending.phase = MaterializationPhase::Rotate {
            start_offset: next_offset,
            after_gap: false,
        };
        Ok(MaterializationStep::Ready)
    }

    /// Plans the chunk that starts at `next_entry`. A chunk with no index is
    /// skipped. One that no open writer or segment checkpoint holds is accepted
    /// in place. Any other is staged as saves of at most `io_bytes_max` bytes.
    #[expect(
        clippy::expect_used,
        reason = "`drive_materialization`, the only caller, found `materialization` present, and \
                  `plan_materialization_chunk` takes `&self`"
    )]
    fn stage_materialization_chunk(
        &mut self,
        next_entry: usize,
        prefix_len: usize,
    ) -> Result<MaterializationStep, IggyError> {
        let chunk = self.plan_materialization_chunk(next_entry, prefix_len, None)?;
        if chunk.index.is_some()
            && self.log.index_writers().last().is_none_or(Option::is_none)
            && self
                .log
                .messages_writers()
                .last()
                .is_none_or(Option::is_none)
            && self
                .persistence
                .as_ref()
                .is_none_or(|persistence| persistence.segment_checkpoint().is_none())
        {
            let segment = self.log.active_segment_mut();
            segment.size = IggyByteSize::from(
                segment
                    .size
                    .as_bytes_u64()
                    .checked_add(chunk.info.size.as_bytes_u64())
                    .ok_or(IggyError::CannotWriteToFile)?,
            );
            self.accept_materialization_chunk(chunk)?;
            return Ok(MaterializationStep::Progress);
        }
        let piece = if chunk.allocation_charge > self.io_bytes_max.get() {
            self.plan_materialization_chunk(
                chunk.first_entry,
                chunk.end_entry,
                Some(self.io_bytes_max.get()),
            )?
        } else {
            chunk
        };
        let pending = self
            .materialization
            .as_mut()
            .expect("materialization exists");
        if chunk.index.is_none() {
            pending.next_entry = chunk.end_entry;
            return Ok(MaterializationStep::Progress);
        }
        pending.save = Some(PendingMaterializationSave { chunk, written: 0 });
        pending.phase = MaterializationPhase::Save(piece);
        Ok(MaterializationStep::Ready)
    }

    fn materialization_prefix_is_ready(
        &self,
        prefix_len: usize,
        through_op: u64,
    ) -> Result<bool, IggyError> {
        if let Some(persistence) = self
            .persistence
            .as_ref()
            .filter(|persistence| persistence.segment_checkpoint().is_some())
        {
            if persistence.failure().is_some() {
                return Err(IggyError::CannotSyncFile);
            }
            let last_send = self.log.journal().inner.with_entries(|entries| {
                entries
                    .iter()
                    .take(prefix_len)
                    .rev()
                    .find(|entry| peek_operation(entry) == Operation::SendMessages)
                    .map(peek_op)
            });
            if last_send.is_some_and(|op| op > through_op) {
                return Err(IggyError::CannotWriteToFile);
            }
            if last_send.is_some_and(|op| {
                if self.durability().is_persisted() {
                    !persistence.is_durable_through(op)
                } else {
                    !persistence.is_written_through(op)
                }
            }) {
                return Ok(false);
            }
        }

        Ok(true)
    }

    /// The last offset the active segment, or a recovered durable tail, already
    /// holds. Batches at or below it are on disk and never materialized again.
    fn materialization_persisted_end(&self) -> Option<u64> {
        let segment = self.log.active_segment();
        if segment.size.as_bytes_u64() == 0 {
            segment.start_offset.checked_sub(1)
        } else {
            Some(segment.end_offset)
        }
        .max(self.recovered_durable_offset)
    }

    /// The base offset of the next batch the prefix still has to materialize,
    /// when that batch continues the log above the last offset the active
    /// segment holds. It opens a segment at its base offset: a segment holds
    /// a run of offsets with no gap, on every replica alike, because the
    /// batch itself says so.
    fn next_batch_starts_after_gap(
        &self,
        first_entry: usize,
        prefix_len: usize,
    ) -> Result<Option<u64>, IggyError> {
        let persisted_end = self.materialization_persisted_end();
        self.log.journal().inner.with_entries(|entries| {
            let entries = (first_entry <= prefix_len && prefix_len <= entries.len())
                .then(|| entries.range(first_entry..prefix_len))
                .ok_or(IggyError::CannotWriteToFile)?;
            for entry in entries {
                if peek_operation(entry) == Operation::RollSegment {
                    break;
                }
                if let Some(meta) = materialization_batch_meta(entry, persisted_end)? {
                    // A log that holds nothing yet continues above zero.
                    let after_gap = persisted_end
                        .map_or(meta.starts_after_gap && meta.base_offset > 0, |end| {
                            meta.continues_after(end)
                        });
                    return Ok(after_gap.then_some(meta.base_offset));
                }
            }
            Ok(None)
        })
    }

    /// Whether the next batch the prefix still has to materialize starts the
    /// next segment instead of extending the non-empty active one, as the WAL
    /// decides at prepare: it is stamped `segment_max_age` or more past the
    /// segment's first batch, or it has the other shape.
    fn next_batch_rolls(&self, first_entry: usize, prefix_len: usize) -> Result<bool, IggyError> {
        let max_age = self.effective_segment_max_age();
        let segment = self.log.active_segment();
        if segment.size.as_bytes_u64() == 0 {
            return Ok(false);
        }
        let persisted_end = self.materialization_persisted_end();
        self.log.journal().inner.with_entries(|entries| {
            let entries = (first_entry <= prefix_len && prefix_len <= entries.len())
                .then(|| entries.range(first_entry..prefix_len))
                .ok_or(IggyError::CannotWriteToFile)?;
            for entry in entries {
                if let Some(meta) = materialization_batch_meta(entry, persisted_end)? {
                    return Ok(meta.placed != segment.holds_placed
                        || rolls_by_age(max_age, segment.start_timestamp, meta.base_timestamp));
                }
            }
            Ok(false)
        })
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one walk over the committed journal entries, whose stop rules share the \
                  running chunk state"
    )]
    fn plan_materialization_chunk(
        &self,
        first_entry: usize,
        prefix_len: usize,
        bytes_max: Option<usize>,
    ) -> Result<MaterializationChunk, IggyError> {
        // TODO: Validate reference-WAL batches by borrowing, then reserve only
        // retained index state. Coalesce adjacent index spans within that budget.
        let segment = self.log.active_segment();
        let position = segment.size.as_bytes_u64();
        let persisted_end = self.materialization_persisted_end();
        let max_age = self.effective_segment_max_age();
        let mut chunk = MaterializationChunk {
            first_entry,
            end_entry: first_entry,
            persisted_end,
            buffers: 0,
            allocation_charge: 0,
            index: None,
            info: JournalInfo::default(),
            placed: segment.holds_placed,
            first_after_gap: false,
        };
        // Reference-WAL bodies can run ahead while an index job waits. Bound
        // each index's span without writing those bodies a second time.
        let index_span_limit = self
            .persistence
            .as_ref()
            .filter(|persistence| persistence.segment_checkpoint().is_some())
            .and_then(|_| {
                self.materialization
                    .as_ref()
                    .map(|pending| pending.index_span_limit)
            });
        self.log.journal().inner.with_entries(|entries| {
            let entries = (first_entry <= prefix_len && prefix_len <= entries.len())
                .then(|| entries.range(first_entry..prefix_len))
                .ok_or(IggyError::CannotWriteToFile)?;
            let mut backing = 0_usize;
            let mut file_position = position;
            for entry in entries {
                // A committed roll is a physical boundary, not just another
                // control entry. Stop the current write before it so the next
                // drive pass can rotate the active segment at this operation.
                if peek_operation(entry) == Operation::RollSegment {
                    break;
                }
                let Some(meta) = materialization_batch_meta(entry, persisted_end)? else {
                    chunk.end_entry += 1;
                    continue;
                };
                // The batch that ages the segment out starts the next one, and so
                // does one above a gap and one of the other shape. The drive
                // opens it before planning them.
                let segment_first_timestamp = if position > 0 {
                    Some(segment.start_timestamp)
                } else {
                    chunk.index.as_ref().map(|index| index.timestamp)
                };
                let segment_holds_batches = position > 0 || chunk.buffers > 0;
                if segment_first_timestamp
                    .is_some_and(|first| rolls_by_age(max_age, first, meta.base_timestamp))
                    || (chunk.buffers > 0 && meta.continues_after(chunk.info.current_offset))
                    || (segment_holds_batches && meta.placed != chunk.placed)
                {
                    break;
                }
                chunk.placed = meta.placed;
                let next_backing = backing
                    .checked_add(
                        Frozen::<4096>::allocation_size(entry.backing_capacity())
                            .ok_or(IggyError::CannotWriteToFile)?,
                    )
                    .ok_or(IggyError::CannotWriteToFile)?;
                let next_charge = crate::io::materialization_charge(
                    next_backing,
                    chunk.buffers + 1,
                    crate::iggy_index::IGGY_INDEX_SIZE,
                )
                .ok_or(IggyError::CannotWriteToFile)?;
                if bytes_max.is_some_and(|maximum| next_charge > maximum) {
                    if chunk.buffers == 0 {
                        return Err(IggyError::CannotWriteToFile);
                    }
                    break;
                }
                chunk.end_entry += 1;
                if chunk.index.is_none() {
                    chunk.first_after_gap = meta.starts_after_gap;
                    chunk.index = Some(crate::iggy_index::IggyIndex::new(
                        meta.base_offset,
                        meta.base_timestamp,
                        file_position,
                    ));
                }
                file_position = file_position
                    .checked_add(meta.total_size)
                    .ok_or(IggyError::CannotWriteToFile)?;
                chunk.buffers += 1;
                backing = next_backing;
                accumulate_committed_info(
                    &mut chunk.info,
                    meta.base_offset,
                    meta.base_timestamp,
                    meta.total_size,
                    meta.message_count,
                );
                if file_position >= segment.max_size.as_bytes_u64()
                    || index_span_limit
                        .is_some_and(|maximum| chunk.info.size.as_bytes_u64() >= maximum)
                {
                    break;
                }
            }
            chunk.allocation_charge = crate::io::materialization_charge(
                backing,
                chunk.buffers,
                crate::iggy_index::IGGY_INDEX_SIZE,
            )
            .ok_or(IggyError::CannotWriteToFile)?;
            Ok(chunk)
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "`materialization` was present at the top, and only `drive_materialization`, \
                  `fail_io_work` and `drive_quarantine_io` clear it, which this function does \
                  not reach"
    )]
    pub(super) fn capture_materialization(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Option<crate::io::PartitionIoJob<SB>>, IggyError> {
        let phase = self
            .materialization
            .as_ref()
            .ok_or(IggyError::CannotWriteToFile)?
            .phase;
        match phase {
            MaterializationPhase::Save(chunk) => {
                let save = self
                    .materialization
                    .as_ref()
                    .and_then(|pending| pending.save)
                    .ok_or(IggyError::CannotWriteToFile)?;
                let completes = chunk.end_entry == save.chunk.end_entry;
                let batches = self.log.journal().inner.with_entries(|entries| {
                    let entries = (chunk.first_entry <= chunk.end_entry
                        && chunk.end_entry <= entries.len())
                    .then(|| entries.range(chunk.first_entry..chunk.end_entry))
                    .ok_or(IggyError::CannotWriteToFile)?;
                    let mut batches = Vec::with_capacity(chunk.buffers);
                    for entry in entries {
                        if materialization_batch_meta(entry, chunk.persisted_end)?.is_some() {
                            batches.push(entry.clone());
                        }
                    }
                    Ok::<_, IggyError>(batches)
                })?;
                let index = save.chunk.index.ok_or(IggyError::CannotWriteToFile)?;
                let index_bytes = if completes {
                    crate::iggy_index::IggyIndexCache::serialize(&index)
                } else {
                    Vec::new()
                };
                let job = self.prepare_materialization(
                    batches,
                    index_bytes,
                    chunk.info.messages_count,
                    save.written,
                    completes,
                )?;
                if let Some(job) = job {
                    if job.allocation_charge() > chunk.allocation_charge {
                        return Err(IggyError::CannotWriteToFile);
                    }
                    self.materialization
                        .as_mut()
                        .expect("materialization exists")
                        .phase = MaterializationPhase::Saving(chunk);
                    Ok(Some(crate::io::PartitionIoJob::Materialize(job)))
                } else {
                    self.accept_materialization_chunk(chunk)?;
                    Ok(None)
                }
            }
            MaterializationPhase::Rotate {
                start_offset,
                after_gap,
            } => {
                let (target, mut job) = self.prepare_rotation(config, start_offset, after_gap);
                let pending = self
                    .materialization
                    .as_ref()
                    .expect("materialization exists");
                let seal = self.capture_seal_barrier(
                    &target,
                    job.segment_size.as_bytes_u64(),
                    pending.prefix_len,
                );
                if let Some(seal) = seal {
                    job.wait_for_seal_barrier(seal);
                    self.start_persistence();
                }
                self.materialization
                    .as_mut()
                    .expect("materialization exists")
                    .phase = MaterializationPhase::Rotating;
                Ok(Some(crate::io::PartitionIoJob::Rotate { target, job }))
            }
            MaterializationPhase::Inspect
            | MaterializationPhase::Saving(_)
            | MaterializationPhase::Rotating => Err(IggyError::CannotWriteToFile),
        }
    }

    fn capture_seal_barrier(
        &self,
        target: &crate::io::RotationTarget,
        max_size: u64,
        prefix_len: usize,
    ) -> Option<crate::io::SealSuccessorBarrier> {
        let persistence = self.persistence.as_ref()?;
        let checkpoint = persistence.segment_checkpoint()?;
        // Tiering can publish a seal later, even if this rotation has no
        // chain yet. A checkpoint past the segment, or a full checkpoint
        // that cannot take another batch, already protects it.
        let full = checkpoint.start_offset == target.segment_start
            && persistence.segment_checkpoint_is_full()
            && target.segment_size >= max_size;
        if full || checkpoint.start_offset > target.segment_start {
            return None;
        }
        let replicated = self.consensus.replica_count() > 1;
        let can_retire_reservation = target.planted_after_gap && self.log.segments().len() > 1;
        let next_offset = if target.retires_empty {
            target.segment_start
        } else {
            target.segment_end.checked_add(1)?
        };
        let exact = checkpoint.start_offset == target.segment_start
            && checkpoint.length == target.segment_size
            && checkpoint.next_offset == next_offset;
        let could_reach_seal = checkpoint.start_offset < target.segment_start
            || (checkpoint.start_offset == target.segment_start
                && checkpoint.length <= target.segment_size
                && checkpoint.next_offset <= next_offset);
        // A queued rewrite can advance from an earlier segment or from a
        // shorter prefix. The WAL writer checks the exact boundary in order.
        let checkpoint_pending = self.persistence_checkpoint_pending();
        let pin = replicated
            && could_reach_seal
            && (exact || checkpoint_pending)
            && (!target.retires_empty
                || (can_retire_reservation
                    && (checkpoint_pending || persistence.segment_checkpoint_is_reserved())));
        let through_op = self.log.journal().inner.with_entries(|entries| {
            entries
                .range(..prefix_len)
                .rev()
                .find(|entry| {
                    matches!(
                        peek_operation(entry),
                        Operation::SendMessages | Operation::RollSegment
                    )
                })
                .map_or(0, peek_op)
        });
        // Singletons replay their entire durable suffix; replicas also need
        // proof that this part of their suffix is not replaceable.
        if !replicated && persistence.is_durable_through(through_op) {
            return None;
        }
        let gap_directory = if target.planted_after_gap {
            self.partition_dir()
        } else {
            None
        };
        Some(crate::io::SealSuccessorBarrier {
            persistence: Rc::clone(persistence),
            completed: persistence.prepare_seal(
                if replicated {
                    crate::persistence::SealProtection::Replicated {
                        segment: SegmentPosition {
                            start_offset: target.segment_start,
                            length: target.segment_size,
                            next_offset,
                            ..Default::default()
                        },
                        try_pin: pin,
                    }
                } else {
                    crate::persistence::SealProtection::Singleton
                },
                target.planted_start,
                through_op,
                max_size,
                gap_directory,
            ),
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "`materialization` was present at the top, and only `drive_materialization`, \
                  `fail_io_work` and `drive_quarantine_io` clear it, which this function does \
                  not reach"
    )]
    pub(super) fn accept_materialization_phase(
        &mut self,
        result: crate::io::PartitionIoResult,
    ) -> Result<(), IggyError> {
        let phase = self
            .materialization
            .as_ref()
            .ok_or(IggyError::CannotWriteToFile)?
            .phase;
        match (phase, result) {
            (
                MaterializationPhase::Saving(chunk),
                crate::io::PartitionIoResult::Materialize(result),
            ) => {
                if let Err(error) = self.accept_materialization(result) {
                    self.materialization
                        .as_mut()
                        .expect("materialization exists")
                        .phase = MaterializationPhase::Save(chunk);
                    return Err(error);
                }
                let save = self
                    .materialization
                    .as_ref()
                    .and_then(|pending| pending.save)
                    .ok_or(IggyError::CannotWriteToFile)?;
                if chunk.end_entry < save.chunk.end_entry {
                    let written = save
                        .written
                        .checked_add(chunk.info.size.as_bytes_u64())
                        .ok_or(IggyError::CannotWriteToFile)?;
                    let next = self.plan_materialization_chunk(
                        chunk.end_entry,
                        save.chunk.end_entry,
                        Some(self.io_bytes_max.get()),
                    )?;
                    let pending = self
                        .materialization
                        .as_mut()
                        .expect("materialization exists");
                    pending.save = Some(PendingMaterializationSave {
                        chunk: save.chunk,
                        written,
                    });
                    pending.phase = MaterializationPhase::Save(next);
                    Ok(())
                } else {
                    self.materialization
                        .as_mut()
                        .expect("materialization exists")
                        .save = None;
                    self.accept_materialization_chunk(save.chunk)
                }
            }
            (
                MaterializationPhase::Rotating,
                crate::io::PartitionIoResult::Rotate { target, outcome },
            ) => {
                let (start_offset, after_gap) = (target.planted_start, target.planted_after_gap);
                match outcome {
                    Ok(installed) => self.accept_rotation(&target, installed)?,
                    Err(error) => {
                        self.materialization
                            .as_mut()
                            .expect("materialization exists")
                            .phase = MaterializationPhase::Rotate {
                            start_offset,
                            after_gap,
                        };
                        return Err(error);
                    }
                }
                self.materialization
                    .as_mut()
                    .expect("materialization exists")
                    .phase = MaterializationPhase::Inspect;
                Ok(())
            }
            _ => Err(IggyError::CannotWriteToFile),
        }
    }

    fn accept_materialization_chunk(
        &mut self,
        chunk: MaterializationChunk,
    ) -> Result<(), IggyError> {
        let index = chunk.index.ok_or(IggyError::CannotWriteToFile)?;
        if let Some(persistence) = &self.persistence
            && !self.holds_log_in_memory()
        {
            persistence.mark_segment_dirty(self.log.active_segment().start_offset);
        }
        self.log.ensure_indexes();
        self.log
            .active_indexes_mut()
            .ok_or(IggyError::CannotWriteToFile)?
            .insert(index.offset, index.timestamp, index.position);
        let segment = self.log.active_segment_mut();
        if segment.start_timestamp == 0 && chunk.info.first_timestamp != 0 {
            segment.start_timestamp = chunk.info.first_timestamp;
        }
        if index.position == 0 {
            segment.holds_placed = chunk.placed;
            // A recovered pin may have already opened the gap's segment
            // without a batch, so replay need not pass through rotation.
            segment.starts_after_gap = chunk.first_after_gap;
        }
        segment.end_timestamp = chunk.info.end_timestamp;
        segment.max_timestamp = segment.max_timestamp.max(chunk.info.max_timestamp);
        segment.end_offset = chunk.info.current_offset;
        let pending = self
            .materialization
            .as_mut()
            .ok_or(IggyError::CannotWriteToFile)?;
        pending.next_entry = chunk.end_entry;
        pending.durable_offset = Some(chunk.info.current_offset);
        pending.phase = MaterializationPhase::Inspect;
        Ok(())
    }

    /// Evict the committed prefix (the `count` front entries read by
    /// `committed_prefix_len`) and set the message count and size in
    /// `journal.info` to the batches left resident, so the next persist
    /// threshold counts that tail alone. Call once the prefix is durable, or
    /// when there is nothing to persist.
    pub(super) fn evict_committed_prefix(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        if let Some(pending) = &mut self.pending_commit {
            pending.evictable = pending.evictable.max(count);
            return;
        }
        let persistence = self.persistence.as_deref();
        let journal = &self.log.journal().inner;
        journal.evict_prefix_located(count, |op| {
            persistence?.segment_reference(op).map(BodyPosition::from)
        });
        // Every retained entry moves `count` slots towards the front, so the
        // slots a suffix snapshot describes move under it without the head or
        // the commit point changing.
        self.consensus.note_journal_mutation();
        // Appends reject a batch that overflows the count, so it fits.
        let messages_count = u32::try_from(journal.resident_messages()).unwrap_or(u32::MAX);
        let size = IggyByteSize::from(journal.resident_message_size());
        let info = &mut self.log.journal_mut().info;
        info.messages_count = messages_count;
        info.size = size;
    }

    pub(super) async fn handle_committed_entries(
        &mut self,
        headers: Vec<PrepareHeader>,
        config: &PartitionsConfig,
        send_client_replies: bool,
    ) {
        let mut just_selected = self.pending_commit.is_none();
        if just_selected && !self.select_commit(headers, config, send_client_replies) {
            return;
        }
        if !self.has_io_dispatcher()
            && let Err(error) = self.settle_retention_trim().await
        {
            self.fail_pending_commit(&error);
            return;
        }
        loop {
            let step = if std::mem::take(&mut just_selected) {
                self.drive_validated_commit()
            } else {
                self.drive_commit()
            };
            let step = match step {
                Ok(step) => step,
                Err(error) => {
                    self.fail_pending_commit(&error);
                    return;
                }
            };
            match step {
                CommitStep::Progress => {}
                CommitStep::Pending => return,
                CommitStep::Ready => {
                    if self.has_io_dispatcher() {
                        self.notify_io();
                        return;
                    }
                    let job = match self.capture_commit_phase(config) {
                        Ok(job) => job,
                        Err(error) => {
                            self.fail_pending_commit(&error);
                            return;
                        }
                    };
                    if let Some(job) = job
                        && let Err(error) = self.accept_commit_phase(job.execute().await)
                    {
                        self.fail_pending_commit(&error);
                        return;
                    }
                }
                CommitStep::Publish => {
                    self.finish_pending_commit(config).await;
                    return;
                }
            }
        }
    }
}
