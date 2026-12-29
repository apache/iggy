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

use std::collections::BTreeMap;
use std::sync::Arc;

use iggy_common::locking::IggyRwLockFn;
use iggy_common::{
    Checkpoint, FetchedSection, IggyError, PartitionContext, PolledMessages, PollingKind,
    PollingStrategy,
};
use tokio::time::{Instant, timeout_at};
use tracing::{error, warn};

use super::{
    Active, CatchUp, CompletedFetch, LostRead, RetainedBatch, Worker, continuation_at,
    decrypt_messages, lost_range, may_hide_commit, probe_options, section_start, skipped,
};
use crate::clients::reader::progress::PendingCommit;
use crate::clients::reader::{FetchCapacity, ORDERING, ReadError, Refusal};

impl Worker {
    /// The section table moves the positions, so the next fetch of a group that
    /// commits nothing starts before the worker decodes the records. With an
    /// encryptor, a batch that does not decrypt keeps its position, so the
    /// worker decrypts first.
    pub(super) fn complete_fetch(&mut self, completed: CompletedFetch) {
        let CompletedFetch {
            epoch,
            fetch,
            mut targets,
            result,
            capacity,
            commit,
        } = completed;
        // Sorted, so each section of a reply finds its target and its hold by binary search.
        targets.sort_unstable_by_key(|(partition, ..)| *partition);
        let held: Vec<u32> = targets
            .iter()
            .map(|(partition, ..)| *partition)
            .filter(|partition| {
                self.active
                    .get(partition)
                    .is_some_and(|active| active.fetch == fetch)
            })
            .collect();
        let cancelled = held
            .first()
            .and_then(|partition| self.active.get(partition))
            .is_some_and(Active::cancelled);
        let is_held = |partition: &u32| held.binary_search(partition).is_ok();
        for partition in &held {
            let _: Option<Active> = self.active.remove(partition);
        }
        let committing = commit.is_some();
        let sections = match result {
            Ok(sections) => sections,
            Err(error) => {
                self.fail_fetch(epoch, &targets, &held, cancelled, commit, error);
                return;
            }
        };
        let (mut served, mut answered) =
            self.split_sections(epoch, &targets, &held, committing, sections);
        let current = self.is_current(epoch);
        if current {
            answered.sort_unstable();
            let idle: Vec<u32> = held
                .iter()
                .copied()
                .filter(|partition| answered.binary_search(partition).is_err())
                .collect();
            self.pause_idle(&idle);
        }
        // The server committed the batches of a committing fetch, so they reach the
        // application even after the fetch state was cleared, unless a seek replaced the
        // generation of their partition. The close then moves the offset back over them.
        let replaced: Vec<u32> = served
            .iter()
            .filter(|(_, generation, section)| {
                committing
                    && section.messages_count > 0
                    && !self.keeps(section.partition_id, *generation)
            })
            .map(|(_, _, section)| section.partition_id)
            .collect();
        served.retain(|(sent, generation, section)| {
            let partition = section.partition_id;
            self.keeps(partition, *generation)
                && (committing
                    || (current && is_held(&partition) && *sent == self.position(partition)))
        });
        self.replies += 1;
        let mut batches = Vec::with_capacity(served.len());
        let mut lost = replaced;
        let kept = self.retain_lost_reads(served, committing, &capacity, &mut lost);
        let undecoded = self.decrypt_kept(kept, committing, &mut lost, &mut batches);
        if !committing && self.shared.can_poll.load(ORDERING) {
            self.schedule();
        }
        for (moved, generation, section) in undecoded {
            if section.messages_count == 0 {
                continue;
            }
            match section.decode_records() {
                Ok(mut polled) => {
                    polled.set_stamp(self.shared.progress.stamp(generation));
                    batches.push(polled);
                }
                // A committing fetch already moved the server offset past the
                // records, so the worker reads them again from their start. A
                // fetch sent from the moved position then reads stale.
                Err(error) => self.refuse_section(&section, moved, committing, &mut lost, error),
            }
        }
        if let Some(commit) = commit {
            commit.settle(lost);
        }
        for batch in &batches {
            self.shared.progress.forget_undecoded_covered(batch);
        }
        if !batches.is_empty() {
            self.deliver(Ok(batches), capacity);
        }
    }

    /// The fetch of `targets` failed as a whole. A committing fetch loses the reads of its
    /// current targets when the error can hide a commit, and the held targets that still count
    /// are refused.
    fn fail_fetch(
        &mut self,
        epoch: u64,
        targets: &[(u32, PollingStrategy, u64)],
        held: &[u32],
        cancelled: bool,
        commit: Option<PendingCommit>,
        error: IggyError,
    ) {
        let committing = commit.is_some();
        if let Some(commit) = commit {
            if may_hide_commit(&error) {
                for (partition, sent, generation) in targets {
                    if self.is_current_generation(*partition, *generation) {
                        self.lose(*partition, sent, self.config.options.count, &error);
                    } else if self.keeps(*partition, *generation) {
                        self.report_lost_after_leave(*partition, sent, *generation, &error);
                    }
                }
            } else {
                commit.settle(Vec::new());
            }
        }
        // A seek aborts no read, so a target of this fetch can have a newer generation.
        let current: Vec<u32> = targets
            .iter()
            .filter(|(partition, _, generation)| {
                held.binary_search(partition).is_ok() && self.keeps(*partition, *generation)
            })
            .map(|(partition, ..)| *partition)
            .collect();
        if self.is_current(epoch) && !current.is_empty() {
            // A cancel that won stored nothing, so the targets read again at once.
            if !(cancelled && error == IggyError::TransientNotAccepted) {
                self.refuse_fetch(&current, held.len(), error);
            }
        } else if committing {
            let partitions: Vec<u32> = targets.iter().map(|(partition, ..)| *partition).collect();
            self.abandon_stale(&partitions, &error);
        }
    }

    /// Refuses each section of a reply that the server refused, and returns the served ones
    /// with their sent position and generation, and the partitions that the reply answered.
    fn split_sections(
        &mut self,
        epoch: u64,
        targets: &[(u32, PollingStrategy, u64)],
        held: &[u32],
        committing: bool,
        sections: Vec<FetchedSection>,
    ) -> (Vec<(PollingStrategy, u64, FetchedSection)>, Vec<u32>) {
        let mut served = Vec::with_capacity(sections.len());
        let mut answered = Vec::with_capacity(sections.len());
        for section in sections {
            let partition = section.partition_id;
            let Ok(target) = targets.binary_search_by_key(&partition, |(target, ..)| *target)
            else {
                continue;
            };
            if section.status.is_err() || section.messages_count > 0 {
                answered.push(partition);
            }
            let (_, sent, generation) = targets[target];
            match &section.status {
                Err(error) => {
                    if committing && may_hide_commit(error) {
                        if self.is_current_generation(partition, generation) {
                            self.lose(partition, &sent, self.config.options.count, error);
                        } else if self.keeps(partition, generation) {
                            self.report_lost_after_leave(partition, &sent, generation, error);
                        }
                    }
                    if self.is_current(epoch)
                        && held.binary_search(&partition).is_ok()
                        && self.keeps(partition, generation)
                    {
                        self.refuse_partition(partition, error.clone());
                    } else if committing {
                        self.abandon_stale(&[partition], error);
                    }
                }
                Ok(()) => served.push((sent, generation, section)),
            }
        }
        (served, answered)
    }

    /// Starts a catch-up for each served section that a lost read skipped, retains its batch,
    /// and adds its partition to `lost`. Returns the other sections.
    fn retain_lost_reads(
        &mut self,
        served: Vec<(PollingStrategy, u64, FetchedSection)>,
        committing: bool,
        capacity: &Arc<FetchCapacity>,
        lost: &mut Vec<u32>,
    ) -> Vec<(PollingStrategy, u64, FetchedSection)> {
        let mut kept = Vec::with_capacity(served.len());
        for (sent, generation, section) in served {
            let partition = section.partition_id;
            let current = committing && sent == self.position(partition);
            let start = section_start(&section);
            if current && self.skipped_by_lost_read(partition, &sent, start, section.context) {
                let verify_other_owner = self
                    .skipped_by_other_owner(partition, start, section.context)
                    .then_some(start);
                let until = section.next_offset.saturating_sub(1);
                // This batch committed before catch-up deferred its delivery and bypassed advance().
                if verify_other_owner.is_none() && section.messages_count > 0 {
                    self.shared.progress.record_committed_read(partition, until);
                }
                self.start_catch_up(
                    partition,
                    sent.value,
                    until,
                    section.context,
                    verify_other_owner,
                );
                if section.messages_count > 0 {
                    match section.decode_records() {
                        Ok(mut batch) => {
                            batch.set_stamp(self.shared.progress.stamp(generation));
                            let _: Option<RetainedBatch> = self.retained_batches.insert(
                                partition,
                                RetainedBatch {
                                    batch,
                                    capacity: Arc::clone(capacity),
                                },
                            );
                        }
                        Err(error) => self.refuse_section(&section, false, true, lost, error),
                    }
                }
                lost.push(partition);
                continue;
            }
            // A read from an offset reads on from there, whatever the stored offset, so only a
            // `Next` read shows that a lost read or write stored nothing past it.
            if current && section.messages_count > 0 && sent.kind == PollingKind::Next {
                let _: bool = self.read_by_offset_after_lost_write.remove(&partition);
                let _: Option<LostRead> = self.lost_operations.remove(&partition);
            }
            kept.push((sent, generation, section));
        }
        kept
    }

    /// With an encryptor, decodes and decrypts each kept section before its position moves, and
    /// adds its batch to `batches`. Without one, moves each position first and returns the
    /// sections to decode, with whether their position moved.
    fn decrypt_kept(
        &mut self,
        kept: Vec<(PollingStrategy, u64, FetchedSection)>,
        committing: bool,
        lost: &mut Vec<u32>,
        batches: &mut Vec<PolledMessages>,
    ) -> Vec<(bool, u64, FetchedSection)> {
        let mut undecoded = Vec::with_capacity(kept.len());
        for (sent, generation, section) in kept {
            let Some(encryptor) = self.config.encryptor.clone() else {
                let moved = self.advance(sent, generation, &section);
                undecoded.push((moved, generation, section));
                continue;
            };
            let partition = section.partition_id;
            let mut polled = match section.decode_records() {
                Ok(polled) => polled,
                Err(error) => {
                    let rewind = sent == self.position(partition);
                    self.refuse_section(&section, rewind, committing, lost, error);
                    continue;
                }
            };
            match decrypt_messages(&encryptor, &mut polled) {
                Ok(()) => {
                    let _: bool = self.advance(sent, generation, &section);
                }
                Err((index, failed, error)) => {
                    let rewind = sent == self.position(partition);
                    let record = polled.undecoded_record(index).map(Box::new);
                    self.refuse_undecoded(
                        rewind,
                        partition,
                        failed,
                        section.context,
                        error,
                        record,
                    );
                }
            }
            if !polled.messages.is_empty() {
                polled.set_stamp(self.shared.progress.stamp(generation));
                batches.push(polled);
            }
        }
        undecoded
    }

    pub(super) fn report_pending_blocks(&mut self) {
        self.reported_blocks.retain(|partition, operation| {
            self.shared.progress.blocked(*partition) == Some(*operation)
        });
        for (partition, operation) in self.shared.progress.take_pending_blocks() {
            if self.shared.progress.blocked(partition) == Some(operation) {
                let _: Option<Instant> = self.retry_at.remove(&partition);
                if self.config.on_read() {
                    let _: bool = self.stopped.insert(partition);
                }
                if self.reported_blocks.insert(partition, operation) != Some(operation) {
                    self.report(ReadError::new(
                        Some(partition),
                        IggyError::PartitionLaneBlocked(partition, operation),
                    ));
                }
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "handles the on-demand lost-read skip with the completed poll fields"
    )]
    pub(super) fn handle_on_demand_lost_skip(
        &mut self,
        partition: u32,
        strategy: &PollingStrategy,
        first: u64,
        last: u64,
        generation: u64,
        mut polled: PolledMessages,
        capacity: Arc<FetchCapacity>,
    ) -> Vec<u32> {
        let verify_other_owner = self
            .skipped_by_other_owner(partition, first, polled.context())
            .then_some(first);
        if verify_other_owner.is_none() {
            self.shared.progress.record_committed_read(partition, last);
        }
        self.start_catch_up(
            partition,
            strategy.value,
            last,
            polled.context(),
            verify_other_owner,
        );
        polled.set_stamp(self.shared.progress.stamp(generation));
        let _: Option<RetainedBatch> = self.retained_batches.insert(
            partition,
            RetainedBatch {
                batch: polled,
                capacity,
            },
        );
        vec![partition]
    }

    pub(super) fn record_uncertain_fetch(&mut self, partitions: &[u32], operation: u64) {
        warn!(
            "A read of partitions: {partitions:?} lost its reply. Operation: {operation} needs recovery."
        );
        for &partition in partitions {
            // The completion already counted this read in `lose`. A refusal only updates the operation to abandon.
            let lost = self.lost_read(
                partition,
                &self.recorded(partition),
                self.config.options.count,
                Some(operation),
            );
            let entry = self.lost_operations.entry(partition).or_insert(lost);
            entry.operation = operation;
            entry.unreported = true;
            if let (Some(first), Some(last)) = (entry.first_offset, entry.last_offset) {
                self.shared
                    .progress
                    .record_uncertain_read(partition, first..=last, operation);
            }
        }
        self.abandoning.push((operation, partitions.to_vec()));
        self.retry(partitions);
    }

    /// A committing read from the `Next` continuation `sent` whose reply starts at `start` in the
    /// history `context` skipped messages that a lost read of the partition committed. Without
    /// a lost read, the application or another session stored that offset, so the read goes on
    /// from there.
    pub(super) fn skipped_by_lost_read(
        &self,
        partition: u32,
        sent: &PollingStrategy,
        start: u64,
        context: PartitionContext,
    ) -> bool {
        (self.lost_operations.contains_key(&partition)
            || self.read_by_offset_after_lost_write.contains(&partition))
            && skipped(sent, start, context)
    }

    /// Whether the lost read held for `partition` ran under a different non-zero owner than
    /// `context` AND the server's stored progress (`start - 1`) moved past the untrimmed range
    /// that this reader's lost read could have committed. The worker then checks the first
    /// retained offset before discarding the rewind point, in case a trim pushed the lost read
    /// past its untrimmed bound.
    pub(super) fn skipped_by_other_owner(
        &self,
        partition: u32,
        start: u64,
        context: PartitionContext,
    ) -> bool {
        self.lost_operations.get(&partition).is_some_and(|entry| {
            entry.owner_generation != 0
                && context.owner_generation != 0
                && entry.owner_generation != context.owner_generation
                && entry
                    .last_offset
                    .is_none_or(|last| start.saturating_sub(1) > last)
        })
    }

    pub(super) fn report_lost_after_leave(
        &mut self,
        partition: u32,
        sent: &PollingStrategy,
        generation: u64,
        error: &IggyError,
    ) {
        let operation = if let IggyError::FetchProgressUncertain(operation) = error {
            *operation
        } else {
            0
        };
        let mut reported = ReadError::new(
            Some(partition),
            IggyError::FetchProgressUncertain(operation),
        );
        reported.revoked = true;
        reported.first_missing = known_offset(sent);
        self.report_for_generation(reported, Some(generation));
    }

    /// Each lost `Next` read may have advanced the server by another batch of `count` messages
    /// even though the local position did not move. An explicit offset always reads the same range.
    pub(super) fn lose(
        &mut self,
        partition: u32,
        sent: &PollingStrategy,
        count: u32,
        error: &IggyError,
    ) {
        let operation = if let IggyError::FetchProgressUncertain(operation) = error {
            Some(*operation)
        } else {
            None
        };
        let mut lost = self.lost_read(partition, sent, count, operation);
        lost.unreported |= super::undeliverable(error);
        let count_u64 = u64::from(count);
        let entry = self
            .lost_operations
            .entry(partition)
            .and_modify(|previous| {
                previous.unreported |= lost.unreported;
                if let Some(operation) = operation {
                    previous.operation = operation;
                }
                if sent.kind == PollingKind::Next
                    && let Some(last) = &mut previous.last_offset
                {
                    *last = last.saturating_add(count_u64);
                }
            })
            .or_insert(lost);
        if let (Some(first), Some(last)) = (entry.first_offset, entry.last_offset) {
            self.shared
                .progress
                .record_uncertain_read(partition, first..=last, entry.operation);
        }
        // A read from an explicit offset learns the history only from its reply.
        let context = sent
            .context()
            .or_else(|| (sent.kind == PollingKind::Offset).then(PartitionContext::default));
        if let Some(context) = context {
            self.shared
                .progress
                .remember_undecoded(Checkpoint::new(partition, sent.value, context));
        }
    }

    fn lost_read(
        &self,
        partition: u32,
        sent: &PollingStrategy,
        count: u32,
        operation: Option<u64>,
    ) -> LostRead {
        let owner_generation = sent
            .context()
            .map(|context| context.owner_generation)
            .filter(|owner| *owner != 0)
            .unwrap_or_else(|| self.shared.progress.last_seen_owner(partition));
        let first_offset = known_offset(sent);
        let last_offset =
            first_offset.map(|first| first.saturating_add(u64::from(count).saturating_sub(1)));
        LostRead {
            operation: operation.unwrap_or_default(),
            first_offset,
            last_offset,
            owner_generation,
            unreported: operation.is_some(),
        }
    }

    /// The end of the catch-up of `partition`, while its position lies inside it.
    pub(super) fn catching_up(&self, partition: u32) -> Option<u64> {
        self.catching_up_state(partition)
            .map(|catch_up| catch_up.until)
    }

    pub(super) fn catching_up_state(&self, partition: u32) -> Option<CatchUp> {
        let catch_up = *self.catch_up.get(&partition)?;
        let position = self.position(partition);
        (position.kind == PollingKind::Offset && position.value <= catch_up.until)
            .then_some(catch_up)
    }

    /// A lost read committed `from..=until` without handing it over, so the partition reads that
    /// range again by offset without a commit before it reads `Next` again. When
    /// `verify_other_owner` is set, the rewind point is kept under the prior owner until the first
    /// probe checks whether a trim can explain the skip.
    pub(super) fn start_catch_up(
        &mut self,
        partition: u32,
        from: u64,
        until: u64,
        context: PartitionContext,
        verify_other_owner: Option<u64>,
    ) {
        warn!(
            "Partition {partition} skipped offsets from {from} to {until}. Checking the gap without committing."
        );
        self.set_position(partition, continuation_at(partition, from, context));
        let _: Option<CatchUp> = self.catch_up.insert(
            partition,
            CatchUp {
                until,
                verify_other_owner,
            },
        );
        if verify_other_owner.is_none() {
            self.shared
                .progress
                .remember_undecoded(Checkpoint::new(partition, from, context));
        }
    }

    /// Checks whether a probe returning decoded offset `first_retained` proves another owner
    /// advanced past any possible trimmed range of the lost read for `partition`.
    fn confirms_other_owner(&self, partition: u32, skip_start: u64, first_retained: u64) -> bool {
        let delta = self
            .lost_operations
            .get(&partition)
            .and_then(|lost| Some(lost.last_offset?.saturating_sub(lost.first_offset?)));
        first_retained >= skip_start
            || delta.is_none_or(|delta| {
                skip_start.saturating_sub(1) > first_retained.saturating_add(delta)
            })
    }

    fn record_retained_commit(&self, partition: u32) {
        if let Some(retained_last) = self
            .retained_batches
            .get(&partition)
            .and_then(|retained| retained.batch.messages.last())
            .map(|message| message.header.offset)
        {
            self.shared
                .progress
                .record_committed_read(partition, retained_last);
        }
    }

    fn finish_other_owner_skip(&mut self, partition: u32, until: u64, context: PartitionContext) {
        self.record_retained_commit(partition);
        self.end_catch_up(partition, until, context);
    }

    /// Resolves a pending `verify_other_owner` probe on `partition`. Returns `true` when another
    /// owner was confirmed and the caller should skip further delivery of the probe message.
    pub(super) fn handle_other_owner_probe(
        &mut self,
        partition: u32,
        first: u64,
        context: PartitionContext,
    ) -> bool {
        let Some(catch_up) = self.catch_up.get(&partition).copied() else {
            return false;
        };
        let Some(skip_start) = catch_up.verify_other_owner else {
            return false;
        };
        if let Some(context) = context.non_zero()
            && self.confirms_other_owner(partition, skip_start, first)
        {
            self.finish_other_owner_skip(partition, catch_up.until, context);
            return true;
        }
        self.record_retained_commit(partition);
        if let Some(entry) = self.catch_up.get_mut(&partition) {
            entry.verify_other_owner = None;
        }
        false
    }

    /// Probes any remaining unverified owner-change catch-ups during `finish_fetches` so `close`
    /// can discard the old rewind point and rewind a retained batch when no trim explains the skip.
    pub(super) async fn resolve_unverified_catch_ups(&mut self) {
        let deadline = self
            .shared
            .progress
            .close_deadline
            .get()
            .copied()
            .unwrap_or_else(|| Instant::now() + super::super::CLOSE_BUDGET);
        let mut unresolved = BTreeMap::new();
        let pending: Vec<_> = self
            .catch_up
            .iter()
            .filter_map(|(&partition, catch_up)| catch_up.verify_other_owner.map(|_| partition))
            .collect();
        for partition in pending {
            let strategy = self.position(partition);
            let probe = async {
                self.config
                    .client
                    .read()
                    .await
                    .poll_context(
                        &self.config.stream,
                        &self.config.topic,
                        partition,
                        &self.config.consumer,
                        &strategy,
                        probe_options(self.config.options),
                    )
                    .await
            };
            if Instant::now() < deadline
                && let Ok(Ok(reply)) = timeout_at(deadline, probe).await
                && let Some(context) = reply.context.non_zero()
                && let Some(first) = reply.first_offset
            {
                let _confirmed = self.handle_other_owner_probe(partition, first, context);
            } else {
                let operation = self
                    .lost_operations
                    .get(&partition)
                    .map_or(0, |lost| lost.operation);
                let _previous = unresolved.insert(partition, operation);
                warn!(
                    partition,
                    operation, "Could not verify the owner before close"
                );
            }
        }
        if !unresolved.is_empty() {
            let _recorded = self.shared.progress.unresolved_probes.set(unresolved);
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "carries the partition, range bounds, context, generation, and capacity of a catch-up gap"
    )]
    pub(super) fn handle_catch_up_retention_gap(
        &mut self,
        partition: u32,
        start: u64,
        first: u64,
        until: u64,
        context: PartitionContext,
        generation: u64,
        capacity: Arc<FetchCapacity>,
    ) {
        if first > self.lost_end(partition, until) {
            // The retained batch holds the rest of the catch-up, or nothing of it is left.
            self.end_catch_up(partition, until, context);
            return;
        }
        let lost_offsets = start..=first - 1;
        error!(
            "Partition: {partition} lost offsets from: {} to: {}, which its history no longer holds",
            lost_offsets.start(),
            lost_offsets.end()
        );
        let operation = self
            .lost_operations
            .get(&partition)
            .map_or(0, |lost| lost.operation);
        self.deliver(
            Err(Refusal {
                error: lost_range(partition, operation, lost_offsets),
                generation: Some(generation),
            }),
            capacity,
        );
        self.set_position(partition, continuation_at(partition, first, context));
    }

    /// A catch-up read that found nothing: the history no longer holds the rest of the range,
    /// so the reader reports it lost once and reads on after the retained batch.
    pub(super) fn end_catch_up(&mut self, partition: u32, until: u64, context: PartitionContext) {
        let resume = self
            .retained_batches
            .get(&partition)
            .and_then(|retained| retained.batch.messages.last())
            .map_or(until, |last| last.header.offset)
            .saturating_add(1);
        self.interrupt_catch_up(partition);
        let _: bool = self.read_by_offset_after_lost_write.remove(&partition);
        self.shared.progress.forget_undecoded(partition);
        let position = self.continue_at(partition, resume, context);
        self.set_position(partition, position);
    }

    /// The last offset of the catch-up of `partition`, which ends at `until`, that no retained
    /// batch holds.
    pub(super) fn lost_end(&self, partition: u32, until: u64) -> u64 {
        self.retained_batches
            .get(&partition)
            .and_then(|retained| retained.batch.messages.first())
            .map_or(until, |first| first.header.offset.saturating_sub(1))
    }

    /// Ends the catch-up of `partition`: reports the range that it did not read again, then
    /// hands over the rest of the retained batch. A caller that stops the partition reports its
    /// own error after this. The application then takes the batch before it seeks, so the seek
    /// that resumes the partition drops nothing.
    pub(super) fn interrupt_catch_up(&mut self, partition: u32) {
        let Some(catch_up) = self.catch_up.remove(&partition) else {
            return;
        };
        let until = catch_up.until;
        let position = self.position(partition);
        if let Some(active) = self.active.remove(&partition) {
            active.task.abort();
        }
        let lost_end = self.lost_end(partition, until);
        let retained = self.retained_batches.remove(&partition);
        let operation = self
            .lost_operations
            .remove(&partition)
            .map_or(0, |entry| entry.operation);
        if position.value <= lost_end {
            error!(
                "Partition: {partition} lost offsets from: {} to: {lost_end} during read recovery",
                position.value
            );
            let error = lost_range(partition, operation, position.value..=lost_end);
            if let Some(retained) = &retained {
                self.deliver(
                    Err(Refusal {
                        error,
                        generation: retained.batch.stamp().map(|stamp| stamp.generation),
                    }),
                    Arc::clone(&retained.capacity),
                );
            } else {
                self.report(error);
            }
        }
        if let Some(mut retained) = retained {
            retained
                .batch
                .messages
                .retain(|message| message.header.offset >= position.value);
            retained.batch.count = u32::try_from(retained.batch.messages.len()).unwrap_or(u32::MAX);
            if !retained.batch.messages.is_empty() {
                self.deliver(Ok(vec![retained.batch]), retained.capacity);
            }
        }
    }
}

fn known_offset(sent: &PollingStrategy) -> Option<u64> {
    (sent.kind == PollingKind::Offset || sent.context().is_some()).then_some(sent.value)
}
