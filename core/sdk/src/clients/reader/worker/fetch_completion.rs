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

use std::sync::Arc;

use iggy_common::{FetchedSection, IggyError, PolledMessages, PollingKind, PollingStrategy};

use super::{
    Active, CompletedFetch, RetainedBatch, Worker, decrypt_messages, may_hide_commit, section_start,
};
use crate::clients::reader::progress::PendingCommit;
use crate::clients::reader::{FetchCapacity, ORDERING};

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
                        self.lose(*partition, sent, &error);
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
                    if committing
                        && may_hide_commit(error)
                        && self.is_current_generation(partition, generation)
                    {
                        self.lose(partition, &sent, error);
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
            if current
                && self.skipped_by_lost_read(
                    partition,
                    &sent,
                    section_start(&section),
                    section.context,
                )
            {
                let until = section.next_offset.saturating_sub(1);
                self.start_catch_up(partition, sent.value, until, section.context);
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
                let _: Option<u64> = self.lost_operations.remove(&partition);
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
                let moved = self.advance(sent, &section);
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
                    let _: bool = self.advance(sent, &section);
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
}
