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

use super::{IggyPartition, PendingConsumerOffsetCommit, walked_segments};
use crate::journal::MessageLookup;
use crate::poll_plan::{
    DiskReadPlan, DiskSegment, LocalReads, PeerSegmentRun, PollContext, PollPlan, PollTier,
    REPLY_TARGET, ResidentTailSnapshot, SegmentSource,
};
use crate::remote_blocks::LocalSegment;
use crate::remote_segments::RemoteRange;
use crate::segment::{Segment, SegmentLocation};
use crate::{Partition, PollingArgs, PollingConsumer};
use iggy_common::PollingKind;
use iggy_object_store::{SegmentKey, SegmentObject};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::disk_io::DiskIo;
use server_common::poll::PollHistoryId;
use std::rc::Rc;
use std::sync::Arc;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Snapshot read resources synchronously on the partition owner.
    /// Only the owned snapshot crosses a suspension during disk I/O.
    #[cfg(test)]
    pub(crate) fn build_poll_plan(
        &mut self,
        consumer: PollingConsumer,
        args: &PollingArgs,
        validate_checksum: bool,
    ) -> PollPlan {
        self.build_poll_plan_within(consumer, args, validate_checksum, usize::MAX)
    }

    /// Hand polls the store that holds this partition's remote segments: the
    /// node's own store, or the peer's for a partition that follows another
    /// cluster's log.
    pub fn set_remote_segments(&mut self, remote: Rc<crate::RemoteSegments>) {
        self.remote_segments = Some(remote);
    }

    /// Forget the store this partition read remote segments from, so the
    /// shard hands it the right one again.
    pub(crate) fn clear_remote_segments(&mut self) {
        self.remote_segments = None;
    }

    #[must_use]
    pub(crate) const fn has_remote_segments(&self) -> bool {
        self.remote_segments.is_some()
    }

    pub(crate) const fn remote_segments(&self) -> Option<&Rc<crate::RemoteSegments>> {
        self.remote_segments.as_ref()
    }

    /// Hand polls the copy of the peer's segments in this cluster's store,
    /// or take it away with `None`. A poll that starts in a segment the copy
    /// holds reads it there, see [`crate::PeerCopyReads`].
    pub fn set_peer_copy(&mut self, copy: Option<crate::PeerCopyReads>) {
        if let Some(previous) = self.peer_copy.take()
            && copy
                .as_ref()
                .is_none_or(|next| !Rc::ptr_eq(next.remote(), previous.remote()))
            && let Some(prefix) = self.read_prefix()
        {
            previous.remote().forget_reader(prefix);
        }
        self.peer_copy = copy.map(Box::new);
    }

    /// The copy of the peer's segments that polls read, `None` without one.
    #[must_use]
    pub fn peer_copy(&self) -> Option<&crate::PeerCopyReads> {
        self.peer_copy.as_deref()
    }

    /// The partition leaves the shard: what its reads keep in the shard's
    /// cache goes, and what its GETs in flight fetch is not kept.
    pub(crate) fn forget_reads(&self) {
        self.read_policy.end();
        let prefix = self
            .read_prefix()
            .unwrap_or_else(|| crate::object_prefix(self.namespace(), self.created_revision()));
        if let Some(cache) = self.log.read_cache() {
            cache.forget_partition(prefix);
        }
        if let Some(remote) = &self.remote_segments {
            remote.forget_reader(prefix);
            if let Some(copy) = &self.peer_copy {
                copy.remote().forget_reader(prefix);
            }
        }
    }

    /// Stop outstanding reads from repopulating the replaced partition's
    /// cache, even when the new files use the same paths and offsets.
    pub(crate) fn invalidate_segment_reads(&mut self) {
        let settings = self.read_policy.current(None);
        self.forget_reads();
        let widest_batch = self.read_policy.widest_batch();
        self.read_policy = crate::remote_segments::ReadPolicy::default();
        self.read_policy.set(&settings);
        self.read_policy.note_batch(widest_batch);
        self.log.invalidate_sealed_read_state();
    }

    /// [`Self::build_poll_plan_within`] whose reads of the store use the
    /// shard's cache with `read_settings`, as the shard sets them through
    /// [`PollPlan::read_store_with`].
    #[cfg(test)]
    pub(crate) fn build_poll_plan_reading(
        &mut self,
        consumer: PollingConsumer,
        args: &PollingArgs,
        validate_checksum: bool,
        byte_budget: usize,
        read_settings: crate::PartitionReadSettings,
    ) -> PollPlan {
        let plan = self.build_poll_plan_within(consumer, args, validate_checksum, byte_budget);
        plan.read_store_with(|| read_settings);
        plan
    }

    #[cfg(test)]
    pub(crate) fn build_poll_plan_within(
        &mut self,
        consumer: PollingConsumer,
        args: &PollingArgs,
        validate_checksum: bool,
        byte_budget: usize,
    ) -> PollPlan {
        self.build_poll_plan_with_limits(
            consumer,
            args,
            validate_checksum,
            byte_budget,
            byte_budget,
        )
    }

    /// Stop at the segment covering the requested count or wire bytes.
    /// The snapshot budget separately bounds pinned direct journal buffers.
    pub(crate) fn build_poll_plan_with_limits(
        &mut self,
        consumer: PollingConsumer,
        args: &PollingArgs,
        validate_checksum: bool,
        max_selected_bytes: usize,
        snapshot_bytes: usize,
    ) -> PollPlan {
        let read_settings = self.read_policy.clone();
        // Reads the durable commit frontier (`self.offset`, stored only on
        // commit). Also used below as the poll's high-water bound: this function
        // is fully synchronous, so the single load cannot drift mid-plan.
        let commit_offset = self.offsets().commit_offset;
        let mut context = self.poll_context(consumer, args.auto_commit);
        let awaiting_peer = self.peer_log_awaiting_replay();
        if !self.offset_space.committed_seeded || args.count == 0 || awaiting_peer {
            if awaiting_peer {
                // This read has no serviceable history, even if replay catches
                // up before completion. Keep the owner's live I/O identity.
                context.history = PollHistoryId::default();
            }
            return PollPlan {
                commit_offset,
                context,
                tier: PollTier::Empty,
            };
        }

        let query = match args.kind {
            PollingKind::Timestamp => MessageLookup::Timestamp {
                timestamp: args.value,
                first_offset: self.first_readable_offset(),
                count: args.count,
                ceiling: commit_offset,
            },
            kind @ (PollingKind::Offset
            | PollingKind::First
            | PollingKind::Last
            | PollingKind::Next) => {
                let start_offset = match kind {
                    PollingKind::Offset => args.value,
                    PollingKind::First => 0,
                    // A reader resolves Last to the first returned offset.
                    // Count retained messages instead of subtracting offsets,
                    // so a gap does not shorten the requested suffix. A short
                    // reply still keeps the start of the requested run.
                    PollingKind::Last => self.last_poll_start_offset(args.count, commit_offset),
                    PollingKind::Next => self
                        .get_consumer_offset(consumer)
                        .map_or(0, |offset| offset + 1),
                    PollingKind::Timestamp => unreachable!(),
                };
                // A trim deletes the offsets up to its trim point, which a
                // local file can still hold: the segment a trim of the
                // long-term log ends in, until a later trim passes its end,
                // or a removed segment whose unlink did not last.
                let start_offset = start_offset.max(self.first_readable_offset());
                if start_offset > commit_offset {
                    return PollPlan {
                        commit_offset,
                        context,
                        tier: PollTier::Empty,
                    };
                }
                MessageLookup::Offset {
                    offset: start_offset,
                    count: args.count,
                    ceiling: commit_offset,
                }
            }
        };

        if args.auto_commit
            && let Ok(pending) = PendingConsumerOffsetCommit::try_from_polling_consumer(consumer, 0)
        {
            self.reclaim_offset_room_for(pending);
        }

        if self.keeps_long_term_log() && !self.polls_whole_tail(&query) {
            return PollPlan {
                commit_offset,
                context,
                tier: PollTier::Placed {
                    placed: crate::placed_read::PlacedReadPlan {
                        read_settings,
                        ..self.placed_read_plan(Some((query, snapshot_bytes)))
                    },
                    query,
                },
            };
        }

        let journal_bytes = if self.disk_io() == DiskIo::Direct {
            snapshot_bytes
        } else {
            max_selected_bytes
        };
        let tier = self
            .resident_poll_tier(query, journal_bytes)
            .unwrap_or_else(|| {
                self.disk_poll_tier(
                    &mut context,
                    query,
                    validate_checksum,
                    max_selected_bytes,
                    journal_bytes,
                    read_settings,
                )
            });
        PollPlan {
            commit_offset,
            context,
            tier,
        }
    }

    /// First retained offset of the last `count` readable messages at or below
    /// `ceiling`. Segment ranges are contiguous, so counting retained ranges
    /// avoids turning a gap in the offset space into missing messages.
    pub(crate) fn last_poll_start_offset(&self, count: u32, ceiling: u64) -> u64 {
        let floor = self.first_readable_offset();
        if count == 0 || floor > ceiling {
            return ceiling.saturating_add(1);
        }
        let long_term = if self.keeps_long_term_log() {
            self.long_term_segments()
        } else {
            &[]
        };
        let local_floor = long_term.last().map_or(floor, |segment| {
            floor.max(segment.end_offset.saturating_add(1))
        });
        let segments = self.log.segments();
        let segment_cutoff = segments.partition_point(|segment| segment.start_offset <= ceiling);
        let long_term_cutoff = long_term.partition_point(|segment| segment.start_offset <= ceiling);
        let mut persisted = segments[..segment_cutoff]
            .iter()
            .rev()
            .filter(|segment| segment.size.as_bytes_u64() > 0)
            .take_while(|segment| segment.end_offset >= local_floor)
            .map(|segment| (segment.start_offset.max(local_floor), segment.end_offset))
            .chain(
                long_term[..long_term_cutoff]
                    .iter()
                    .rev()
                    .map(|segment| (segment.start_offset, segment.end_offset)),
            )
            .peekable();
        let journal = &self.log.journal().inner;
        let mut resident = journal.resident_message_ranges(ceiling).peekable();
        let mut window = journal
            .window_message_range()
            .filter(|(start, _)| *start <= ceiling);

        let mut remaining = u64::from(count);
        let mut uncounted_end = ceiling;
        loop {
            let persisted_end = persisted.peek().map(|&(_, end)| end);
            let resident_end = resident.peek().map(|&(_, end)| end);
            let window_end = window.map(|(_, end)| end);
            let range = if resident_end >= persisted_end && resident_end >= window_end {
                resident.next()
            } else if persisted_end >= window_end {
                persisted.next()
            } else {
                window.take()
            };
            let Some((start, end)) = range else {
                break;
            };
            let start = start.max(floor);
            // The ranges are ordered by end offset. Keep only the part
            // below the ranges already counted, even if two tiers overlap.
            let end = end.min(uncounted_end);
            if start > end {
                continue;
            }
            let available = (end - start).saturating_add(1);
            if remaining <= available {
                return end - (remaining - 1);
            }
            remaining -= available;
            if start == floor {
                break;
            }
            uncounted_end = start - 1;
        }
        floor
    }

    fn resident_poll_tier(&self, query: MessageLookup, byte_budget: usize) -> Option<PollTier> {
        let journal = &self.log.journal().inner;
        let serve_journal_first = match query {
            MessageLookup::Offset { offset, .. } => {
                let hit = journal
                    .window_floor()
                    .is_some_and(|oldest| offset >= oldest);
                if !hit && self.disk_io() == DiskIo::Direct {
                    journal.note_poll_below_floor();
                }
                hit
            }
            MessageLookup::Timestamp { .. } => !self.has_persisted_segment_bytes(),
        };

        if !serve_journal_first {
            return None;
        }
        Some(
            match journal.get_sync(&query, byte_budget.min(REPLY_TARGET)) {
                Some(((fragments, last_matching_offset, message_count), truncated)) => {
                    PollTier::Resident {
                        fragments,
                        last_matching_offset,
                        message_count,
                        truncated,
                    }
                }
                None => PollTier::Empty,
            },
        )
    }

    /// The admission inputs of a poll by `consumer`. A group poll also gets
    /// the installed owner and, while one is installed, a hold on the
    /// evidence that the group drained.
    fn poll_context(&mut self, consumer: PollingConsumer, auto_commit: bool) -> PollContext {
        let owner = match consumer {
            PollingConsumer::ConsumerGroup(group_id, _) => {
                self.consumer_group_owner(group_id as u64)
            }
            PollingConsumer::Consumer(..) => None,
        };
        let group_poll = match consumer {
            PollingConsumer::ConsumerGroup(group_id, _) if owner.is_some() => Some(Arc::clone(
                self.consumer_group_polls
                    .entry(group_id as u64)
                    .or_default(),
            )),
            PollingConsumer::ConsumerGroup(..) | PollingConsumer::Consumer(..) => None,
        };
        PollContext {
            history: self.poll_history,
            consumer,
            auto_commit,
            owner,
            _group_poll: group_poll,
            peer_first_segment: None,
            peer_segments: None,
        }
    }

    /// Reclaims the offset keys that no durable offset holds when a full map
    /// leaves no room for the new key of the auto-commit `pending`.
    fn reclaim_offset_room_for(&self, pending: PendingConsumerOffsetCommit) {
        let capacity = self.consumer_offset_capacity_for(pending.kind);
        if !capacity.is_uncertain() && !self.offset_key_exists(pending.kind, pending.consumer_id) {
            let map_count = self.consumer_offset_map_count(pending.kind);
            if map_count >= capacity.limit() {
                self.reclaim_phantom_offsets(pending.kind, map_count);
            }
        }
    }

    /// The disk tier of a poll for `query`: the segments that the walk visits,
    /// cut at the query count or `max_selected_bytes`, and a snapshot of the
    /// resident journal tail. [`PollTier::Empty`] when a peer copy holds no
    /// first segment yet.
    fn disk_poll_tier(
        &mut self,
        context: &mut PollContext,
        query: MessageLookup,
        validate_checksum: bool,
        max_selected_bytes: usize,
        journal_bytes: usize,
        read_settings: crate::remote_segments::ReadPolicy,
    ) -> PollTier {
        let (start_segment, start_position, start_index_offset) = self.disk_poll_start(&query);
        // Cap resident sealed read handles: touch this poll's start segment so
        // the LRU keeps the hot set and drops the least-recently-used fd +
        // index (a no-op for the active segment, whose slot is bounded by
        // rotation instead).
        self.log.touch_sealed_read_state(start_segment);
        // Snapshot only the segments the disk walk visits (`start_segment..`),
        // so `start_position` applies to the first snapshotted segment. Every
        // segment carries its shared read-state handle so the off-borrow read
        // reuses (or fills) the cached fd; only a sealed one also resolves its
        // start byte from the shared sparse index.
        let object_prefix = self.read_prefix();
        let walked = walked_segments(
            &self.log.segments()[start_segment..],
            query.count(),
            max_selected_bytes,
        );
        let Some((remote, walked)) = self.peer_copy_run(start_segment, walked) else {
            return PollTier::Empty;
        };
        if self.peer_log.is_some() {
            context.peer_first_segment = self
                .log
                .segments()
                .get(start_segment)
                .map(|segment| segment.start_offset);
            context.peer_segments = PeerSegmentRun::of(
                &self.log.segments()[start_segment..start_segment + walked],
                remote.is_some(),
            );
        }
        let keyed_by_both_offsets = self.reads_segments_keyed_by_both_offsets();
        let cut = start_segment + walked < self.log.segments().len();
        let remote_range = |segment: &Segment| match object_prefix {
            Some(prefix) if segment.location == SegmentLocation::Remote => Some(RemoteRange {
                key: SegmentKey {
                    prefix,
                    start_offset: segment.start_offset,
                    object: SegmentObject::Log,
                },
                keyed_end_offset: keyed_by_both_offsets.then_some(segment.end_offset),
                range: 0..segment.size.as_bytes_u64(),
            }),
            _ => None,
        };
        let snapshot = |slot: usize| {
            let segment = &self.log.segments()[slot];
            DiskSegment {
                start_offset: segment.start_offset,
                persisted: segment.size.as_bytes_u64(),
                read_state: Rc::clone(&self.log.sealed_read_state()[slot]),
                sealed: segment.sealed,
                source: remote_range(segment).map_or(SegmentSource::Local, SegmentSource::Remote),
            }
        };
        let segments = (start_segment..start_segment + walked)
            .map(snapshot)
            .collect();
        let next_segment = self
            .log
            .segments()
            .get(start_segment + walked)
            .filter(|next| {
                remote.as_ref().is_none_or(|_| {
                    self.peer_copy
                        .as_ref()
                        .is_some_and(|copy| copy.holds(next.start_offset, next.end_offset))
                }) && (remote.is_some() || self.peer_copy.is_none())
            })
            .filter(|next| {
                next.location == SegmentLocation::Remote || self.disk_io() == DiskIo::Direct
            })
            .map(|_| snapshot(start_segment + walked));
        let remote_store = if remote.is_some() {
            crate::remote_segments::RemoteStoreKind::PeerCopy
        } else {
            crate::remote_segments::RemoteStoreKind::Primary
        };
        let disk = DiskReadPlan {
            local: self.local_reads(),
            cache: self.log.read_cache(),
            partition_dir: self.partition_dir_resolution(),
            remote: remote.or_else(|| self.remote_segments.clone()),
            object_prefix: object_prefix.or_else(|| {
                (self.disk_io() == DiskIo::Direct)
                    .then(|| crate::object_prefix(self.namespace(), self.created_revision()))
            }),
            index_fetches: self.index_fetches.fence_for(remote_store),
            segments,
            next_segment,
            cut,
            deadline: None,
            request_deadline: None,
            start_position,
            start_index_offset,
            namespace_raw: self.namespace().inner(),
            validate_checksum,
            bytes_per_message: self.mean_encoded_message_size(),
            first_batch_limit: None,
            read_settings,
        };
        // Snapshot the resident journal tail now (on the pump, under the
        // borrow) so the straddle splice runs off-task on owned data with no
        // partition reference. Point-in-time, so immune to a concurrent commit
        // evicting the run just past the disk match.
        let resident_tail =
            self.resident_tail_snapshot(query, journal_bytes, start_segment, walked);
        PollTier::Disk {
            disk,
            query,
            resident_tail,
        }
    }

    /// Where a poll of a peer's log that walks `walked` segments from
    /// `start_segment` reads them, and how many: from the copy in this
    /// cluster's store while it holds them, or from the partition's store,
    /// as `None`, while they are exposed or the partition reads no copy.
    /// `None` when the first segment is neither copied nor exposed, so the
    /// poll finds nothing yet.
    fn peer_copy_run(
        &self,
        start_segment: usize,
        walked: usize,
    ) -> Option<(Option<Rc<crate::RemoteSegments>>, usize)> {
        let Some(copy) = self.peer_copy.as_ref().filter(|_| self.peer_log.is_some()) else {
            return Some((None, walked));
        };
        let segments = &self.log.segments()[start_segment..start_segment + walked];
        match copy.run(segments) {
            crate::peer_copy::CopyRun::Copy(run) => Some((Some(Rc::clone(copy.remote())), run)),
            crate::peer_copy::CopyRun::Peer(run) => Some((None, run)),
            crate::peer_copy::CopyRun::Held => None,
        }
    }

    /// The first offset that retention kept: past the trim point of the
    /// long-term log on a partition that keeps one. Otherwise the start of
    /// the first segment, and past the trim point of the chain.
    #[must_use]
    pub fn first_retained_offset(&self) -> u64 {
        if self.keeps_long_term_log() {
            return self
                .long_term_trim_point()
                .map_or(0, |trim_point| trim_point.saturating_add(1));
        }
        self.log
            .segments()
            .first()
            .map_or(0, |segment| segment.start_offset)
            .max(self.past_chain_trim_point())
    }

    /// The first offset a poll may read: [`Self::first_retained_offset`],
    /// except that with buffered I/O a deleted segment can still have
    /// bodies in the repair ring, and only the trim point of the chain
    /// removes them from reads.
    fn first_readable_offset(&self) -> u64 {
        if self.keeps_long_term_log() || self.disk_io() == DiskIo::Direct {
            return self.first_retained_offset();
        }
        self.past_chain_trim_point()
    }

    fn past_chain_trim_point(&self) -> u64 {
        self.chain_trim_point()
            .map_or(0, |trim_point| trim_point.saturating_add(1))
    }

    /// Whether a poll of a long-term partition starts in its local segments
    /// and above every placed batch it holds, so the disk and journal tier
    /// read it with their cached handles. Placed batches only the placed
    /// read puts back together.
    ///
    /// A timestamp poll starts above them when every placed batch is stamped
    /// before it, and in the local segments when no long-term segment that
    /// starts below them holds a message stamped at or after it: local
    /// retention may have removed those segments' local copies.
    fn polls_whole_tail(&self, query: &MessageLookup) -> bool {
        let Some(first) = self
            .log
            .segments()
            .first()
            .filter(|first| first.location == SegmentLocation::Local)
        else {
            return false;
        };
        match *query {
            MessageLookup::Offset { offset, .. } => {
                first.start_offset <= offset
                    && self
                        .newest_placed_offset()
                        .is_none_or(|newest| newest < offset)
            }
            MessageLookup::Timestamp { timestamp, .. } => {
                let long_term = self.long_term_segments();
                let below =
                    long_term.partition_point(|segment| segment.start_offset < first.start_offset);
                self.newest_placed_timestamp()
                    .is_none_or(|newest| newest < timestamp)
                    && long_term[..below]
                        .iter()
                        .all(|segment| segment.max_timestamp < timestamp)
            }
        }
    }

    /// The last offset of the newest placed batch this partition took, in a
    /// segment or in its journal, or past it: neither side forgets a batch
    /// that leaves. `None` when it never took one.
    pub(crate) fn newest_placed_offset(&self) -> Option<u64> {
        self.log
            .newest_placed_offset()
            .max(self.log.journal().inner.newest_placed_offset())
    }

    /// The broker timestamp of the newest placed batch this partition took,
    /// kept as [`Self::newest_placed_offset`] is.
    pub(crate) fn newest_placed_timestamp(&self) -> Option<u64> {
        self.log
            .newest_placed_timestamp()
            .max(self.log.journal().inner.newest_placed_timestamp())
    }

    /// What a poll of this partition reads when it places its batches: its
    /// segments that hold a batch, and the placed batches still in its
    /// journal. Taken under the partition borrow, so the read runs without.
    ///
    /// A poll supplies its query and journal snapshot budget. A read that
    /// starts above the long-term floor passes none.
    pub(crate) fn placed_read_plan(
        &self,
        poll: Option<(MessageLookup, usize)>,
    ) -> crate::placed_read::PlacedReadPlan {
        let long_term = self.long_term_segments();
        let first = match poll.map(|(query, _)| query) {
            Some(MessageLookup::Offset { offset, .. }) => {
                long_term.partition_point(|segment| segment.end_offset < offset)
            }
            Some(MessageLookup::Timestamp { timestamp, .. }) => {
                long_term.partition_point(|segment| segment.max_timestamp < timestamp)
            }
            None => long_term.len(),
        };
        let carried = long_term[first..]
            .len()
            .min(crate::placed_read::LONG_TERM_SEGMENTS_PER_POLL);
        let long_term_next = long_term.get(first + carried).copied();
        let long_term = long_term[first..first + carried].to_vec();
        let segments = self
            .log
            .segments()
            .iter()
            .zip(self.log.sealed_read_state())
            .filter(|(segment, _)| {
                segment.location == SegmentLocation::Local && segment.size.as_bytes_u64() > 0
            })
            .map(|(segment, state)| crate::placed_read::PlacedSegment {
                local: LocalSegment::new(
                    state.identity.get(),
                    segment.size.as_bytes_u64(),
                    segment.sealed,
                ),
                start_offset: segment.start_offset,
                end_offset: segment.end_offset,
                max_timestamp: segment.max_timestamp,
                size: segment.size.as_bytes_u64(),
                holds_placed: segment.holds_placed,
            })
            .collect();
        let (resident, resident_limited) = self
            .log
            .journal()
            .inner
            .resident_message_snapshot(poll.filter(|_| self.disk_io() == DiskIo::Direct));
        crate::placed_read::PlacedReadPlan {
            cache: self.log.read_cache(),
            local: self.local_reads(),
            partition_dir: self.partition_dir_resolution(),
            segments,
            resident,
            resident_limited,
            remote: self.remote_segments.clone(),
            deadline: None,
            request_deadline: None,
            first_batch_limit: None,
            prefix: crate::object_prefix(self.namespace(), self.created_revision()),
            long_term,
            long_term_floor: self.long_term_floor(),
            long_term_next,
            read_settings: self.read_policy.clone(),
        }
    }

    fn local_reads(&self) -> LocalReads {
        LocalReads {
            storage: self.storage(),
            disk_io: self.disk_io(),
            #[cfg(feature = "simulator")]
            runtime: None,
        }
    }

    /// Snapshot the resident journal tail (oldest resident offset + op-ascending
    /// message entry clones) for the disk-tier straddle continuation. Taken
    /// synchronously under the partition borrow so the splice runs off-task on
    /// owned data; see [`ResidentTailSnapshot`].
    fn resident_tail_snapshot(
        &self,
        query: MessageLookup,
        byte_budget: usize,
        start: usize,
        walked: usize,
    ) -> ResidentTailSnapshot {
        let journal = &self.log.journal().inner;
        if self.disk_io() == DiskIo::Buffered {
            return ResidentTailSnapshot {
                continuation_offset: journal.oldest_resident_offset(),
                entries: journal.resident_message_entries(),
                ..ResidentTailSnapshot::default()
            };
        }
        let segments = &self.log.segments()[start..start + walked];
        let handover = if matches!(query, MessageLookup::Offset { .. }) {
            journal.window_position().filter(|position| {
                segments.iter().any(|segment| {
                    segment.start_offset == position.segment_start
                        && position.position < segment.size.as_bytes_u64()
                })
            })
        } else {
            None
        };
        let budget = byte_budget.min(REPLY_TARGET);
        let capture = |position: Option<crate::BodyPosition>| {
            if position.is_none() && start + walked < self.log.segments().len() {
                return None;
            }
            let mut remaining = query.count();
            if let MessageLookup::Offset { offset, .. } = query {
                let floor = if position.is_some() {
                    journal.window_floor()
                } else {
                    journal.oldest_resident_offset()
                }?;
                // Linked segments may skip offsets. Count only the messages
                // in the segments the disk walk visits before the handover.
                for segment in segments
                    .iter()
                    .filter(|segment| segment.size.as_bytes_u64() > 0)
                {
                    let end = segment.end_offset.saturating_add(1).min(floor);
                    let messages = end.saturating_sub(offset.max(segment.start_offset));
                    remaining =
                        remaining.saturating_sub(u32::try_from(messages).unwrap_or(u32::MAX));
                }
            }
            if position.is_some()
                && journal.window_exceeds_budget(remaining, query.ceiling(), budget)
            {
                return None;
            }
            let snapshot = journal.window_snapshot(query, position, remaining, budget);
            (snapshot.window_position.is_none() || !snapshot.limited).then_some(snapshot)
        };
        // If the flushed prefix pins too much, serve it from disk and
        // reserve the snapshot for messages that have no segment copy.
        let Some(mut snapshot) = handover.and_then(|position| capture(Some(position))) else {
            return capture(None).unwrap_or_default();
        };
        // A linked segment can start above the next offset. Its predecessor
        // proves how far the disk walk must get before crossing that gap.
        if let Some(position) = snapshot.window_position
            && position.position == 0
            && let Some(previous) = segments.iter().rev().find(|segment| {
                segment.start_offset < position.segment_start && segment.size.as_bytes_u64() > 0
            })
        {
            snapshot.continuation_offset = Some(previous.end_offset.saturating_add(1));
        }
        snapshot
    }
}
