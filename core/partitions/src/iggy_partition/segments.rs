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

#[cfg(any(test, feature = "simulator"))]
use super::SegmentEviction;
use super::link_hold::{capped_kept_from, held_retention, kept_from, link_kept_from, lowest_kept};
use super::{
    CleanupShortfall, EvictedCopies, EvictedCopy, HeldRetention, IggyPartition, LinkHold,
    LinkHoldCap, LocalEnvelope, PendingConsumerOffsetCommit, PendingSegmentRemoval,
    PendingSidecarCleanup, PendingTiering, QueuedHold, RETENTION_SIDECAR_RETRIES_MAX,
    RemovingSegment, RetentionCutoffs, SEGMENT_REMOVAL_BUDGET_PER_PASS, SegmentRemoval,
    SidecarCleanupTarget, leading_expired_end, leading_oversized_end, peek_operation,
    retention_end, settle_cleaned_segment,
};
use crate::PartitionsConfig;
use crate::chain_rebuild::ConsumerBarrier;
use crate::io::{
    ExpiryCleanup, InlineIoKind, InlineRetentionKind, PartitionIoContinuation, PartitionIoJob,
    PartitionIoResult, RetentionIoJob, RetentionIoResult,
};
use crate::link_trim::{LinkTrimHold, TRIM_LINKED_SEGMENTS, TrimLinkedSegments};
use crate::segment::{Segment, SegmentLocation};
use crate::state_machine::MachineCommand;
use crate::state_transfer::{InstallSidecarSweep, LocalExpiry};
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{ConsumerKind, IggyByteSize, IggyError, IggyExpiry, IggyTimestamp};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::SegmentStorage;
use server_common::disk_io::DiskIo;
use server_common::iobuf::Frozen;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::Arc;
use tracing::{debug, warn};

use consensus::Consensus;

// Pace persistent unlink failures on the shard's existing 10 ms tick.
const RETENTION_RETRY_TICKS: u64 = 100;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) fn prepare_materialization(
        &mut self,
        frozen_batches: Vec<Frozen<4096>>,
        index_bytes: Vec<u8>,
        batch_count: u32,
        written: u64,
        completes: bool,
    ) -> Result<Option<crate::MaterializationIoJob>, IggyError> {
        if batch_count == 0 || !self.log.has_segments() {
            return Ok(None);
        }
        let bodies_written = self.validated_segment_bytes(&frozen_batches, written)?;
        let messages_writer = self
            .log
            .messages_writers()
            .last()
            .and_then(Option::as_ref)
            .cloned();
        let index_writer = self
            .log
            .index_writers()
            .last()
            .and_then(Option::as_ref)
            .cloned();
        if bodies_written.is_none() && (messages_writer.is_none() || index_writer.is_none()) {
            let saved = frozen_batches
                .iter()
                .try_fold(0_u64, |saved, batch| {
                    saved.checked_add((batch.len() - size_of::<PrepareHeader>()) as u64)
                })
                .ok_or(IggyError::CannotWriteToFile)?;
            let segment = self.log.active_segment_mut();
            segment.size = IggyByteSize::from(
                segment
                    .size
                    .as_bytes_u64()
                    .checked_add(saved)
                    .ok_or(IggyError::CannotWriteToFile)?,
            );
            return Ok(None);
        }
        let index_writer = index_writer.ok_or(IggyError::CannotWriteToFile)?;
        let segment = self.log.active_segment();
        let target = crate::io::MaterializationTarget {
            namespace: self.namespace(),
            incarnation: self.incarnation,
            poll_history: self.poll_history,
            segment_start: segment.start_offset,
            segment_size: segment.size.as_bytes_u64(),
            messages_position: messages_writer.as_ref().map(|writer| writer.position()),
            messages_writer,
            index_position: index_writer.position(),
            index_writer,
        };
        let checksum = if written == 0 {
            self.take_segment_hasher(target.segment_size)
        } else {
            self.materialization
                .as_mut()
                .and_then(|pending| pending.checksum.take())
        };
        let digest =
            self.take_materialization_digest(target.segment_start, target.segment_size, written);
        let frozen_batches = if bodies_written.is_some() && checksum.is_none() && digest.is_none() {
            Vec::new()
        } else {
            frozen_batches
        };
        let job = crate::MaterializationIoJob {
            allocation_charge: crate::io::materialization_allocation_charge(
                &frozen_batches,
                frozen_batches.capacity(),
                index_bytes.capacity(),
            )
            .ok_or(IggyError::CannotWriteToFile)?,
            target,
            batches: frozen_batches,
            indexes: index_bytes,
            bodies_written,
            written,
            completes,
            checksum,
            digest,
        };
        Ok(Some(job))
    }

    fn validated_segment_bytes(
        &self,
        frozen_batches: &[Frozen<4096>],
        written: u64,
    ) -> Result<Option<u64>, IggyError> {
        let Some(persistence) = self
            .persistence
            .as_ref()
            .filter(|wal| wal.segment_checkpoint().is_some())
        else {
            if self.disk_io() == DiskIo::Direct {
                warn!(target: "partitions::iggy_partition", namespace_raw = self.namespace().inner(),
                    "direct segment writes require a WAL segment checkpoint");
                return Err(IggyError::CannotWriteToFile);
            }
            return Ok(None);
        };
        let segment = self.log.active_segment();
        let position = segment
            .size
            .as_bytes_u64()
            .checked_add(written)
            .ok_or(IggyError::CannotWriteToFile)?;
        persistence.validate_segment_prefix(frozen_batches, segment.start_offset, position, self.durability().is_persisted())
            .map(Some)
            .map_err(|error| {
                warn!(target: "partitions::iggy_partition", %error, "cannot expose the segment prefix");
                IggyError::CannotSyncFile
            })
    }

    /// The digest a save `written` bytes into its chunk feeds: the chain's for
    /// the first piece, the one the previous piece handed back after it.
    fn take_materialization_digest(
        &mut self,
        segment_start: u64,
        segment_size: u64,
        written: u64,
    ) -> Option<Box<crate::segment_chain::SegmentDigest>> {
        if written == 0 {
            self.segment_chain
                .as_mut()
                .and_then(|chain| chain.take_digest(segment_start, segment_size))
        } else {
            self.materialization
                .as_mut()
                .and_then(|pending| pending.digest.take())
        }
    }

    pub(super) fn accept_materialization(
        &mut self,
        result: crate::MaterializationIoResult,
    ) -> Result<(), IggyError> {
        let target = result.target;
        if target.incarnation != self.incarnation || target.poll_history != self.poll_history {
            return Err(IggyError::CannotWriteToFile);
        }
        let segment_index = self
            .log
            .segments()
            .iter()
            .rposition(|segment| segment.start_offset == target.segment_start)
            .ok_or(IggyError::CannotWriteToFile)?;
        let messages_writer = self
            .log
            .messages_writers()
            .get(segment_index)
            .and_then(Option::as_ref);
        let same_messages_writer = match (messages_writer, target.messages_writer.as_ref()) {
            (Some(installed), Some(captured)) => {
                Rc::ptr_eq(installed, captured)
                    && Some(installed.position()) == target.messages_position
            }
            (None, None) => true,
            _ => false,
        };
        if !same_messages_writer
            || !self
                .log
                .index_writers()
                .get(segment_index)
                .and_then(Option::as_ref)
                .is_some_and(|writer| {
                    Rc::ptr_eq(writer, &target.index_writer)
                        && writer.position() == target.index_position
                })
            || self.log.segments()[segment_index].size.as_bytes_u64() != target.segment_size
        {
            return Err(IggyError::CannotWriteToFile);
        }
        let (saved, saved_indexes) = result.outcome?;
        let size = target
            .segment_size
            .checked_add(saved)
            .ok_or(IggyError::CannotWriteToFile)?;
        let _: u64 = target
            .index_position
            .checked_add(saved_indexes)
            .ok_or(IggyError::CannotWriteToFile)?;
        if let Some(position) = target.messages_position {
            let _: u64 = position
                .checked_add(saved)
                .ok_or(IggyError::CannotWriteToFile)?;
        }
        if let Some(writer) = target.messages_writer {
            writer.advance(saved);
        }
        target.index_writer.advance(saved_indexes);
        self.log.segments_mut()[segment_index].size = IggyByteSize::from(size);
        if saved == 0 {
            if let Some(pending) = self.materialization.as_mut() {
                pending.checksum = result.checksum;
                pending.digest = result.digest;
            }
        } else {
            if let Some(hasher) = result.checksum {
                let _: Option<crate::state_transfer::SegmentChecksumMemo> =
                    self.segment_checksum_cache.borrow_mut().insert(
                        target.segment_start,
                        crate::state_transfer::SegmentChecksumMemo::Hashing {
                            hashed_len: size,
                            hasher,
                        },
                    );
            }
            if let Some(chain) = self.segment_chain.as_mut() {
                chain.restore_digest(result.digest);
            }
        }
        Ok(())
    }

    pub(crate) async fn rotate_segment(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<(), IggyError> {
        let start_offset = self.log.active_segment().end_offset + 1;
        self.rotate_segment_at(config, start_offset).await
    }

    /// Seal the active segment and plant a fresh empty one at `start_offset`.
    ///
    /// Shared by the size-driven roll, which plants at `end_offset + 1`, and the
    /// boot re-anchor, which plants at the append point the reservation moved the
    /// counter to. One seal path, and one order: the new segment's files are
    /// created BEFORE the sealed segment's writers are torn down, so a failed
    /// create leaves the chain serviceable.
    pub(super) async fn rotate_segment_at(
        &mut self,
        config: &PartitionsConfig,
        start_offset: u64,
    ) -> Result<(), IggyError> {
        self.settle_retention_trim().await?;
        let sealed_end = self.log.active_segment().end_offset;
        debug_assert!(
            start_offset > sealed_end,
            "a plant at {start_offset} overlaps the sealed tail ending at {sealed_end}"
        );
        // A wider gap than the roll's own is legitimate only with the anchor
        // already durable, which is the caller's obligation
        // (`record_reanchor_gap`) and is otherwise readable nowhere in here.
        #[cfg(debug_assertions)]
        if start_offset > sealed_end.saturating_add(1)
            && let Some(partition_dir) = self.partition_dir()
        {
            debug_assert!(
                matches!(
                    crate::segment_anchor::read_anchor_with_storage(
                        &self.storage(),
                        &partition_dir,
                        start_offset,
                    ).await,
                    Ok(Some(anchor)) if anchor.covers(
                        start_offset,
                        self.log.active_segment().start_offset,
                        sealed_end,
                    )
                ),
                "a plant at {start_offset} leaves a gap past {sealed_end} with no anchor"
            );
        }
        let (target, job) = self.prepare_rotation(config, start_offset, false);
        let installed = job
            .execute_with_storage(&self.storage(), self.consensus.message_bus())
            .await?;
        self.accept_rotation(&target, installed)
    }

    /// `after_gap` says that the batch the planted segment opens with is
    /// marked to continue the log above a gap.
    pub(super) fn prepare_rotation(
        &self,
        config: &PartitionsConfig,
        start_offset: u64,
        after_gap: bool,
    ) -> (crate::io::RotationTarget, crate::io::SegmentIoJob) {
        let segment = self.log.active_segment();
        let messages_writer = self
            .log
            .messages_writers()
            .last()
            .and_then(Option::as_ref)
            .cloned();
        let index_writer = self
            .log
            .index_writers()
            .last()
            .and_then(Option::as_ref)
            .cloned();
        // An empty active segment is rotated only when the next batch
        // continues the log above a gap. It holds nothing to seal, and its
        // name claims offsets of the gap, so it leaves the log instead.
        let retires_empty = segment.size.as_bytes_u64() == 0;
        let chain_append = self.segment_chain.as_ref().and_then(|chain| {
            if !retires_empty {
                return chain.seal(segment, self.created_revision());
            }
            // The empty front goes, so the trim point moves to the gap's last
            // offset first, as retention moves it before a segment goes. Boot
            // refuses a front above the offset after the trim point, and the
            // first floor advance over the gap waits for its truncation.
            if self.log.segments().len() > 1 {
                return None;
            }
            chain.trim(start_offset.checked_sub(1)?)
        });
        let target = crate::io::RotationTarget {
            chain_record: chain_append.as_ref().map(|append| append.record),
            incarnation: self.incarnation,
            poll_history: self.poll_history,
            segment_start: segment.start_offset,
            segment_size: segment.size.as_bytes_u64(),
            segment_end: segment.end_offset,
            planted_start: start_offset,
            planted_after_gap: after_gap,
            retires_empty,
            messages_position: messages_writer.as_ref().map(|writer| writer.position()),
            index_position: index_writer.as_ref().map(|writer| writer.position()),
            messages_writer,
            index_writer,
        };
        let mut job = self.prepare_empty_segment(config, start_offset);
        if retires_empty {
            let retained_front = (self.log.segments().len() == 1 && self.tracks_retained_front())
                .then(|| crate::state_transfer::RetainedFront {
                    group: self.namespace().inner(),
                    incarnation: self.created_revision(),
                    first_offset: start_offset,
                });
            job.deferred.get_or_insert_with(Box::default).retired =
                Some(self.retired_segment_files(segment.start_offset, retained_front));
        } else if self.persistence.is_some() {
            job.old_index.clone_from(&target.index_writer);
        }
        job.chain_append = chain_append;
        (target, job)
    }

    /// The files of the active segment that starts at `start_offset`, for a
    /// rotation that takes the segment out of the log.
    fn retired_segment_files(
        &self,
        start_offset: u64,
        retained_front: Option<crate::state_transfer::RetainedFront>,
    ) -> crate::io::RetiredSegmentFiles {
        let (messages_path, index_path) = self
            .log
            .storages()
            .last()
            .map_or((None, None), SegmentStorage::segment_and_index_paths);
        crate::io::RetiredSegmentFiles {
            paths: [
                messages_path,
                index_path,
                self.anchor_cleanup_path(start_offset),
            ],
            directory: self.partition_dir(),
            retained_front,
        }
    }

    pub(super) fn accept_rotation(
        &mut self,
        target: &crate::io::RotationTarget,
        mut installed: crate::io::InstalledSegment,
    ) -> Result<(), IggyError> {
        installed.segment.starts_after_gap = target.planted_after_gap;
        let segment = self.log.active_segment();
        let messages_writer = self.log.messages_writers().last().and_then(Option::as_ref);
        let index_writer = self.log.index_writers().last().and_then(Option::as_ref);
        if target.incarnation != self.incarnation || target.poll_history != self.poll_history {
            return Err(IggyError::CannotWriteToFile);
        }
        if segment.start_offset != target.segment_start
            || segment.size.as_bytes_u64() != target.segment_size
            || segment.end_offset != target.segment_end
            || messages_writer.map(Rc::as_ptr) != target.messages_writer.as_ref().map(Rc::as_ptr)
            || index_writer.map(Rc::as_ptr) != target.index_writer.as_ref().map(Rc::as_ptr)
            || messages_writer.map(|writer| writer.position()) != target.messages_position
            || index_writer.map(|writer| writer.position()) != target.index_position
            || installed.segment.start_offset <= segment.end_offset
        {
            return Err(IggyError::CannotWriteToFile);
        }
        let sealed_index = self.log.segments().len() - 1;
        let start_offset = installed.segment.start_offset;
        if target.retires_empty {
            if segment.size.as_bytes_u64() != 0 {
                return Err(IggyError::CannotWriteToFile);
            }
            let _: Option<(Segment, SegmentStorage)> = self.log.retire_back();
            self.accept_empty_segment(installed);
            let _: Option<crate::state_transfer::SegmentChecksumMemo> = self
                .segment_checksum_cache
                .borrow_mut()
                .remove(&target.segment_start);
            if let Some(chain) = self.segment_chain.as_mut() {
                let _: Vec<u64> = chain.sealed(target.chain_record.as_ref(), start_offset);
            }
            debug!(
                target: "partitions::iggy_partition",
                namespace_raw = self.namespace().inner(),
                retired_start = target.segment_start,
                start_offset,
                "replaced the empty active segment with one above a gap"
            );
            return Ok(());
        }
        self.log.active_segment_mut().sealed = true;
        self.accept_empty_segment(installed);
        self.stats.increment_segments_count(1);
        self.log.storages_mut()[sealed_index].seal();
        self.log.messages_writers_mut()[sealed_index] = None;
        self.log.index_writers_mut()[sealed_index] = None;
        self.log.indexes_mut()[sealed_index] = None;
        self.log.reset_read_state(sealed_index);
        self.stamp_sealed_segment(target.segment_start);
        if let Some(chain) = self.segment_chain.as_mut() {
            let diverged = chain.sealed(target.chain_record.as_ref(), start_offset);
            // A segment whose bytes did not all pass through the digest seals
            // without a record, so it gets one hashed from disk.
            if target.chain_record.is_none() {
                if let Some(prefix) = self.object_prefix() {
                    self.request_tiering(prefix);
                }
            } else {
                self.want_upload();
            }
            self.chain_settled(&diverged);
        }
        debug!(
            target: "partitions::iggy_partition",
            namespace_raw = self.namespace().inner(),
            sealed_end = target.segment_end,
            start_offset,
            "sealed the active segment and planted a fresh one"
        );
        Ok(())
    }

    /// Minimum committed offset across all consumers and consumer groups, with
    /// the holder's identity. `None` when nothing has been committed, in which
    /// case there is no deletion barrier. External groups never hold retention.
    pub(crate) fn min_committed_offset(&self) -> Option<(u64, ConsumerKind, u32)> {
        // A view change can roll back live poll progress before its auto-commit replicates.
        let mut minimum = None;
        for kind in [ConsumerKind::Consumer, ConsumerKind::ConsumerGroup] {
            self.durable_consumer_offsets.with_entries(kind, |entries| {
                for (&id, state) in entries {
                    if minimum.is_none_or(|(offset, _, _)| state.committed_offset < offset) {
                        minimum = Some((state.committed_offset, kind, id));
                    }
                }
            });
        }
        minimum
    }

    /// The lowest offset a consumer or a consumer group committed on this
    /// replica, the one `min_committed_offset` reads, while every offset
    /// file loaded. A key is stranded when boot could not load its file,
    /// torn or corrupt, or a delete could not remove it. Its offset is then
    /// not known, since a peer may hold any offset for it, and the barrier
    /// stays `Unknown` until a store or a delete of that key applies. Boot
    /// keeps such a file, so the hold lasts across restarts.
    ///
    /// The stranded key of a group that the installed catalog retires bounds
    /// nothing, since group ids are never reused and no store or delete of
    /// it follows. Its file stays on disk.
    #[must_use]
    pub fn committed_offset_barrier(&self) -> ConsumerBarrier {
        let consumers_stranded = self
            .consumer_offset_capacity_for(ConsumerKind::Consumer)
            .stranded_count()
            > 0;
        let groups_stranded = self
            .consumer_offset_capacity_for(ConsumerKind::ConsumerGroup)
            .any_stranded(|group_id| !self.consumer_group_retired(u64::from(group_id)));
        let lowest_loaded = self.min_committed_offset().map(|(offset, _, _)| offset);
        if consumers_stranded || groups_stranded {
            return ConsumerBarrier::Unknown { lowest_loaded };
        }
        lowest_loaded.map_or(ConsumerBarrier::None, ConsumerBarrier::At)
    }

    /// [`Self::committed_offset_barrier`] with the consumer offset stores
    /// that are staged and have not applied yet.
    ///
    /// At boot they are the stores the load replayed from the WAL past its
    /// checkpoint. They apply only once they commit after the load, while
    /// the offset files hold what the checkpoint flushed, so a committed
    /// store that rewound a consumer is not in them yet. On a primary they
    /// are the stores it prepared, which apply only after their commit and
    /// the write of their offset file. A staged store applies or fails, so
    /// it only lowers the barrier, and a staged delete may fail, so the
    /// offset it would remove still counts.
    #[must_use]
    pub fn staged_offset_barrier(&self) -> ConsumerBarrier {
        self.committed_offset_barrier().lowered_by(
            self.pending_consumer_offset_commits
                .values()
                .filter_map(PendingConsumerOffsetCommit::barrier_offset),
        )
    }

    /// Whether a staged consumer offset store counts in
    /// [`Self::staged_offset_barrier`]. It may not apply, since a view change
    /// can discard it, and a later store can move its consumer on.
    #[must_use]
    pub fn stages_consumer_offset_stores(&self) -> bool {
        self.pending_consumer_offset_commits
            .values()
            .any(|pending| pending.barrier_offset().is_some())
    }

    /// Time-expiry plus size-retention in one pass, for a partition that is not
    /// tiered and holds whole batches: remove the leading sealed
    /// segments that have expired or that push the partition's SEALED bytes
    /// past `max_bytes`. Capped per call by
    /// `SEGMENT_REMOVAL_BUDGET_PER_PASS`; the returned
    /// [`SegmentRemoval::budget_spent`] tells the caller whether the rest is
    /// still waiting.
    pub async fn clean_expired_segments(
        &mut self,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) -> SegmentRemoval {
        // A tiered partition's retention is one decision for the local and
        // the remote segments together, which the primary commits as a
        // truncation. A replica that expired segments by itself could drop
        // one that was never uploaded. The origin's manifests alone trim the
        // log of a partition that follows another cluster's. The primary of
        // a `geo_link` partition decides too, tiered or not, because the
        // peers that pull it hold its retention.
        if self.fatal.is_some() || self.retention_decided_elsewhere() {
            return SegmentRemoval::default();
        }
        // Its segments hold placed batches, whose size and age say nothing
        // of the messages they name. Those are in the long-term segments,
        // so what was trimmed there is all that goes here.
        if self.keeps_long_term_log() {
            return self.remove_trimmed_segments().await;
        }
        if self.pending_tiering().is_none() {
            let expired = leading_expired_end(self.log.segments(), now, message_expiry);
            let oversized = max_bytes
                .and_then(|max_bytes| leading_oversized_end(self.log.segments(), max_bytes));
            let through = expired.max(oversized);
            if through.is_some() {
                self.maintenance.retention.local = self.maintenance.retention.local.max(through);
            }
        }
        self.remove_segments_for_retention().await
    }

    /// What the retention policy of a tiered topic removes from this
    /// partition: the end offset of the last leading sealed segment that
    /// expired or that pushes the SEALED bytes past `max_bytes`, held at the
    /// consumer barrier as [`Self::remove_sealed_segments_up_to`] holds a
    /// removal. Segments whose `.log` already left the disk count like local
    /// ones, since the store still holds their bytes.
    ///
    /// Nothing is removed here. The caller commits the offset as a
    /// truncation, which is what removes the segments on every replica.
    ///
    /// `None` on a partition that neither keeps a chain nor serves a
    /// `geo_link` topic of this cluster, and on every replica but a
    /// primary that applied the view it started: a backup's segment list can
    /// trail the primary's, and one decision per partition is what keeps the
    /// replicas and the store on the same front.
    #[must_use]
    pub fn total_retention_end(
        &self,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) -> Option<u64> {
        self.total_retention_end_held(now, message_expiry, max_bytes, &[], LinkHoldCap::default())
            .and_then(|retention| retention.end)
    }

    /// [`Self::total_retention_end`], held also at the offset that each of
    /// the external groups `holders` stored here, but never past what the
    /// topic's limits widened by `cap` keep. An external group holds no
    /// retention otherwise. The peers that pull a `geo_link` topic keep their
    /// positions as such groups, so a peer that lags holds the messages it
    /// did not pull yet, and a peer that stays away holds them only up to
    /// the cap. A holder without a stored offset holds nothing.
    #[must_use]
    pub fn total_retention_end_held(
        &self,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
        holders: &[u32],
        cap: LinkHoldCap,
    ) -> Option<HeldRetention> {
        let consensus = &self.consensus;
        if !self.commits_retention()
            || !consensus.is_primary()
            || !consensus.is_normal()
            || consensus.is_transferring()
            || !consensus.applied_view_start()
        {
            return None;
        }
        let barrier = self.min_committed_offset().map(|(barrier, _, _)| barrier);
        Some(held_retention(
            self.log.segments(),
            now,
            message_expiry,
            max_bytes,
            barrier,
            &self.external_group_offsets(holders),
            cap,
        ))
    }

    /// The lowest offset that a removal from this partition keeps while
    /// `hold` holds it at the offsets its groups stored here. `None` when
    /// none of them stored one. Every replica judges it from its own copy,
    /// primary or not.
    #[must_use]
    pub fn link_kept_from(&self, hold: &LinkHold) -> Option<u64> {
        link_kept_from(
            self.log.segments(),
            hold.now,
            hold.message_expiry,
            hold.max_bytes,
            self.link_hold_offsets(hold),
            hold.cap,
        )
    }

    /// The offsets that the groups of `hold` stored here, one per group.
    fn link_hold_offsets<'a>(
        &'a self,
        hold: &'a LinkHold,
    ) -> impl Iterator<Item = Option<u64>> + 'a {
        hold.holders
            .iter()
            .map(|&group_id| self.external_group_offset(group_id))
    }

    /// The trim that the primary commits for a truncation through
    /// `watermark` that metadata committed: to the end of the last sealed
    /// segment that `hold` lets leave this copy, or below the first segment
    /// of a copy that removed its front already. `None` on any replica but a
    /// current primary, while an external group that `hold` does not know
    /// stored an offset, while a trim waits to commit, and when the committed
    /// trim reaches as far already.
    #[must_use]
    pub fn link_trim(&self, watermark: u64, hold: &LinkHold) -> Option<TrimLinkedSegments> {
        // Such a group can be the link group of a peer the hold lacks.
        if !self.state_machines_current() || self.stores_external_group_from(hold.group_ids_end) {
            return None;
        }
        let limit = match self.link_kept_from(hold) {
            None => watermark,
            // A peer that pulled nothing yet keeps every offset.
            Some(0) => return None,
            Some(kept_from) => (kept_from - 1).min(watermark),
        };
        let segments = self.log.segments();
        let up_to = match segments
            .iter()
            .take_while(|segment| segment.sealed && segment.end_offset <= limit)
            .last()
        {
            Some(segment) => segment.end_offset,
            // A primary that removed its front before any trim committed, as
            // an earlier build did, still lets a backup remove what it holds
            // of that front.
            None => limit.min(segments.first()?.start_offset.checked_sub(1)?),
        };
        if self.link_trim_point().is_some_and(|point| point >= up_to)
            || self.command_in_flight(TRIM_LINKED_SEGMENTS)
        {
            return None;
        }
        let holds = hold
            .holders
            .iter()
            .map(|&group_id| LinkTrimHold {
                group_id,
                offset: self.external_group_offset(group_id),
            })
            .collect();
        Some(TrimLinkedSegments { up_to, holds })
    }

    /// Whether the trim that the log committed trails the front that this
    /// copy removed, at or below `watermark`. A primary that removed its
    /// front before any trim committed, as an earlier build did, holds
    /// nothing at or below the watermark, yet a backup removes that front
    /// only once a trim reaches it.
    #[must_use]
    pub fn link_trim_trails(&self, watermark: u64) -> bool {
        let Some(removed_through) = self
            .log
            .segments()
            .first()
            .and_then(|segment| segment.start_offset.checked_sub(1))
        else {
            return false;
        };
        let owed = removed_through.min(watermark);
        self.link_trim_point().is_none_or(|point| point < owed)
    }

    /// Why the primary refuses a link trim: a hold it names is lower than
    /// when the trim was judged, or a store of one waits in the pipeline or
    /// the request queue. The log would then order a hold that the trim did
    /// not respect before it.
    pub(crate) fn link_trim_refusal(
        &self,
        command: MachineCommand<'_>,
    ) -> Option<(IggyError, &'static str)> {
        let Ok(trim) = TrimLinkedSegments::try_from(command.payload) else {
            return Some((IggyError::InvalidCommand, "malformed link trim"));
        };
        let named = |kind: ConsumerKind, consumer_id: u32| {
            kind == ConsumerKind::ExternalGroup
                && trim.holds.iter().any(|hold| hold.group_id == consumer_id)
        };
        let lower = trim.holds.iter().any(|hold| {
            match (hold.offset, self.external_group_offset(hold.group_id)) {
                (Some(judged), Some(stored)) => kept_from(stored) < kept_from(judged),
                (None, stored) => stored.is_some(),
                (Some(_), None) => false,
            }
        });
        let in_flight = self.consumer_offset_op_in_flight(named);
        (lower || in_flight).then_some((
            IggyError::TransientNotAccepted,
            "a hold that the link trim names moved lower or is in flight",
        ))
    }

    fn external_group_offsets(&self, group_ids: &[u32]) -> Vec<Option<u64>> {
        group_ids
            .iter()
            .map(|&group_id| self.external_group_offset(group_id))
            .collect()
    }

    /// What the retention policy of a topic that places its batches removes
    /// from this partition's long-term log: the end offset of the last
    /// leading long-term segment that expired or that pushes the bytes of
    /// the segments before the last one past `max_bytes`, held at the
    /// consumer barrier. The last segment is never named.
    ///
    /// Nothing is removed here. The caller commits the offset as a trim of
    /// the long-term log, and every replica follows the trim point with
    /// [`Self::remove_trimmed_segments`].
    ///
    /// `None` on a partition that does not place its batches, and on every
    /// replica but a primary that applied the view it started: one decision
    /// per partition keeps the log a function of its own commands.
    #[must_use]
    pub fn long_term_retention_end(
        &self,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) -> Option<u64> {
        if !self.keeps_long_term_log() || !self.state_machines_current() {
            return None;
        }
        retention_end(
            self.long_term_segments(),
            now,
            message_expiry,
            max_bytes,
            self.min_committed_offset().map(|(barrier, _, _)| barrier),
        )
    }

    /// Remove the sealed segments of placed batches that end at or below the
    /// trim point of the long-term log, on any replica. A segment that
    /// reaches past the trim point stays, as does every one between it and
    /// the long-term floor. The messages of the local copies removed before
    /// leave the partition's counts here, once the trim passes them.
    ///
    /// Capped per call as [`Self::remove_sealed_segments_up_to`] is.
    pub async fn remove_trimmed_segments(&mut self) -> SegmentRemoval {
        if !self.keeps_long_term_log() {
            return SegmentRemoval::default();
        }
        self.count_evicted_copies();
        let Some(trim_point) = self.long_term_trim_point() else {
            return SegmentRemoval::default();
        };
        self.settle_evicted_copies(trim_point);
        self.remove_sealed_segments_up_to(trim_point).await
    }

    /// Remove the leading sealed segments at or below the long-term floor
    /// that left `envelope`, on any replica: their messages stay readable
    /// from the long-term segments. Nothing above the floor leaves.
    ///
    /// Only the local copy leaves, so no consumer offset holds it, and the
    /// partition keeps counting its messages and bytes.
    ///
    /// Capped per call as [`Self::remove_sealed_segments_up_to`] is.
    pub async fn remove_local_segments(
        &mut self,
        now: IggyTimestamp,
        envelope: LocalEnvelope,
    ) -> SegmentRemoval {
        match self.local_retention_end(now, envelope) {
            Some(through) => self.remove_sealed_segments_up_to(through).await,
            None => self.remove_segments_for_retention().await,
        }
    }

    /// The end offset of the last segment [`Self::remove_local_segments`]
    /// removes: the run of leading sealed segments at or below the long-term
    /// floor, up to the last one that is older than the envelope's age or
    /// that leaves the sealed local bytes after it above the envelope's
    /// size.
    #[must_use]
    pub fn local_retention_end(&self, now: IggyTimestamp, envelope: LocalEnvelope) -> Option<u64> {
        if !self.keeps_long_term_log() {
            return None;
        }
        let floor = self.long_term_floor()?;
        let sealed = self.log.segments().split_last()?.1;
        let mut local: u64 = sealed
            .iter()
            .map(|segment| segment.size.as_bytes_u64())
            .sum();
        let mut through = None;
        for segment in sealed {
            let outside = segment.is_expired(now, envelope.age)
                || envelope.size.is_some_and(|size| local > size);
            if !segment.sealed || segment.end_offset > floor || !outside {
                break;
            }
            local -= segment.size.as_bytes_u64();
            through = Some(segment.end_offset);
        }
        through
    }

    /// Whether a segment roll is still queued or journaled.
    #[must_use]
    pub fn roll_segment_pending(&self) -> bool {
        let journal_pending = self.log.journal().inner.with_entries(|entries| {
            entries
                .iter()
                .any(|entry| peek_operation(entry) == Operation::RollSegment)
        });
        journal_pending
            || self.consensus.with_pipeline(|pipeline| {
                pipeline
                    .pending_requests()
                    .any(|entry| entry.message.header().operation == Operation::RollSegment)
                    || pipeline
                        .prepare_head()
                        .zip(pipeline.prepare_tail())
                        .is_some_and(|(head, tail)| {
                            (head.header.op..=tail.header.op).any(|op| {
                                pipeline.message_by_op(op).is_some_and(|entry| {
                                    entry.header.operation == Operation::RollSegment
                                })
                            })
                        })
            })
    }

    /// Whether the newest message of the active segment expired under
    /// `message_expiry` at `now`, so the segment must be sealed before
    /// retention can remove it.
    pub fn retention_roll_needed(&self, now: IggyTimestamp, message_expiry: IggyExpiry) -> bool {
        let Some(active) = self.log.segments().last() else {
            return false;
        };
        if active.size.as_bytes_u64() == 0 {
            return false;
        }
        let expires = matches!(
            message_expiry,
            IggyExpiry::ExpireDuration(duration)
                if active.max_timestamp != 0
                    && active.max_timestamp.saturating_add(duration.as_micros()) <= now.as_micros()
        );
        expires
    }

    /// Retire sealed segments through `up_to_offset` without passing the
    /// consumer barrier, except for local copies of the long-term log. A
    /// partition that places batches also stops at its long-term floor.
    ///
    /// A dispatched or busy partition stages work and returns no counts.
    /// Otherwise this finishes up to `SEGMENT_REMOVAL_BUDGET_PER_PASS`
    /// cleanups inline, including a previously retired segment's retry.
    /// Counts change after the log and its sidecars are removed and their
    /// directory changes are durable, even when the log retires first.
    pub async fn remove_sealed_segments_up_to(&mut self, up_to_offset: u64) -> SegmentRemoval {
        self.remove_segments_up_to(up_to_offset, None).await
    }

    /// [`Self::remove_sealed_segments_up_to`] on a partition whose topic the
    /// peers hold: no segment leaves past what `hold` keeps, judged from the
    /// offsets stored when it would leave. A removal queued before stops
    /// there too.
    pub async fn remove_held_segments_up_to(
        &mut self,
        up_to_offset: u64,
        hold: LinkHold,
    ) -> SegmentRemoval {
        self.remove_segments_up_to(up_to_offset, Some(hold)).await
    }

    /// Enforce a committed truncation through `up_to_offset`. Without a
    /// `hold` this is [`Self::remove_sealed_segments_up_to`]. With one,
    /// nothing leaves past the trim that the partition's log committed, and
    /// nothing at all before its first trim.
    pub async fn remove_truncated_segments(
        &mut self,
        up_to_offset: u64,
        hold: Option<&LinkHold>,
    ) -> SegmentRemoval {
        match (hold, self.link_trim_point()) {
            (Some(hold), Some(trim_point)) => {
                self.remove_held_segments_up_to(up_to_offset.min(trim_point), hold.clone())
                    .await
            }
            (Some(_), None) => {
                self.cancel_queued_retention();
                SegmentRemoval::default()
            }
            (None, _) => self.remove_sealed_segments_up_to(up_to_offset).await,
        }
    }

    /// Drop the removal that waits for the I/O lane, so that it cannot run
    /// without the hold of a peer that stored a position since it was
    /// queued. For a partition whose topic the peers hold before its log
    /// commits a trim, which nothing leaves until then.
    pub fn cancel_queued_retention(&mut self) {
        self.maintenance.clear_retention();
        self.maintenance.release_if_idle();
    }

    async fn remove_segments_up_to(
        &mut self,
        up_to_offset: u64,
        hold: Option<LinkHold>,
    ) -> SegmentRemoval {
        // Its segments leave when a manifest of the origin trims them.
        if self.peer_log.is_some() {
            return SegmentRemoval::default();
        }
        // A placed batch above the long-term floor is the only record of
        // where its messages sit in the object store. Removing it would lose
        // them for the rewrite, and so for every other cluster, whoever
        // asked: retention, or a client that deletes segments.
        let up_to_offset = if self.keeps_long_term_log() {
            self.count_evicted_copies();
            match self.long_term_floor() {
                Some(floor) => up_to_offset.min(floor),
                None => return SegmentRemoval::default(),
            }
        } else {
            up_to_offset
        };
        if self.fatal.is_some() {
            return SegmentRemoval::default();
        }
        // A held removal reaches no further than the trim point it was
        // given, which a removal queued before without a hold can pass.
        if let Some(hold) = hold {
            self.maintenance.retention = RetentionCutoffs::default();
            let capped_end = hold.cap.capped_end(
                self.log.segments(),
                hold.now,
                hold.message_expiry,
                hold.max_bytes,
                None,
            );
            self.maintenance.retention_hold = Some(QueuedHold { hold, capped_end });
        }
        self.maintenance.retention.committed =
            self.maintenance.retention.committed.max(Some(up_to_offset));
        self.remove_segments_for_retention().await
    }

    async fn remove_segments_for_retention(&mut self) -> SegmentRemoval {
        let through = self.retention_through();
        if self.fatal.is_some()
            || (through.is_none()
                && self.maintenance.removing.is_none()
                && self.maintenance.removing_sidecars.is_empty())
        {
            return SegmentRemoval::default();
        }
        if self.has_io_dispatcher() || self.history_is_busy() {
            if self.retention_lane_pending() {
                self.notify_io();
            }
            return SegmentRemoval::default();
        }
        // The caller paces inline log retries. An independent sidecar can
        // use one turn when due, even if the log cannot advance.
        let mut removal = SegmentRemoval::default();
        let mut sidecar_turn = true;
        let mut log_blocked = false;
        let mut stopped = false;
        for _ in 0..SEGMENT_REMOVAL_BUDGET_PER_PASS {
            if self.io_active.is_retiring() {
                break;
            }
            if !self.inline_retention_io_pending() {
                let (job, kind) = if sidecar_turn
                    && self.retention_sidecars_due()
                    && let Some(job) = self.capture_retention_sidecars()
                {
                    (job, InlineRetentionKind::Sidecars)
                } else {
                    if log_blocked
                        || (self.maintenance.removing.is_none()
                            && !through.is_some_and(|through| self.retention_is_ready(through)))
                    {
                        stopped = true;
                        break;
                    }
                    let invalidates_transfer =
                        self.retention_io_continuation() == PartitionIoContinuation::Retention;
                    let Some(job) = self.capture_segment_removal() else {
                        stopped = true;
                        break;
                    };
                    (
                        job,
                        InlineRetentionKind::Log {
                            invalidates_transfer,
                        },
                    )
                };
                self.start_inline_retention_io(job, kind);
            }
            let sidecar_retry = self.io_active.inline_kind()
                == Some(InlineIoKind::Retention(InlineRetentionKind::Sidecars));
            sidecar_turn &= !sidecar_retry;
            match self.settle_inline_retention_io().await {
                Ok(Some(cleanup)) => {
                    removal.segments += cleanup.segments;
                    removal.messages += cleanup.messages;
                    removal.invalidates_transfer |= cleanup.invalidates_transfer;
                    if !sidecar_retry {
                        log_blocked = self.maintenance.removing.is_some();
                    }
                }
                Ok(None) if !sidecar_retry && self.maintenance.retention.through().is_none() => {
                    break;
                }
                Ok(None) => {}
                Err(_) => {
                    // A failed trim still retired the live front in memory.
                    removal.invalidates_transfer = true;
                    break;
                }
            }
        }
        // A stop clears the hold that stopped it, so asking again would
        // pass the segment that it keeps.
        removal.budget_spent = !stopped
            && self.maintenance.retention.through().is_some()
            && self.maintenance.removing.is_none()
            && through.is_some_and(|through| self.retention_is_ready(through));
        // A full cleanup queue or a pending chain open defers this pass.
        // Keep the committed watermark and its hold so the lane can honor
        // them afterwards.
        if self.has_sidecar_retry_room() && !self.chain_open_due() {
            self.maintenance.clear_retention();
        }
        self.maintenance.release_if_idle();
        removal
    }

    /// A failed unlink blocks later retirements only until its log is gone
    /// or the bounded sidecar backlog is full.
    pub(super) fn retention_lane_pending(&self) -> bool {
        self.retention_log_pending() || self.retention_sidecars_due()
    }

    fn retention_log_pending(&self) -> bool {
        self.maintenance.removing.as_ref().map_or_else(
            || self.maintenance.retention.through().is_some() && self.has_sidecar_retry_room(),
            |removal| {
                !self.is_shutting_down() && self.consensus.tick_clock().now() >= removal.retry_at
            },
        )
    }

    fn has_sidecar_retry_room(&self) -> bool {
        self.maintenance.removing_sidecars.len() < RETENTION_SIDECAR_RETRIES_MAX
    }

    fn retention_sidecars_due(&self) -> bool {
        self.maintenance
            .removing_sidecars
            .front()
            .is_some_and(|cleanup| {
                !self.is_shutting_down() && self.consensus.tick_clock().now() >= cleanup.retry_at
            })
    }

    pub(super) fn retention_retry_deadline(&self) -> Option<u64> {
        self.maintenance
            .removing
            .as_ref()
            .map(|removal| removal.retry_at)
            .into_iter()
            .chain(
                self.maintenance
                    .removing_sidecars
                    .front()
                    .map(|cleanup| cleanup.retry_at),
            )
            .min()
    }

    #[cfg(all(test, unix))]
    pub(crate) fn pending_retention_start(&self) -> Option<u64> {
        self.maintenance
            .removing
            .as_ref()
            .map(|removal| removal.segment.start_offset())
    }

    pub(super) fn ready_retention_continuation(&mut self) -> Option<PartitionIoContinuation> {
        let log_ready = self.retention_log_pending()
            && (self.maintenance.removing.is_some()
                || self
                    .retention_through()
                    .is_some_and(|through| self.retention_is_ready(through)));
        // A lane may not get another slot until both deadlines have passed.
        // Alternate when both are ready, including retries that fail again.
        if self.retention_sidecars_due() && (!log_ready || self.maintenance.sidecar_schedule.next) {
            return Some(PartitionIoContinuation::RetentionSidecars);
        }
        log_ready.then(|| self.retention_io_continuation())
    }

    fn retention_is_ready(&mut self, through: u64) -> bool {
        if (self.fatal().is_some() && self.uses_local_expiry())
            || self.migration_seal().is_some()
            || self.log.segments().len() < 2
        {
            self.maintenance.clear_retention();
            return false;
        }
        if self.chain_open_due() || !self.has_sidecar_retry_room() {
            return false;
        }
        let segment = &self.log.segments()[0];
        if !segment.sealed || segment.end_offset > through {
            self.maintenance.clear_retention();
            return false;
        }
        // A consumer behind a local copy reads it from the long-term log.
        if !self.holds_a_local_copy(segment)
            && let Some((barrier, kind, consumer_id)) = self.min_committed_offset()
            && segment.end_offset > barrier
        {
            warn!(target: "partitions::iggy_partition", namespace_raw = self.namespace().inner(), start_offset = segment.start_offset, end_offset = segment.end_offset, barrier, %kind, consumer_id, "segment retained: blocked by committed consumer offset");
            self.maintenance.clear_retention();
            return false;
        }
        if self.link_holds_front() {
            self.maintenance.clear_retention();
            return false;
        }
        if self.persistence_checkpoint_pending()
            || (self.uses_local_expiry() && self.maintenance.checkpoint.is_some())
        {
            return false;
        }
        if let Some(persistence) = &self.persistence
            && let Some(checkpoint) = persistence.segment_checkpoint()
            && segment.end_offset >= checkpoint.next_offset
        {
            persistence.request_checkpoint();
            return false;
        }
        true
    }

    /// The cutoff of the queued removal, below what its hold keeps now. A
    /// removal queued before a peer stored its position reaches past it. One
    /// that may reach nothing still goes to the check of each segment.
    fn retention_through(&self) -> Option<u64> {
        self.maintenance.retention.through().map(|through| {
            self.link_kept_from_queued().map_or(through, |kept_from| {
                through.min(kept_from.saturating_sub(1))
            })
        })
    }

    /// The lowest offset that the hold of the queued removal keeps now,
    /// `None` for no hold.
    fn link_kept_from_queued(&self) -> Option<u64> {
        let queued = self.maintenance.retention_hold.as_ref()?;
        let lowest = lowest_kept(self.link_hold_offsets(&queued.hold))?;
        Some(capped_kept_from(lowest, queued.capped_end))
    }

    /// Whether the hold of the queued removal keeps the oldest segment. A
    /// peer reads a local copy from the long-term log, so it holds none.
    fn link_holds_front(&self) -> bool {
        let Some(segment) = self.log.segments().first() else {
            return false;
        };
        let Some(queued) = self.maintenance.retention_hold.as_ref() else {
            return false;
        };
        // A later pass names a group newer than the hold, and until then
        // the group holds everything.
        let kept_from = if self.stores_external_group_from(queued.hold.group_ids_end) {
            None
        } else {
            let Some(lowest) = lowest_kept(self.link_hold_offsets(&queued.hold)) else {
                return false;
            };
            // The cap only lets a removal past the lowest hold, so a segment
            // that ends below what it keeps is never held.
            if segment.end_offset < lowest {
                return false;
            }
            Some(capped_kept_from(lowest, queued.capped_end))
        };
        let held = kept_from.is_none_or(|kept_from| segment.end_offset >= kept_from)
            && !self.holds_a_local_copy(segment);
        if held {
            // Debug, not warn: the same truncation comes back while the
            // hold stands.
            debug!(
                target: "partitions::iggy_partition",
                namespace_raw = self.namespace().inner(),
                start_offset = segment.start_offset,
                end_offset = segment.end_offset,
                ?kept_from,
                "segment retained: held by the position of a geo_link peer"
            );
        }
        held
    }

    pub(super) fn retention_io_continuation(&self) -> PartitionIoContinuation {
        match &self.maintenance.removing {
            Some(removal)
                if removal.trim.is_none()
                    && matches!(removal.segment, RemovingSegment::Retired(_)) =>
            {
                PartitionIoContinuation::RetentionCleanup
            }
            _ => PartitionIoContinuation::Retention,
        }
    }

    pub(super) fn capture_retention_io(
        &mut self,
        continuation: PartitionIoContinuation,
    ) -> Option<PartitionIoJob<SB>> {
        let sidecars = continuation == PartitionIoContinuation::RetentionSidecars;
        let job = if sidecars {
            self.retention_sidecars_due()
                .then(|| self.capture_retention_sidecars())
                .flatten()
        } else {
            (continuation == self.retention_io_continuation())
                .then(|| self.capture_segment_removal())
                .flatten()
        };
        if job.is_some() {
            self.maintenance.sidecar_schedule.next = !sidecars;
            if sidecars {
                self.maintenance.sidecar_schedule.yielding = true;
            }
        }
        job.map(|job| PartitionIoJob::Retention(Box::new(job)))
    }

    fn capture_retention_sidecars(&self) -> Option<RetentionIoJob> {
        let cleanup = self.maintenance.removing_sidecars.front()?;
        let (paths, index_publication) = match cleanup.target {
            SidecarCleanupTarget::Replaced(start) => {
                let name_is_owned = self
                    .log
                    .segments()
                    .binary_search_by_key(&start, |segment| segment.start_offset)
                    .is_ok()
                    || self
                        .maintenance
                        .removing
                        .as_ref()
                        .is_some_and(|removal| removal.segment.start_offset() == start);
                if name_is_owned {
                    // The replacement owns this name. Consume the old retry
                    // without submitting an unlink.
                    (Arc::new([None, None, None]), None)
                } else {
                    (
                        Arc::clone(&cleanup.paths),
                        self.index_fetches.publishing_index(start),
                    )
                }
            }
            SidecarCleanupTarget::Retired(_) => (Arc::clone(&cleanup.paths), None),
        };
        Some(RetentionIoJob {
            namespace: self.namespace(),
            paths,
            trim: None,
            expiry: None,
            retained_front: None,
            index_publication,
        })
    }

    pub(super) fn capture_segment_removal(&mut self) -> Option<RetentionIoJob> {
        if self.fatal.is_some() {
            return None;
        }
        if let Some(removal) = &self.maintenance.removing {
            if let RemovingSegment::LocalExpiry(expiry) = &removal.segment
                && !self.owns_expiring_front(expiry)
            {
                self.maintenance.removing = None;
                self.maintenance.clear_retention();
                self.fence_flush_failure();
                return None;
            }
            // Cancellation may leave the trim unaccepted. Rewriting its
            // record at the same chain position is safe even if it reached disk.
            let trim = removal
                .trim
                .and_then(|trim_point| self.segment_chain.as_ref()?.trim(trim_point));
            return Some(RetentionIoJob {
                namespace: self.namespace(),
                paths: Arc::clone(&removal.paths),
                trim,
                expiry: match &removal.segment {
                    RemovingSegment::LocalExpiry(expiry) => Some(expiry.clone()),
                    RemovingSegment::Retired(_) => None,
                },
                retained_front: removal.retained_front.clone(),
                index_publication: self
                    .index_fetches
                    .publishing_index(removal.segment.start_offset()),
            });
        }
        // The hold can move between the plan and its capture.
        if self.migration_seal().is_some() || self.link_holds_front() {
            self.maintenance.clear_retention();
            return None;
        }
        if self.chain_open_due() || !self.has_sidecar_retry_room() {
            return None;
        }
        let [segment, next, ..] = self.log.segments().as_slice() else {
            return None;
        };
        let (messages, indexes) = self.log.storages().first()?.segment_and_index_paths();
        let indexes = indexes.or_else(|| {
            let dir = self.partition_dir.as_deref()?;
            (segment.location == SegmentLocation::Remote)
                .then(|| format!("{dir}/{:0>20}.index", segment.start_offset))
        });
        let anchor = self.anchor_cleanup_path(segment.start_offset);
        // Boot refuses a front above the trim point, and keeps no record at or
        // below it, so the trim point must cover the segment before it goes.
        // It runs up to the next segment: the anchor that certifies a gap
        // between the two names the segment leaving now, so past this removal
        // only the trim point vouches for the new front.
        let trim_point = next.start_offset.saturating_sub(1).max(segment.end_offset);
        let trim = self
            .segment_chain
            .as_ref()
            .and_then(|chain| chain.trim(trim_point));
        let expiry = if self.uses_local_expiry()
            && segment.size.as_bytes_u64() > 0
            && segment.end_offset < self.offset_frontier()
        {
            Some(crate::io::ExpiringSegment {
                directory: self.partition_dir()?,
                cleanup: None,
                size: segment.size.as_bytes_u64(),
                range: LocalExpiry {
                    group: self.namespace().inner(),
                    incarnation: self.created_revision(),
                    start: segment.start_offset,
                    through: segment.end_offset,
                },
            })
        } else {
            None
        };
        let retained_front = self.next_retained_front(segment, next.start_offset);
        let removing = if let Some(expiry) = &expiry {
            RemovingSegment::LocalExpiry(expiry.clone())
        } else {
            let (retired, _) = self.log.retire_front()?;
            self.forget_retired_segment(&retired);
            RemovingSegment::Retired(retired)
        };
        let index_publication = self.index_fetches.publishing_index(removing.start_offset());
        let paths = Arc::new([messages, indexes, anchor]);
        self.maintenance.removing = Some(PendingSegmentRemoval {
            segment: removing,
            paths: Arc::clone(&paths),
            trim: trim.as_ref().map(|_| trim_point),
            retained_front: retained_front.clone(),
            retry_at: 0,
        });
        self.clear_state_transfer_offer_cache();
        Some(RetentionIoJob {
            namespace: self.namespace(),
            paths,
            trim,
            expiry,
            retained_front,
            index_publication,
        })
    }

    pub(crate) fn local_expiry_pending(&self) -> bool {
        self.maintenance
            .removing
            .as_ref()
            .is_some_and(|removal| matches!(removal.segment, RemovingSegment::LocalExpiry(_)))
    }

    // Admission used the mode at capture. An accepted cleanup belongs to this
    // incarnation and sealed front even if the topic's settings have changed.
    fn owns_expiring_front(&self, expiry: &crate::io::ExpiringSegment) -> bool {
        self.partition_dir.as_deref() == Some(expiry.directory.as_str())
            && expiry.range.group == self.namespace().inner()
            && expiry.range.incarnation == self.created_revision()
            && expiry.range.through < self.offset_frontier()
            && self.log.segments().first().is_some_and(|front| {
                front.sealed
                    && front.start_offset == expiry.range.start
                    && front.end_offset == expiry.range.through
                    && front.size.as_bytes_u64() == expiry.size
            })
    }

    pub(super) fn retention_trim_pending(&self) -> bool {
        self.maintenance
            .removing
            .as_ref()
            .is_some_and(|removal| removal.trim.is_some())
    }

    /// Inclusive offsets still backed by the retired local log until its trim is accepted.
    pub(crate) fn untrimmed_local_segment_range(&self) -> Option<(u64, u64)> {
        let removal = self.maintenance.removing.as_ref()?;
        let RemovingSegment::Retired(segment) = &removal.segment else {
            return None;
        };
        (removal.trim.is_some()
            && segment.location != SegmentLocation::Remote
            && segment.size.as_bytes_u64() != 0)
            .then_some((segment.start_offset, segment.end_offset))
    }

    /// Cancellation can leave a durable trim at the chain's next write
    /// position. Accept it before another inline writer can overwrite it.
    pub(super) async fn settle_retention_trim(&mut self) -> Result<(), IggyError> {
        // An inline cleanup can still own a name after its caller is
        // cancelled. Await it before a writer can plant a new segment.
        let _: Option<SegmentRemoval> = self.settle_inline_retention_io().await?;
        if self.io_active.is_retiring() {
            return Err(IggyError::TransientNotAccepted);
        }
        if self.retention_trim_pending() {
            let job = self
                .capture_segment_removal()
                .ok_or(IggyError::CannotDeleteFile)?;
            self.start_inline_retention_io(
                job,
                InlineRetentionKind::Log {
                    invalidates_transfer: true,
                },
            );
            let _: Option<SegmentRemoval> = self.settle_inline_retention_io().await?;
            if self.io_active.is_retiring() {
                return Err(IggyError::TransientNotAccepted);
            }
        }
        Ok(())
    }

    pub(crate) fn inline_retention_io_pending(&self) -> bool {
        matches!(
            self.io_active.inline_kind(),
            Some(InlineIoKind::Retention(_))
        )
    }

    fn start_inline_retention_io(&self, job: RetentionIoJob, kind: InlineRetentionKind) {
        let storage = self.storage();
        self.io_active.start_inline(
            InlineIoKind::Retention(kind),
            Box::pin(async move { PartitionIoResult::Retention(job.execute(&storage).await) }),
        );
    }

    pub(crate) async fn settle_inline_retention_io(
        &mut self,
    ) -> Result<Option<SegmentRemoval>, IggyError> {
        let Some(InlineIoKind::Retention(kind)) = self.io_active.inline_kind() else {
            return Ok(None);
        };
        let Some(result) = self.io_active.settle_inline().await else {
            return Ok(None);
        };
        if self.io_active.is_retiring() {
            return Ok(None);
        }
        let PartitionIoResult::Retention(result) = result else {
            unreachable!("a retention job returns its trim and cleanup result");
        };
        let retryable_expiry = matches!(kind, InlineRetentionKind::Log { .. })
            && matches!(result, RetentionIoResult::ExpiryFailed(_));
        let outcome = match kind {
            InlineRetentionKind::Log {
                invalidates_transfer,
            } => self.accept_segment_removal(result).map(|messages| {
                Some(SegmentRemoval {
                    segments: u64::from(messages.is_some()),
                    messages: messages.unwrap_or_default(),
                    invalidates_transfer,
                    budget_spent: false,
                })
            }),
            InlineRetentionKind::Sidecars => {
                self.accept_retention_sidecars(&result).map(|messages| {
                    messages.map(|messages| SegmentRemoval {
                        segments: 1,
                        messages,
                        ..SegmentRemoval::default()
                    })
                })
            }
        };
        self.maintenance.release_if_idle();
        // The marker failed before unlink. A cancelled cleaner must not fail
        // an unrelated commit that only awaits ownership of the segment name.
        if retryable_expiry && self.fatal().is_none() {
            return Ok(None);
        }
        outcome
    }

    pub(super) fn accept_segment_removal(
        &mut self,
        result: RetentionIoResult,
    ) -> Result<Option<u64>, IggyError> {
        match result {
            RetentionIoResult::TrimFailed => {
                // The live front is already retired but boot cannot trust the
                // trim. This is not a retryable unlink of an already trimmed file.
                self.fence_flush_failure();
                return Err(IggyError::CannotWriteToFile);
            }
            RetentionIoResult::ExpiryFailed(error) => {
                // No unlink was submitted. The failed policy request has no
                // claim on a committed truncation waiting for the chain open.
                self.maintenance.removing = None;
                if self.chain_open_due() {
                    self.discard_local_retention_cutoff();
                } else {
                    self.maintenance.clear_retention();
                }
                return Err(error);
            }
            RetentionIoResult::ExpiryRemovalFailed(error) => {
                self.maintenance.clear_retention();
                self.maintenance.removing = None;
                self.fence_flush_failure();
                return Err(error);
            }
            RetentionIoResult::ExpiryCleanupPending(..)
            | RetentionIoResult::LogPending
            | RetentionIoResult::SidecarsPending
            | RetentionIoResult::Cleaned => {}
        }
        let recorded_trim = self.chain_trim_point();
        let mut removal = self
            .maintenance
            .removing
            .take()
            .ok_or(IggyError::CannotDeleteFile)?;
        if let RemovingSegment::LocalExpiry(expiry) = &removal.segment
            && !self.owns_expiring_front(expiry)
        {
            self.fence_flush_failure();
            return Err(IggyError::CannotDeleteFile);
        }
        if let (Some(trim_point), Some(chain)) = (removal.trim.take(), self.segment_chain.as_mut())
            && recorded_trim.is_none_or(|recorded| recorded < trim_point)
        {
            let _: Vec<u64> =
                chain.note_appended(&crate::segment_chain::ChainRecord::TrimPoint(trim_point));
        }
        let retry_at = self
            .consensus
            .tick_clock()
            .now()
            .saturating_add(RETENTION_RETRY_TICKS);
        // Ordinary retention already retired the front. Expiry keeps it live until acceptance.
        if let RemovingSegment::Retired(segment) = &removal.segment
            && removal.retry_at == 0
            && !self.holds_a_local_copy(segment)
        {
            self.retire_segment_objects(
                segment.start_offset,
                segment.end_offset,
                IggyTimestamp::now(),
            );
        }
        if let RetentionIoResult::ExpiryCleanupPending(proof, cleanup) = result {
            let RemovingSegment::LocalExpiry(expiry) = &mut removal.segment else {
                self.fence_flush_failure();
                return Err(IggyError::CannotDeleteFile);
            };
            expiry.cleanup = Some((proof, cleanup));
        } else if !matches!(result, RetentionIoResult::LogPending) {
            return self.finish_segment_removal(removal, &result, retry_at);
        }
        removal.retry_at = retry_at;
        self.maintenance.removing = Some(removal);
        Ok(None)
    }

    fn finish_segment_removal(
        &mut self,
        removal: PendingSegmentRemoval,
        result: &RetentionIoResult,
        retry_at: u64,
    ) -> Result<Option<u64>, IggyError> {
        let segment = match removal.segment {
            RemovingSegment::Retired(segment) => segment,
            RemovingSegment::LocalExpiry(_) => {
                if !matches!(result, RetentionIoResult::Cleaned) {
                    self.fence_flush_failure();
                    return Err(IggyError::CannotDeleteFile);
                }
                let (segment, _) = self.log.retire_front().ok_or(IggyError::CannotDeleteFile)?;
                self.forget_retired_segment(&segment);
                self.clear_state_transfer_offer_cache();
                if !self.holds_a_local_copy(&segment) {
                    self.retire_segment_objects(
                        segment.start_offset,
                        segment.end_offset,
                        IggyTimestamp::now(),
                    );
                }
                segment
            }
        };
        if matches!(result, RetentionIoResult::SidecarsPending) {
            let mut paths = removal.paths;
            if paths[0].is_some() {
                Arc::make_mut(&mut paths)[0] = None;
            }
            self.queue_sidecar_cleanup(PendingSidecarCleanup {
                target: SidecarCleanupTarget::Retired(segment),
                paths,
                retry_at,
            });
            return Ok(None);
        }
        Ok(Some(self.settle_retention_cleanup(&segment)))
    }

    fn forget_retired_segment(&self, segment: &Segment) {
        self.log
            .journal()
            .inner
            .forget_segment(segment.start_offset);
        self.index_fetches.retire_through(segment.end_offset);
        let _: Option<crate::state_transfer::SegmentChecksumMemo> = self
            .segment_checksum_cache
            .borrow_mut()
            .remove(&segment.start_offset);
    }

    fn queue_sidecar_cleanup(&mut self, cleanup: PendingSidecarCleanup) {
        debug_assert!(self.has_sidecar_retry_room());
        self.maintenance.removing_sidecars.push_back(cleanup);
    }

    fn settle_retention_cleanup(&mut self, segment: &Segment) -> u64 {
        if self.holds_a_local_copy(segment) {
            self.evict_local_copy(segment);
            return 0;
        }
        let (messages, shortfall) = settle_cleaned_segment(&self.stats, segment);
        shortfall.report(
            self.namespace(),
            Some((segment.start_offset, segment.end_offset)),
        );
        messages
    }

    pub(super) fn accept_retention_sidecars(
        &mut self,
        result: &RetentionIoResult,
    ) -> Result<Option<u64>, IggyError> {
        let retry = match result {
            RetentionIoResult::SidecarsPending => true,
            RetentionIoResult::Cleaned => false,
            RetentionIoResult::LogPending
            | RetentionIoResult::TrimFailed
            | RetentionIoResult::ExpiryFailed(_)
            | RetentionIoResult::ExpiryCleanupPending(..)
            | RetentionIoResult::ExpiryRemovalFailed(_) => {
                return Err(IggyError::CannotDeleteFile);
            }
        };
        let mut cleanup = self
            .maintenance
            .removing_sidecars
            .pop_front()
            .ok_or(IggyError::CannotDeleteFile)?;
        if retry {
            cleanup.retry_at = self
                .consensus
                .tick_clock()
                .now()
                .saturating_add(RETENTION_RETRY_TICKS);
            self.queue_sidecar_cleanup(cleanup);
            return Ok(None);
        }
        match cleanup.target {
            SidecarCleanupTarget::Retired(segment) => {
                Ok(Some(self.settle_retention_cleanup(&segment)))
            }
            SidecarCleanupTarget::Replaced(_) => Ok(None),
        }
    }

    /// The destructive install must unlink outstanding logs before swapping
    /// files. It sweeps sidecars too, but disjoint names can survive a failed
    /// unlink. Retain those retries without carrying old segment counts over.
    pub(crate) fn take_over_retention_cleanup(&mut self) {
        debug_assert!(!self.inline_retention_io_pending());
        if let Some(removal) = self.maintenance.removing.take() {
            let start = removal.segment.start_offset();
            let mut paths = removal.paths;
            let keep_sidecars = match removal.segment {
                RemovingSegment::Retired(_) => {
                    if let Some(log) = paths[0].as_deref() {
                        self.maintenance.install_removals.push_back(Arc::from(log));
                    }
                    true
                }
                // The install takes the log with its other live segments. Keep
                // outstanding sidecars in its sweep until it accepts the unlinks.
                RemovingSegment::LocalExpiry(expiry) => {
                    match expiry.cleanup.map(|(_, phase)| phase) {
                        Some(
                            ExpiryCleanup::Marker(_) | ExpiryCleanup::Log(_) | ExpiryCleanup::Index,
                        ) => true,
                        Some(ExpiryCleanup::Anchor) => {
                            Arc::make_mut(&mut paths)[1] = None;
                            true
                        }
                        Some(ExpiryCleanup::Directory) | None => false,
                    }
                }
            };
            if keep_sidecars && paths[1..].iter().any(Option::is_some) {
                Arc::make_mut(&mut paths)[0] = None;
                self.queue_sidecar_cleanup(PendingSidecarCleanup {
                    target: SidecarCleanupTarget::Replaced(start),
                    paths,
                    retry_at: removal.retry_at,
                });
            }
        }
        if let Some(pending) = self.maintenance.0.as_deref_mut() {
            for cleanup in &mut pending.removing_sidecars {
                if let SidecarCleanupTarget::Retired(segment) = &cleanup.target {
                    cleanup.target = SidecarCleanupTarget::Replaced(segment.start_offset);
                }
            }
        }
    }

    pub(crate) const fn install_sidecar_sweep_charge() -> usize {
        RETENTION_SIDECAR_RETRIES_MAX * size_of::<(u64, bool)>()
    }

    pub(crate) fn install_sidecar_sweep(&self) -> InstallSidecarSweep {
        InstallSidecarSweep::new(
            self.maintenance
                .removing_sidecars
                .iter()
                .filter_map(|cleanup| match cleanup.target {
                    SidecarCleanupTarget::Retired(_) => None,
                    SidecarCleanupTarget::Replaced(start) => Some(start),
                }),
        )
    }

    pub(crate) fn accept_install_sidecar_sweep(&mut self, swept: &InstallSidecarSweep) {
        let Some(pending) = self.maintenance.0.as_deref_mut() else {
            return;
        };
        pending
            .removing_sidecars
            .retain(|cleanup| match cleanup.target {
                SidecarCleanupTarget::Retired(_) => true,
                SidecarCleanupTarget::Replaced(start) => swept.needs_retry(start),
            });
    }

    pub(crate) fn has_install_removals(&self) -> bool {
        !self.maintenance.install_removals.is_empty()
    }

    pub(crate) fn capture_install_log_removal(&mut self) -> Result<Option<Arc<str>>, IggyError> {
        if self.maintenance.install_removals.is_empty() && !self.queue_live_install_removal() {
            return Err(IggyError::CannotDeleteFile);
        }
        Ok(self.maintenance.install_removals.front().cloned())
    }

    pub(crate) fn queue_live_install_removal(&mut self) -> bool {
        let Some((_, storage)) = self.log.retire_front() else {
            return false;
        };
        // Keep the old log until its unlink is accepted. Sidecars belong to
        // the sweep, which runs before the install can reuse their names.
        if let Some(reader) = storage.messages_reader {
            self.maintenance
                .install_removals
                .push_back(Arc::from(reader.path()));
        }
        true
    }

    pub(crate) fn accept_install_log_unlink(&mut self) {
        let _: Option<_> = self.maintenance.install_removals.pop_front();
        self.maintenance.release_if_idle();
    }

    pub(crate) fn clear_install_removals(&mut self) {
        self.maintenance.install_removals.clear();
        self.maintenance.release_if_idle();
    }

    /// Whether `segment` is only a local copy of messages the long-term log
    /// keeps: it ends at or below the floor and past the trim point. A trim
    /// is the only deletion of such a partition's messages.
    fn holds_a_local_copy(&self, segment: &Segment) -> bool {
        self.keeps_long_term_log()
            && self
                .long_term_floor()
                .is_some_and(|floor| segment.end_offset <= floor)
            && self
                .long_term_trim_point()
                .is_none_or(|trim_point| segment.end_offset > trim_point)
    }

    /// Note that the local copy `segment` left the disk. It leaves the
    /// segment count, and its messages and bytes stay counted until
    /// [`Self::settle_evicted_copies`].
    fn evict_local_copy(&mut self, segment: &Segment) {
        let shortfall = CleanupShortfall {
            segments: self.stats.decrement_segments_count(1),
            ..CleanupShortfall::default()
        };
        shortfall.report(
            self.namespace(),
            Some((segment.start_offset, segment.end_offset)),
        );
        let copies = self.evicted_copies.get_or_insert_with(Box::default);
        // A cleanup retry can finish after a later copy. The trim walks this
        // queue from the oldest offset.
        let copy = EvictedCopy {
            end_offset: segment.end_offset,
            messages: segment.end_offset - segment.start_offset + 1,
            bytes: segment.size.as_bytes_u64(),
        };
        if copies
            .0
            .back()
            .is_none_or(|last| last.end_offset < copy.end_offset)
        {
            copies.0.push_back(copy);
        } else {
            let position = copies
                .0
                .partition_point(|existing| existing.end_offset < copy.end_offset);
            copies.0.insert(position, copy);
        }
    }

    /// Take the messages and bytes of the local copies that end at or below
    /// `trim_point` out of the partition's counts.
    fn settle_evicted_copies(&mut self, trim_point: u64) {
        while let Some(copy) = self
            .evicted_copies
            .as_mut()
            .and_then(|copies| copies.0.pop_front_if(|copy| copy.end_offset <= trim_point))
        {
            let shortfall = CleanupShortfall {
                size_bytes: self.stats.decrement_size_bytes(copy.bytes),
                messages: self.stats.decrement_messages_count(copy.messages),
                ..CleanupShortfall::default()
            };
            shortfall.report(self.namespace(), None);
        }
    }

    /// Count the offsets between the trim point and the first local segment,
    /// once after a boot or an install: their local copies left before, and
    /// the counts started from the segments on disk. Their bytes are the
    /// long-term segments' share of them.
    fn count_evicted_copies(&mut self) {
        if self.evicted_copies.is_some() {
            return;
        }
        let first_kept = self
            .long_term_trim_point()
            .map_or(0, |trim_point| trim_point.saturating_add(1));
        let first_local = self.log.segments().first().map(|first| first.start_offset);
        let copies: VecDeque<EvictedCopy> = self
            .long_term_segments()
            .iter()
            .filter_map(|segment| {
                let from = segment.start_offset.max(first_kept);
                let through = segment.end_offset.min(first_local?.checked_sub(1)?);
                let messages = through.checked_sub(from)?.checked_add(1)?;
                let span = segment.end_offset - segment.start_offset + 1;
                let bytes =
                    u128::from(segment.size) * u128::from(messages) / u128::from(span.max(1));
                Some(EvictedCopy {
                    end_offset: through,
                    messages,
                    bytes: u64::try_from(bytes).unwrap_or(u64::MAX),
                })
            })
            .collect();
        for copy in &copies {
            self.stats.increment_messages_count(copy.messages);
            self.stats.increment_size_bytes(copy.bytes);
        }
        self.evicted_copies = Some(Box::new(EvictedCopies(copies)));
    }

    /// Forget the local copies counted so far, for an install that counts
    /// the partition again from what it installed.
    pub(crate) fn forget_evicted_copies(&mut self) {
        self.evicted_copies = None;
    }

    /// Evict the leading uploaded segments that left the local envelope. Each
    /// one's remote record is made durable before its `.log` is unlinked, and
    /// the segment stays in the list as `Remote`, so offsets and timestamps
    /// resolve as before and the partition's sizes do not change.
    ///
    /// The run starts after the segments already remote and stops at the first
    /// of: the active segment, a segment the WAL checkpoint still reaches, one
    /// ending above `floor`, one whose hash no floor advance matched, or one the
    /// envelope keeps. The job also confirms the objects in the store before
    /// unlinking each segment. A partition without a chain or store evicts nothing.
    ///
    /// Capped per call like [`Self::remove_sealed_segments_up_to`], with the
    /// same split between the I/O lane and an idle partition without a
    /// dispatcher.
    #[cfg(any(test, feature = "simulator"))]
    pub async fn evict_segments(
        &mut self,
        now: IggyTimestamp,
        floor: u64,
        envelope: LocalEnvelope,
    ) -> SegmentEviction {
        let Some(through) = self.queue_eviction(now, floor, envelope) else {
            return SegmentEviction::default();
        };
        if self.has_io_dispatcher() || self.history_is_busy() {
            self.notify_io();
            return SegmentEviction::default();
        }
        if self.settle_retention_trim().await.is_err() {
            return SegmentEviction::default();
        }
        let mut eviction = SegmentEviction::default();
        for _ in 0..SEGMENT_REMOVAL_BUDGET_PER_PASS {
            if !self.eviction_is_ready(through) || !self.confirm_isolated_eviction().await {
                break;
            }
            let Some(job) = self.segment_eviction_job() else {
                break;
            };
            let result = job
                .execute_with_storage(&self.storage(), self.consensus().message_bus())
                .await;
            if !matches!(self.accept_segment_eviction(result), Ok(true)) {
                break;
            }
            eviction.segments += 1;
        }
        eviction.budget_spent = self.eviction_is_ready(through);
        self.stop_eviction();
        self.maintenance.release_if_idle();
        eviction
    }

    /// Replace the queued cutoff: a wider envelope may now keep previously eligible logs.
    pub(super) fn queue_eviction(
        &mut self,
        now: IggyTimestamp,
        floor: u64,
        envelope: LocalEnvelope,
    ) -> Option<u64> {
        let through = self.eviction_end(now, floor, envelope);
        if through.is_some() {
            self.maintenance.eviction = through;
        } else {
            self.stop_eviction();
        }
        through
    }

    /// The end offset of the last segment the pass may evict, judged by the
    /// rules that do not move while it runs.
    fn eviction_end(&self, now: IggyTimestamp, floor: u64, envelope: LocalEnvelope) -> Option<u64> {
        if !self.has_remote_segments() {
            return None;
        }
        let chain = self.segment_chain.as_ref()?;
        let sealed = self.log.segments().split_last()?.1;
        let mut local: u64 = sealed
            .iter()
            .filter(|segment| segment.location != SegmentLocation::Remote)
            .map(|segment| segment.size.as_bytes_u64())
            .sum();
        let mut through = None;
        for segment in sealed
            .iter()
            .filter(|segment| segment.location != SegmentLocation::Remote)
        {
            let outside = segment.is_expired(now, envelope.age)
                || envelope.size.is_some_and(|size| local > size);
            if !segment.sealed
                || segment.end_offset > floor
                || !chain.evictable(segment.start_offset, segment.end_offset)
                || !outside
            {
                break;
            }
            local -= segment.size.as_bytes_u64();
            through = Some(segment.end_offset);
        }
        through
    }

    /// Turn tiering on for this partition, or check that its chain is
    /// complete when it is on already.
    ///
    /// The I/O lane creates the chain holding `prefix` when the directory has
    /// none, with the trim point of the front that retention left in its
    /// first write, which starts the hashing of the active segment on the
    /// commit path. It then hashes every sealed segment without a record from
    /// its `.log`. Until the chain is adopted the partition is not tiered, so
    /// it evicts nothing.
    pub fn enable_tiering(&mut self, prefix: iggy_object_store::ObjectPrefix) {
        self.request_tiering(prefix);
        self.notify_io();
    }

    // A newly tiered partition can discard history only at a committed
    // watermark. A local policy decision queued before adoption has no vote.
    pub(crate) fn discard_local_retention_cutoff(&mut self) {
        if self.maintenance.retention.local.is_some() {
            self.maintenance.retention.local = None;
            self.maintenance.release_if_idle();
        }
    }

    /// A request already under way keeps its progress and its retry delay.
    /// A partition that follows another cluster's log keeps no chain, so it
    /// never starts one.
    pub(crate) fn request_tiering(&mut self, prefix: iggy_object_store::ObjectPrefix) {
        if self.peer_log.is_some() {
            return;
        }
        if self
            .maintenance
            .tiering
            .as_ref()
            .is_none_or(|pending| pending.prefix != prefix)
        {
            if self.segment_chain.is_none() {
                self.discard_local_retention_cutoff();
            }
            self.maintenance.tiering = Some(PendingTiering::new(prefix));
        }
    }

    /// The prefix of an enable that the I/O lane has not finished yet.
    #[must_use]
    pub fn pending_tiering(&self) -> Option<iggy_object_store::ObjectPrefix> {
        self.maintenance
            .tiering
            .as_ref()
            .map(|pending| pending.prefix)
    }

    /// The first offset this voter retains, when the metadata floor can follow
    /// it: the voter's own retention pass decides what leaves its log by the
    /// topic's limits, and nothing can still move its first segment. A
    /// committed truncation, the long-term log, another cluster's manifests, a
    /// migration seal or an open import decide what leaves otherwise, and
    /// their local start says nothing of what is readable. A view it has not
    /// applied, a missing or installing history, a delete fence and a removal
    /// the I/O lane has not finished leave the segment list shifted or empty.
    /// A log fenced by a failed removal can list a segment whose file is gone.
    #[must_use]
    pub fn reportable_retention_start(&self) -> Option<u64> {
        let eligible = self.fatal.is_none()
            && !self.consensus().is_learner()
            && !self.keeps_long_term_log()
            && self.local_state_machines_current()
            && !self.requires_state_transfer()
            && !self.read_history_is_changing()
            && !self.history_deleted()
            && self.maintenance.retention.through().is_none();
        if !eligible {
            return None;
        }
        if !self.retention_decided_elsewhere() {
            return Some(self.migration_start_offset());
        }
        // Keep reporting the pre-tiering trimmed front until metadata commits
        // the common watermark. Uses only the withheld pre-tiering trim point,
        // never a later local eviction.
        if self.is_tiered()
            && !self.runtime_options.geo_link_origin
            && self.peer_log.is_none()
            && self.migration_seal().is_none()
            && !self.imports_open()
        {
            return self
                .withheld_trim_point()
                .map(|trim_point| trim_point.saturating_add(1));
        }
        None
    }

    fn retention_decided_elsewhere(&self) -> bool {
        self.commits_retention()
            || self.peer_log.is_some()
            || self.migration_seal().is_some()
            || self.imports_open()
    }

    /// Whether the primary commits what retention removes from this
    /// partition, instead of each replica expiring its own segments.
    const fn commits_retention(&self) -> bool {
        self.is_tiered() || self.runtime_options.geo_link_origin
    }

    pub(crate) const fn uses_local_expiry(&self) -> bool {
        self.consensus().replica_count() == 1
            && self.can_persist_append_reservation()
            && !self.commits_retention()
            && !self.runtime_options.tiered_storage
            && !self.runtime_options.geo_link_shadow
            && self.peer_log.is_none()
            && !self.keeps_long_term_log()
    }

    /// Whether this partition keeps a chain.
    #[must_use]
    pub const fn is_tiered(&self) -> bool {
        self.segment_chain.is_some()
    }

    /// The segments an install is replacing are not the ones the request
    /// scanned and hashed.
    pub(crate) fn restart_tiering(&mut self) {
        if let Some(pending) = &mut self.maintenance.tiering {
            *pending = PendingTiering::new(pending.prefix);
        }
    }

    pub(super) fn tiering_can_run(&self) -> bool {
        self.maintenance.tiering.is_some() && !self.local_expiry_pending()
    }

    // After settling an already captured expiry, let the open claim the next
    // front before another retirement. An open in I/O backoff owns no turn.
    fn chain_open_due(&self) -> bool {
        self.segment_chain.is_none()
            && self.maintenance.tiering.as_ref().is_some_and(|pending| {
                self.consensus.clock_realtime_micros() >= pending.retry_after_micros
            })
    }

    pub(super) fn tiering_is_ready(&mut self) -> bool {
        let Some(tiering) = &self.maintenance.tiering else {
            return false;
        };
        let (failures, retry_after_micros) = (tiering.failures, tiering.retry_after_micros);
        // Before any job is chosen: the lane records only the front advance.
        self.drop_recorded_advances();
        // The next start asks again, and the shutdown flush does not wait for
        // the rest of the history to be hashed. The applied advances are still
        // recorded, each with one short append that goes before any hash: a
        // checkpoint during the shutdown would otherwise outrun them.
        if self.maintenance.shutdown.is_some()
            && (failures > 0 || self.segment_chain.is_none() || self.pending_advances.is_empty())
        {
            self.maintenance.tiering = None;
            return false;
        }
        if !self.tiering_can_run() || self.consensus.clock_realtime_micros() < retry_after_micros {
            return false;
        }
        let Some(read_len) = self.next_tiering_read_len() else {
            self.maintenance.tiering = None;
            // No chain can be opened here, so nothing ever records these.
            self.pending_advances.clear();
            return false;
        };
        if let Some(pending) = &mut self.maintenance.tiering {
            pending.read_len = read_len;
        }
        true
    }

    /// Take the committed truncation watermark that metadata holds for this
    /// partition. Uploads and floor advances are judged against the highest
    /// one taken, so a pass that cannot read metadata still judges against a
    /// watermark that was committed.
    pub fn note_committed_truncation(&mut self, committed_up_to: Option<u64>) {
        let withheld = self.withheld_trim_point();
        self.committed_truncation = self.committed_truncation.max(committed_up_to);
        if withheld.is_some() && self.withheld_trim_point().is_none() {
            self.request_owed_trim_point();
        }
    }

    /// Keep `trim_point`, the last offset before a front that retention left
    /// before the chain existed, out of the chain until a committed
    /// truncation or the tiered floor reaches it, see
    /// [`crate::untrimmed_front`]. Boot calls this on a copy with peers.
    ///
    /// Its peers may still hold the offsets up to it, and the primary
    /// commits the chain's trim point as a truncation of every replica. So
    /// meanwhile the chain records no trim point, the primary commits none
    /// and sends no floor advance, since an advance would declare those
    /// offsets stored, and so it uploads nothing. Retention of the tiered
    /// topic or a deletion of segments commits such a truncation.
    pub const fn withhold_trim_point(&mut self, trim_point: u64) {
        self.untrimmed_trim_point = Some(trim_point);
    }

    pub(crate) fn update_installed_trim_point(
        &mut self,
        front: Option<u64>,
        front_gap_start: Option<u64>,
    ) {
        self.untrimmed_trim_point = None;
        if self.transfer_reads_store()
            && self.chain_trim_point().is_none()
            && let Some(untrimmed) = crate::chain_rebuild::untrimmed_front(
                front,
                front_gap_start,
                self.committed_truncation,
                self.consensus().replica_count(),
            )
        {
            self.withhold_trim_point(untrimmed.trim_point());
        }
    }

    /// Whether this partition maintains a `retained.front` record for ordinary
    /// local-only logs (neither tiered nor backed by a long-term geo log).
    #[must_use]
    pub(crate) const fn tracks_retained_front(&self) -> bool {
        !self.runtime_options.tiered_storage
            && !self.runtime_options.keeps_long_term_log()
            && !self.is_tiered()
            && self.segment_chain.is_none()
    }

    #[must_use]
    pub(crate) const fn committed_truncation(&self) -> Option<u64> {
        self.committed_truncation
    }

    fn next_retained_front(
        &self,
        segment: &Segment,
        next_start: u64,
    ) -> Option<(String, crate::state_transfer::RetainedFront)> {
        if self.holds_a_local_copy(segment) || !self.tracks_retained_front() {
            return None;
        }
        self.partition_dir().map(|dir| {
            (
                dir,
                crate::state_transfer::RetainedFront {
                    group: self.namespace().inner(),
                    incarnation: self.created_revision(),
                    first_offset: next_start,
                },
            )
        })
    }

    /// The trim point [`Self::withhold_trim_point`] keeps out of the chain,
    /// while neither a committed truncation nor the tiered floor reaches it.
    #[must_use]
    pub fn withheld_trim_point(&self) -> Option<u64> {
        self.untrimmed_trim_point.filter(|trim_point| {
            self.committed_truncation < Some(*trim_point) && self.tiered_floor() < Some(*trim_point)
        })
    }

    /// The trim point this primary has to commit as a truncation before it
    /// uploads: the last offset its own retention removed, when neither the
    /// tiered floor nor `committed_up_to`, the truncation watermark metadata
    /// holds, has reached it.
    ///
    /// The offsets up to it are gone here, but another replica can still
    /// hold them, and a floor advance over them would declare them stored.
    /// Only the recorded trim point is offered, never the front of the
    /// segment list by itself.
    ///
    /// `None` on a partition without a chain or a trim point, and on every
    /// replica but a primary that applied the view it started, as for
    /// [`Self::total_retention_end`].
    #[must_use]
    pub fn trim_point_to_commit(&self, committed_up_to: Option<u64>) -> Option<u64> {
        let consensus = &self.consensus;
        if !self.is_tiered()
            || !consensus.is_primary()
            || !consensus.is_normal()
            || consensus.is_transferring()
            || !consensus.applied_view_start()
        {
            return None;
        }
        let trim_point = self
            .chain_trim_point()?
            .min(self.offset_frontier().checked_sub(1)?);
        let above_floor = self.tiered_floor().is_none_or(|floor| trim_point > floor);
        (above_floor && Some(trim_point) > committed_up_to).then_some(trim_point)
    }
}
