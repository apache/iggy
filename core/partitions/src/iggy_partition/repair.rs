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
    CheckpointTrigger, IggyPartition, RepairAnchor, SuperblockIntent, checked_batch_last_offset,
    nth_oldest_sealed_end, prepare_body_length,
};
use crate::journal::RingShed;
use crate::persistence::PartitionPersistence;
use crate::segment_chain::EmptyFrontTrim;
use crate::state_transfer::{ExpiryReservation, LocalExpiry};
use crate::types::{RepairConclusion, RepairIngest, RepairSession};
use crate::{PartitionRecoveryError, PartitionRecoveryRefusal, PartitionsConfig};
use consensus::{
    Consensus, DvcHeaderKind, RepairEvidence, Sequencer, dvc_header_kind, repair_session_live,
    repaired_prepare_evidence, send_prepare_ok as send_prepare_ok_common, verify_prepare_integrity,
};
use iggy_binary_protocol::placement;
use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader};
use iggy_common::{ConsumerKind, IggyByteSize, IggyError};
use journal::Journal;
use journal::durable_storage::DurableStorage;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::disk_io::DiskIo;
use server_common::iobuf::Frozen;
use server_common::send_messages::{
    BatchHeader, decode_prepare_batch, decode_prepare_batch_trusted, decode_prepare_slice_trusted,
};
use server_common::sharding::IggyNamespace;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use tracing::{error, warn};

/// The ops that a repair request asks for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct RequestedOps {
    from_op: u64,
    to_op: u64,
    /// The proof walk waits on `to_op`, and the window is the ops below it.
    proof_walk: bool,
}

impl RequestedOps {
    const fn run(from_op: u64, to_op: u64) -> Self {
        Self {
            from_op,
            to_op,
            proof_walk: false,
        }
    }

    fn below_hole(hole: u64, held_below: Option<u64>) -> Self {
        Self {
            from_op: held_below.map_or(0, |held| held + 1),
            to_op: hole,
            proof_walk: true,
        }
    }

    const fn contains(self, op: u64) -> bool {
        self.from_op <= op && op <= self.to_op
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Materialize a recovered singleton before loading the next partition.
    /// A blocked commit leaves the WAL available for the normal shard tick.
    ///
    /// # Errors
    /// Returns an error if committing, flushing or syncing the tail fails.
    pub async fn checkpoint_recovered_tail(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<bool, IggyError> {
        let Some(persistence) = self.persistence.as_ref().map(Rc::clone) else {
            return Ok(true);
        };
        if self.durability().is_persisted() && persistence.checkpoint_op() == persistence.head() {
            return Ok(true);
        }
        while self.consensus.commit_min() < self.consensus.commit_max() {
            let before = self.consensus.commit_min();
            self.commit_journal(config).await;
            if self.fatal.is_some() || persistence.failure().is_some() {
                return Err(IggyError::CannotSyncFile);
            }
            if self.consensus.commit_min() == before {
                return Ok(false);
            }
        }
        if !self.flush_committed_messages(config).await? {
            return Ok(false);
        }
        persistence.request_checkpoint();
        let _: Option<CheckpointTrigger> = self.checkpoint_persistence(config).await;
        persistence
            .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
            .await
            .map_err(|error| {
                error!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "failed to drain the recovered partition WAL");
                IggyError::CannotSyncFile
            })?;
        if self.fatal.is_some() {
            return Err(IggyError::CannotSyncFile);
        }
        // No shard handles completions yet. A late cleanup after mount could
        // remove the next checkpoint's receipt before its WAL is published.
        self.log
            .journal()
            .inner
            .checkpoint_durable(persistence.checkpoint_op());
        self.finish_retry_checkpoint().await;
        if persistence.checkpoint_op() != persistence.head() {
            return Ok(false);
        }
        if self.consensus.replica_count() == 1 {
            let _: (usize, bool) = self.release_commands_for(usize::MAX);
            if self.disk_io() == DiskIo::Direct {
                let _: RingShed = self
                    .log
                    .journal()
                    .inner
                    .release_ring_bodies(usize::MAX, None);
            }
        }
        Ok(true)
    }

    /// Re-anchor the append point after boot re-seeded the offset counter above
    /// what the recovered segment chain holds.
    ///
    /// A hole INSIDE a segment is not survivable: `recover_segment_bounds` walks
    /// a segment from its FILENAME with a running `expected_offset` and REFUSES
    /// at the first offset that does not continue it (`OffsetDiscontinuity`),
    /// which on a solo group tombstones the partition. A surviving index does not
    /// help: a first entry that is not the file-name offset makes recovery
    /// discard the index and walk from byte 0, reaching the same refusal. On a
    /// segment BOUNDARY every reader copes -- absolute offsets in the index,
    /// `disk_poll_start` walking on into later segments, and a chain guard that
    /// admits a forward gap the reservation covers.
    ///
    /// So an empty tail is unlinked (its name claims a range it does not hold), a
    /// sized tail (the only copy of its messages) is sealed with a fresh segment
    /// planted at the append point, and a chain the unlinks emptied is planted
    /// directly -- `ensure_initial_segment` names its segment for the COMMITTED
    /// frontier and would put the first mint inside it.
    ///
    /// # Errors
    /// A structural refusal when the segment chain prevents the move, or an I/O
    /// error when the checkpoint, trim append, unlink, or plant fails.
    pub async fn reanchor_to_offset_frontier(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<(), PartitionRecoveryError> {
        // Retained WAL bodies still belong to the old chain.
        if !self.checkpoint_recovered_tail(config).await? {
            return Err(IggyError::CannotSyncFile.into());
        }
        // Where the next append will land: the counter, or an armed mint floor
        // above it. The floor is the whole reason a hole can appear, so
        // anchoring to the counter alone would leave the chain as unprepared.
        let frontier = self.mint_frontier();
        if frontier == 0 {
            return Ok(());
        }
        let namespace = self.namespace();
        let persistence = self.persistence.as_ref().map(Rc::clone);
        let checkpoint = persistence
            .as_ref()
            .and_then(|wal| wal.segment_checkpoint());
        // A legacy cursor can already be at the recovered lease. Only a local
        // voter that actually resumed that lease can supply the missing marker.
        let legacy_reservation = checkpoint
            .is_some_and(|cursor| cursor.length == 0 && cursor.next_offset == frontier)
            && persistence
                .as_ref()
                .is_some_and(|wal| !wal.segment_checkpoint_is_reserved())
            && !self.consensus.is_learner()
            && !self.linked
            && !self.requires_state_transfer()
            && frontier == self.durable_offset_reserved.get()
            && frontier > self.offset_frontier()
            && self.reserved_tail_at(frontier).is_some();
        if legacy_reservation || checkpoint.is_some_and(|cursor| cursor.next_offset < frontier) {
            self.persist_committed_frontier_before_reanchor().await?;
        }
        self.trim_before_reanchoring_empty_front(frontier).await?;
        let retired = self.unlink_empty_tail_segments(frontier, namespace).await?;
        // Durable before anything is planted beside them: a crash in between
        // would boot the stale name back into the chain. Refused, not logged:
        // the emptied-chain arm plants through `install_empty_segment`, which
        // fsyncs no directory of its own, so a swallowed error here is the whole
        // promise gone.
        if retired > 0
            && let Some(partition_dir) = self.partition_dir.as_deref()
            && let Err(error) = self
                .storage()
                .sync_directory(Path::new(partition_dir))
                .await
        {
            error!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = namespace.inner(),
                partition_dir,
                %error,
                "boot re-anchor could not fsync the partition dir after unlinking; \
                 refusing to plant beside a name that may come back"
            );
            return Err(IggyError::CannotSyncFile.into());
        }
        self.persist_expiry_reservation(frontier).await?;
        self.plant_at_offset_frontier(config, frontier, namespace)
            .await?;
        if let Some(persistence) = persistence
            && let Some(cursor) = checkpoint
            && (legacy_reservation || cursor.next_offset < self.log.active_segment().start_offset)
        {
            if legacy_reservation {
                persistence.mark_reserved_checkpoint(frontier);
            } else {
                persistence.reanchor_segments(self.log.active_segment().start_offset);
            }
            self.start_persistence();
            persistence
                .drain_with_timeout(|timeout| self.consensus.message_bus().sleep(timeout))
                .await
                .map_err(|error| {
                    warn!(target: "partitions::iggy_partition", %error, "cannot reanchor the partition WAL at its reserved offset");
                    IggyError::CannotSyncFile
                })?;
        }
        Ok(())
    }

    async fn persist_committed_frontier_before_reanchor(&self) -> Result<(), IggyError> {
        let committed = self.offset_frontier();
        // The old checkpoint can be the last evidence of committed data
        // below the trim. An empty cursor at the reservation cannot replace it.
        if committed > self.durable_offset_frontier.get()
            && !self
                .complete_superblock_intent(SuperblockIntent::Advance {
                    frontier: committed,
                    reserved: self.durable_offset_reserved.get(),
                })
                .await
        {
            return Err(IggyError::CannotSyncFile);
        }
        Ok(())
    }

    async fn persist_expiry_reservation(&self, frontier: u64) -> Result<(), IggyError> {
        if frontier != self.durable_offset_reserved.get()
            || frontier <= self.offset_frontier()
            || self.consensus.is_learner()
            || self.linked
            || self.requires_state_transfer()
            || self
                .log
                .segments()
                .iter()
                .any(|segment| segment.size.as_bytes_u64() != 0)
        {
            return Ok(());
        }
        let (Some(expected), Some(directory)) = (
            self.expiry_frontier(self.offset_frontier()),
            self.partition_dir.as_deref(),
        ) else {
            return Ok(());
        };
        let storage = self.storage();
        let expiry = LocalExpiry::read_with_storage(&storage, directory)
            .await
            .map_err(|error| {
                warn!(directory, %error, "cannot read local expiry during boot re-anchor");
                IggyError::CannotReadFile
            })?;
        let Some(prefix) = expiry.filter(|proof| proof.same_frontier(expected)) else {
            return Ok(());
        };

        // No sealed predecessor survives to anchor this gap. Publish the
        // exact expired range and resumed lease boundary before opening the tail.
        ExpiryReservation {
            prefix,
            start: frontier,
        }
        .replace_with_storage(&storage, directory)
        .await
        .map_err(|error| {
            warn!(directory, %error, "cannot persist local expiry reservation");
            IggyError::CannotWriteToFile
        })?;
        storage
            .sync_directory(Path::new(directory))
            .await
            .map_err(|error| {
                warn!(directory, %error, "cannot sync local expiry reservation");
                IggyError::CannotSyncFile
            })
    }

    /// A reservation does not make the new front recoverable on its own:
    /// boot requires it to follow the durable trim. Advance it before the
    /// unlink, as an empty-front rotation does. A crash after the append
    /// can leave the old empty file, which recovery can safely sweep.
    async fn trim_before_reanchoring_empty_front(
        &mut self,
        frontier: u64,
    ) -> Result<(), PartitionRecoveryError> {
        let [front] = self.log.segments().as_slice() else {
            return Ok(());
        };
        if front.size.as_bytes_u64() != 0 || front.start_offset >= frontier {
            return Ok(());
        }
        let tiered_floor = self.tiered_floor();
        let storage = self.storage();
        let namespace = self.namespace();
        let Some(chain) = self.segment_chain.as_mut() else {
            return Ok(());
        };
        let trim = chain
            .prepare_empty_front_trim(front.start_offset, frontier, tiered_floor)
            .map_err(|source| PartitionRecoveryError::Refused {
                dir: self.partition_dir.as_deref().unwrap_or_default().into(),
                stream_id: namespace.stream_id(),
                topic_id: namespace.topic_id(),
                partition_id: namespace.partition_id(),
                reason: PartitionRecoveryRefusal::EmptyReanchorConflict {
                    old_start: front.start_offset,
                    new_start: frontier,
                    source,
                },
            })?;
        match trim {
            EmptyFrontTrim::Untracked => return Ok(()),
            EmptyFrontTrim::Covered => chain.sync_file(&storage).await.map_err(|error| {
                error!(
                    namespace_raw = namespace.inner(),
                    offset_frontier = frontier,
                    %error,
                    "cannot sync the boot re-anchor's existing trim"
                );
                IggyError::CannotSyncFile
            })?,
            EmptyFrontTrim::Append(append) => {
                append.execute(&storage).await.map_err(|error| {
                    error!(
                        namespace_raw = namespace.inner(),
                        path = append.path,
                        offset_frontier = frontier,
                        %error,
                        "cannot persist the boot re-anchor's trim before replacing the empty front"
                    );
                    IggyError::CannotWriteToFile
                })?;
                let _: Vec<u64> = chain.note_appended(&append.record);
            }
        }
        // A valid chain can also be visible after a rename that did not sync
        // its directory. Make the name durable before relying on the trim.
        if let Some(directory) = &self.partition_dir {
            storage
                .sync_directory(Path::new(directory))
                .await
                .map_err(|error| {
                    error!(
                        namespace_raw = namespace.inner(),
                        partition_dir = directory,
                        %error,
                        "cannot sync the boot re-anchor's chain directory"
                    );
                    IggyError::CannotSyncFile
                })?;
        }
        Ok(())
    }

    /// Unlink the empty tail segments named below `frontier`, newest first,
    /// and return how many went.
    ///
    /// # Errors
    /// [`IggyError::CannotDeleteFile`] when a file of such a segment cannot be
    /// unlinked.
    async fn unlink_empty_tail_segments(
        &mut self,
        frontier: u64,
        namespace: IggyNamespace,
    ) -> Result<usize, IggyError> {
        let mut retired = 0usize;
        let backend = self.storage();
        while let Some(tail) = self.log.segments().last() {
            if tail.size.as_bytes_u64() > 0 || tail.start_offset >= frontier {
                break;
            }
            let Some((segment, storage)) = self.log.retire_back() else {
                break;
            };
            let (messages_path, index_path) = storage.segment_and_index_paths();
            for path in messages_path
                .into_iter()
                .chain(index_path)
                .chain(self.anchor_cleanup_path(segment.start_offset))
            {
                if let Err(error) =
                    crate::state_transfer::remove_if_present(&backend, Path::new(&path)).await
                {
                    // Planting beside the stale file would leave an empty
                    // non-tail segment that the next boot refuses.
                    error!(
                        target: "iggy.partitions.diag",
                        plane = "partitions",
                        namespace_raw = namespace.inner(),
                        path = %path,
                        %error,
                        "failed to unlink a stale empty segment during the boot \
                         re-anchor; refusing to plant beside it"
                    );
                    return Err(IggyError::CannotDeleteFile);
                }
            }
            tracing::info!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = namespace.inner(),
                start_offset = segment.start_offset,
                offset_frontier = frontier,
                "unlinked an empty segment named below the restored offset frontier"
            );
            // Boot DOES count the recovered chain -- `load_persisted_segments`
            // increments per segment before it looks at the size, so empty tails
            // are in the total -- and retention pairs its own retire with a
            // decrement. Without this the count stays one high on the wire for
            // the life of the process.
            let _: u32 = self.stats.decrement_segments_count(1);
            retired += 1;
        }
        Ok(retired)
    }

    /// Plant a fresh segment at `frontier` over an emptied chain, or seal a
    /// sized tail that ends short of it and plant one beside it.
    ///
    /// # Errors
    /// [`IggyError`] when the gap anchor, the seal or the plant fails.
    async fn plant_at_offset_frontier(
        &mut self,
        config: &PartitionsConfig,
        frontier: u64,
        namespace: IggyNamespace,
    ) -> Result<(), IggyError> {
        // Bounds copied out: the plant below takes `&mut self`, so the borrow on
        // the chain cannot still be live.
        let tail = self
            .log
            .segments()
            .last()
            .map(|segment| (segment.start_offset, segment.end_offset, segment.size));
        match tail {
            // An EMPTIED chain still needs the plant, and it cannot be left to
            // the caller's `ensure_initial_segment`, which names the segment for
            // the COMMITTED frontier and knows nothing of the append point. On
            // the shape a crash before the first flush leaves -- committed
            // frontier 0, append point a lease block up -- that plants
            // `0.log` and then mints inside it, the hole this function exists to
            // prevent. The index does not save it either: a first entry that is
            // not the file-name offset makes recovery discard the index and walk
            // from byte 0, where the discontinuity tombstones the partition.
            //
            // No anchor: with nothing before it the plant leaves no gap, so the
            // chain guard has no pair to judge.
            None => {
                if self.tracks_retained_front()
                    && let Some(dir) = self.partition_dir()
                {
                    let front = crate::state_transfer::RetainedFront {
                        group: namespace.inner(),
                        incarnation: self.created_revision(),
                        first_offset: frontier,
                    };
                    if let Err(error) = front.advance_with_storage(&self.storage(), &dir).await {
                        error!(
                            namespace_raw = namespace.inner(),
                            partition_dir = %dir,
                            %error,
                            "failed to advance retained front before re-anchoring empty chain"
                        );
                        return Err(IggyError::CannotSyncFile);
                    }
                }
                self.install_empty_segment(config, frontier).await?;
                self.stats.increment_segments_count(1);
                tracing::info!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    namespace_raw = namespace.inner(),
                    offset_frontier = frontier,
                    "planted a fresh segment at the restored offset frontier over an \
                     empty recovered chain"
                );
            }
            // Only a SIZED tail: an empty one either just went, or is already
            // named at the frontier and can take the appends as it is.
            Some((sealed_start, sealed_end, size))
                if size.as_bytes_u64() > 0 && sealed_end.saturating_add(1) < frontier =>
            {
                self.record_reanchor_gap(frontier, sealed_start, sealed_end)
                    .await?;
                self.rotate_segment_at(config, frontier).await?;
                tracing::info!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    namespace_raw = namespace.inner(),
                    sealed_end,
                    offset_frontier = frontier,
                    "sealed the recovered tail and planted a fresh segment at the \
                     restored offset frontier"
                );
            }
            Some(_) => {}
        }
        Ok(())
    }

    /// Write the anchor that makes the gap a plant at `frontier` leaves
    /// legitimate, and make it durable before the segment exists.
    ///
    /// The chain guard admits a forward gap only when the far side carries an
    /// anchor naming exactly the near side, so this record is what separates the
    /// re-anchor's own gap from a lost segment. Ordering is load-bearing in one
    /// direction only: an anchor with no segment is swept at the next boot,
    /// while a segment with no anchor reads as damage.
    ///
    /// # Errors
    /// [`IggyError::CannotCreateSegmentLogFile`] naming the anchor path. The
    /// caller must not plant.
    async fn record_reanchor_gap(
        &self,
        frontier: u64,
        sealed_start: u64,
        sealed_end: u64,
    ) -> Result<(), IggyError> {
        // No directory means an in-memory partition, whose chain no boot reads.
        let Some(partition_dir) = self.partition_dir() else {
            return Ok(());
        };
        let anchor = crate::segment_anchor::SegmentAnchor {
            planted_start: frontier,
            sealed_start,
            sealed_end,
        };
        if let Err(error) = crate::segment_anchor::write_anchor_with_storage(
            &self.storage(),
            &partition_dir,
            anchor,
        )
        .await
        {
            error!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = self.namespace().inner(),
                offset_frontier = frontier,
                sealed_start,
                sealed_end,
                %error,
                "could not record the boot re-anchor's gap; refusing to plant a segment \
                 the next boot would read as a lost one"
            );
            return Err(IggyError::CannotCreateSegmentLogFile(
                crate::segment_anchor::anchor_path(&partition_dir, frontier),
            ));
        }
        Ok(())
    }

    pub(crate) async fn transition_superblock(
        &self,
        intent: SuperblockIntent,
    ) -> crate::PartitionIoVerdict {
        if self.has_io_dispatcher() {
            self.request_superblock_intent(intent)
        } else if self.complete_superblock_intent(intent).await {
            crate::PartitionIoVerdict::Ready
        } else {
            crate::PartitionIoVerdict::Failed
        }
    }

    pub(crate) fn offset_cleanup_charge(&self, kind: ConsumerKind) -> Option<usize> {
        // Bound hash-table load factor and bucket rounding. The file-phase
        // control reserve covers the trailing control group and alignment.
        const HASH_BUCKETS_PER_ID_MAX: usize = 4;
        self.offset_cleanup_known_count(kind)?
            .checked_mul(HASH_BUCKETS_PER_ID_MAX)?
            .checked_mul(size_of::<u32>() + size_of::<u8>())
    }

    pub(crate) fn capture_offset_cleanup<Store>(
        &self,
        kind: ConsumerKind,
        retained: Vec<u32>,
    ) -> Result<crate::PartitionIoJob<Store>, IggyError> {
        let mut known = HashSet::with_capacity(
            self.offset_cleanup_known_count(kind)
                .ok_or(IggyError::CannotDeleteFile)?,
        );
        self.consumer_offset_capacity_for(kind)
            .extend_stranded_ids(&mut known);
        // The durable table names every file a committed offset op wrote.
        self.durable_consumer_offsets
            .with_entries(kind, |entries| known.extend(entries.keys()));
        Ok(crate::PartitionIoJob::OffsetCleanup {
            directory: self
                .consumer_offsets_dir(kind)
                .ok_or(IggyError::CannotDeleteFile)?
                .to_owned(),
            known,
            retained,
        })
    }

    fn offset_cleanup_known_count(&self, kind: ConsumerKind) -> Option<usize> {
        self.consumer_offset_capacity_for(kind)
            .stranded_count()
            .checked_add(
                self.durable_consumer_offsets
                    .with_entries(kind, HashMap::len),
            )
    }

    /// `end_offset` of the `count`-th oldest sealed (non-active) segment, used
    /// to resolve a client `DeleteSegments` count into a concrete truncation
    /// offset on the owning shard. `None` when there are no deletable sealed
    /// segments; clamps to the last sealed segment when fewer than `count`
    /// exist.
    #[must_use]
    pub fn nth_oldest_sealed_end_offset(&self, count: u32) -> Option<u64> {
        nth_oldest_sealed_end(self.log.segments(), count)
    }

    /// Settle the session floor that a `RangeEvicted` reply reports.
    pub const fn note_repair_floor(&mut self, floor: u64) {
        if let Some(session) = self.repair_mut() {
            session.floor = Some(floor);
        }
    }

    /// Floor keying the active proof-walk memory charge: `fence_floor()` while
    /// view-fenced so commits climbing to `recovered_commit` do not reset the
    /// charge, and `commit_min()` otherwise.
    fn proof_walk_floor(&self) -> u64 {
        if self.view_fenced() {
            self.fence_floor()
        } else {
            self.consensus().commit_min()
        }
    }

    /// Bytes that repair journaled above [`Self::proof_walk_floor`] while the
    /// view log was unproven or any view fence (post-view-change or
    /// cut-anchored) held the window.
    fn proof_walk_bytes(&self) -> u64 {
        let (floor, bytes) = self.proof_walk;
        if floor == self.proof_walk_floor() {
            bytes
        } else {
            0
        }
    }

    /// Whether repair frames must stay bounded against the WAL and shared node
    /// memory budgets: covers both unproven view logs and any active view fence
    /// (post-view-change or cut-anchored).
    fn proof_walk_active(&self) -> bool {
        self.consensus.view_log_unproven() || self.view_fenced()
    }

    pub(super) fn refresh_proof_walk_memory(&mut self) {
        if !self.proof_walk_active() || self.proof_walk.0 != self.proof_walk_floor() {
            self.reset_proof_walk_memory();
        }
    }

    pub(crate) fn reset_proof_walk_memory(&mut self) {
        if let Some(memory) = &mut self.proof_walk_memory {
            memory.clear();
        }
        self.proof_walk = (self.proof_walk_floor(), 0);
    }

    /// Whether an unproven or view-fenced repair (post-view-change or
    /// cut-anchored) exceeded its WAL budget or exhausted the shared allocation
    /// budget before accepting another frame.
    ///
    /// Nothing above `fence_floor()` commits while a view fence holds, and
    /// nothing above `commit_min()` commits while the view log is unproven, so
    /// every body repair fetches stays in memory until the proof lifts. The WAL
    /// budget already caps the prepares that a partition holds above its WAL
    /// checkpoint, so the walk can hold as much, plus the one body that crosses
    /// it. Past that, state transfer takes the window. Bodies that a later
    /// truncation drops still count, so the bound errs toward transfer. The
    /// node's allocation budget also applies without a WAL and never admits the
    /// body that exceeds it.
    fn proof_walk_over_budget(&self) -> bool {
        self.proof_walk_active()
            && (self
                .proof_walk_memory
                .as_ref()
                .is_some_and(crate::repair_memory::RepairMemoryReservation::exhausted)
                || self
                    .persistence
                    .as_ref()
                    .is_some_and(|persistence| self.proof_walk_bytes() > persistence.capacity()))
    }

    /// Ingest one repaired prepare: journal + stage it exactly like a live
    /// replicated op, minus the view-number check, the gap check, and the ack (the
    /// op is already committed cluster-wide; there is nobody to ack to). The
    /// commit walk runs at `RepairDone`, after the floor is known.
    pub async fn apply_repaired_prepare(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> RepairIngest {
        self.refresh_proof_walk_memory();
        let header = *message.header();
        if self.view_truncation_pending() || !self.prepare_history_available(&header) {
            return RepairIngest::Handled;
        }
        // The I/O lane already cut the WAL for a broken fenced window; an entry
        // journaled now would outlive it there. Refetched once the cut lands.
        if self.unproven_drop_from.is_some() {
            return RepairIngest::Handled;
        }
        let Some(session) = self.repair().copied() else {
            return RepairIngest::Handled;
        };
        // NOT `is_normal` alone: a primary-elect repairing toward its parked
        // merged log runs this in `ViewChange`, and dropping the session on its
        // first inbound frame leaves the coverage scan re-arming every tick over
        // a stream it can never keep.
        if !repair_session_live(self.consensus()) || self.consensus().view() != session.view {
            self.set_repair(None);
            return RepairIngest::Handled;
        }
        let consensus = self.consensus();
        if header.op <= consensus.commit_min() || header.op > session.fetch_to_op {
            return RepairIngest::Handled;
        }
        // Bodies name no sender or request, so only this replica's view log can vouch.
        let journal = &self.log.journal().inner;
        let held_at = |op| {
            journal.header_by_op(op).map(|held| {
                let proven = (consensus.view_log_entry_proven(op) && !self.view_fence_covers(op))
                    || self.view_fence_anchors(&held);
                (held, proven)
            })
        };
        let evidence_view = if self.view_fence_anchors(&header) {
            header.view
        } else {
            consensus.view()
        };
        let (named, evidence) = consensus
            .with_pending_view_log(|pending| {
                (
                    pending.headers.iter().any(|expected| {
                        expected.op == header.op
                            && dvc_header_kind(expected) != DvcHeaderKind::Blank
                    }),
                    repaired_prepare_evidence(&header, evidence_view, Some(pending), held_at),
                )
            })
            .unwrap_or_else(|| {
                (
                    false,
                    repaired_prepare_evidence(&header, evidence_view, None, held_at),
                )
            });
        let evidence = if self.view_fence_contradicts(&header) {
            RepairEvidence::Contradicted
        } else {
            evidence
        };
        if header.op > session.commit_to_op && !named {
            return RepairIngest::Handled;
        }
        if header.op > session.commit_to_op && header.view > consensus.view() {
            consensus.observe_newer_view(header.view);
            return RepairIngest::Handled;
        }
        // An unproven frame may wait for `view_log_proof` or an active view
        // fence only where that walk covers its op: nothing journaled there is
        // committed, served or reported before the walk proves it against the
        // view's hash chain.
        if evidence == RepairEvidence::Contradicted
            || (evidence == RepairEvidence::Unproven
                && !consensus.view_log_proof_covers(header.op)
                && !self.view_fence_covers(header.op))
        {
            return RepairIngest::Unvouched;
        }
        let held = journal.header_by_op(header.op).map(|held| held.checksum);
        // A frame of an earlier request arrives late too, and would end the
        // wait of this one before its answer.
        if self.requested_ops.get().contains(header.op) {
            self.note_repair_answer();
        }
        // A proven frame shows that another entry held at its op is not the
        // view's. In the fenced window nothing above the op is acknowledged, so
        // drop the entry as a broken proof would, and refetch the frame after the
        // cut. Outside it the proof walk sizes the cut.
        if held.is_some_and(|held| held != header.checksum)
            && evidence == RepairEvidence::Proven
            && self.view_fence_covers(header.op)
        {
            self.drop_unproven_from(header.op).await;
            return RepairIngest::Handled;
        }
        // A held frame is no progress: a peer that re-serves the same chunk
        // every round must still spend the budget, or it cannot be rotated
        // away from.
        if held.is_some() {
            self.consensus.note_repaired_view_header(header, evidence);
            return RepairIngest::Handled;
        }
        if let Some(outcome) = self.check_learner_repair_append(&message, &session, evidence) {
            if matches!(outcome, RepairIngest::NeedsSnapshot { .. }) {
                // A slot or the store may not be available yet. The old
                // repair session must stop even when transfer is deferred.
                self.set_repair(None);
            }
            return outcome;
        }
        self.journal_repaired_prepare(message, header, evidence)
            .await
    }

    fn check_learner_repair_append(
        &self,
        message: &Message<PrepareHeader>,
        session: &RepairSession,
        evidence: RepairEvidence,
    ) -> Option<RepairIngest> {
        let header = message.header();
        let consensus = self.consensus();
        if header.operation != Operation::SendMessages
            || !consensus.is_learner()
            || consensus.replica_count() != 1
        {
            return None;
        }
        // The append path validates the batch. Only verify it here as well
        // when its offset could trigger a snapshot instead of an append.
        let batch = decode_prepare_batch_trusted(message.as_slice()).ok()?;
        if batch.linked.is_some()
            || batch.header.message_count == 0
            || batch.header.base_offset <= self.mint_frontier()
            || self.decode_received_batch(message).is_err()
        {
            return None;
        }
        // An out-of-order body may still need a preceding data op. Only the
        // immediate proven successor establishes a gap in the learner's log.
        let peer = consensus.primary_index(header.view);
        if self.transfer_rearm.is_some()
            || self.history_is_busy()
            || !consensus.is_normal_backup()
            || header.cluster != consensus.cluster()
            || header.configuration_epoch != consensus.configuration_epoch()
            || header.view != consensus.view()
            || header.replica != peer
            || session.peer != peer
            || header.op > session.commit_to_op
            || consensus.sequencer().current_sequence().checked_add(1) != Some(header.op)
        {
            return Some(RepairIngest::Handled);
        }
        if evidence != RepairEvidence::Proven
            || !header.anchors_chain()
            || header.parent != consensus.last_prepare_checksum()
            || verify_prepare_integrity(header, message.as_slice()).is_err()
        {
            return Some(RepairIngest::Unvouched);
        }
        Some(RepairIngest::NeedsSnapshot { peer })
    }

    /// Journal a repaired prepare that its evidence vouches for, unless repair
    /// is paused or past its memory budget, and advance the head over it.
    async fn journal_repaired_prepare(
        &mut self,
        message: Message<PrepareHeader>,
        header: PrepareHeader,
        evidence: RepairEvidence,
    ) -> RepairIngest {
        // Any other in-window frame proves the stream is alive; only silence
        // should age the stall counter.
        if let Some(session) = self.repair_mut() {
            session.idle_ticks = 0;
        }
        self.repair_silent_retries = 0;
        self.repair_peer_served = true;
        if self.materialization_missing
            || self.transition.is_some()
            || self.io_active.is_retiring()
            || self.consensus.is_transferring()
            || self.maintenance.flush_drain.is_some()
            || self.maintenance.shutdown.is_some()
        {
            // The pause keeps this frame out of the journal, not a fault in
            // the frame, so it still refunds the budget.
            self.restart_repair_budget();
            return RepairIngest::Handled;
        }
        // A walk past its budget journals nothing more, and `complete_repair`
        // hands the window to state transfer.
        if self.proof_walk_over_budget() {
            return RepairIngest::Handled;
        }
        let charge = if self.proof_walk_active() {
            message.retained_allocation_size().unwrap_or(usize::MAX)
        } else {
            0
        };
        if let Some(memory) = &mut self.proof_walk_memory
            && !memory.try_add(charge)
        {
            return RepairIngest::Handled;
        }
        if self.consensus.with_pipeline(|pipeline| {
            pipeline
                .message_by_op(header.op)
                .is_some_and(|entry| entry.header.checksum != header.checksum)
        }) {
            self.truncate_pipeline_from(header.op).await;
        }
        let applied = if header.operation == Operation::SendMessages {
            self.append_repaired_send_messages(message).await
        } else {
            self.apply_replicated_operation(message).await.map(|_| ())
        };
        if let Err(error) = applied {
            if let Some(memory) = &mut self.proof_walk_memory {
                memory.release(charge);
            }
            warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = self.namespace().inner(),
                op = header.op,
                %error,
                "failed to journal repaired prepare"
            );
            return RepairIngest::Handled;
        }
        // A frame the journal refuses is no progress: it stays not held, so
        // its peer serves it again every round, and a refund per serve would
        // pin the session to that peer.
        self.restart_repair_budget();
        if self.proof_walk_active() {
            self.proof_walk = (
                self.proof_walk_floor(),
                self.proof_walk_bytes() + u64::from(header.size),
            );
        }
        self.consensus.note_repaired_view_header(header, evidence);
        self.refresh_proof_walk_memory();
        self.persist_repaired_prefix();
        self.advance_head_over_journaled_run();
        self.offset_reservations_need_resync.set(true);
        RepairIngest::Handled
    }

    /// Conclude a repair stream: settle the commit floor at the serving
    /// peer's eviction point (everything below it is represented by this
    /// replica's recovered segments + offset files) and walk the repaired
    /// window through the normal commit path.
    pub async fn complete_repair(&mut self, config: &PartitionsConfig) -> RepairConclusion {
        if self.history_is_busy() {
            return RepairConclusion::InProgress;
        }
        let Some(mut session) = self.repair().copied() else {
            return RepairConclusion::Done;
        };
        if !consensus::repair_session_live(self.consensus())
            || self.consensus().view() != session.view
        {
            self.set_repair(None);
            return RepairConclusion::Done;
        }
        if self.proof_walk_over_budget() {
            let node_memory_exhausted = self
                .proof_walk_memory
                .as_ref()
                .is_some_and(crate::repair_memory::RepairMemoryReservation::exhausted);
            tracing::info!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = self.namespace().inner(),
                walk_bytes = self.proof_walk_bytes(),
                node_memory_exhausted,
                "unproven repair walk is past its memory budget, so state transfer takes the window"
            );
            self.set_repair(None);
            return RepairConclusion::FloorRefused {
                floor: self.consensus().commit_min(),
                to_op: session.commit_to_op,
            };
        }
        let journal = &self.log.journal().inner;
        // Apply a resident prefix normally instead of substituting the peer's
        // floor for operations recovered after boot.
        session.floor = session.floor.filter(|&floor| {
            !journal
                .repaired_window_shape(self.consensus().commit_min(), floor)
                .complete
        });
        self.persist_repaired_prefix();
        // With a prepare WAL every op in `(commit_min, head]` is resident, so a
        // floor the filter kept is above the head. The WAL grows only at
        // `head + 1` and the peer retains nothing at or below the floor, so
        // this floor can never become durable here and its refusal is final.
        if let Some(floor) = session.floor
            && self
                .persistence
                .as_ref()
                .is_some_and(|persistence| floor > persistence.head())
        {
            self.commit_journal(config).await;
            self.set_repair(None);
            return RepairConclusion::FloorRefused {
                floor,
                to_op: session.commit_to_op,
            };
        }
        // A floor at or below the live commit point is moot: it cannot move
        // `commit_min`, so nothing below it is skipped and the connection
        // check has no jump to guard. Verifying it could only refuse: below
        // `commit_to_op` the window never proved complete, because the ops
        // between the floor and `commit_min` are committed with their headers
        // evicted, and at `commit_to_op` the empty window refused outright.
        if let Some(floor) = session
            .floor
            .filter(|&floor| floor > self.consensus().commit_min())
            && let Some(conclusion) = self.settle_repair_floor(config, session, floor).await
        {
            return conclusion;
        }
        // Apply verified prefixes before the whole window is durable so a
        // checkpoint can reclaim WAL capacity for the remaining repair.
        let before = self.consensus().commit_min();
        self.commit_journal(config).await;
        let commit_min = self.consensus().commit_min();
        // Completion is decided HERE, not by the peer's served-through
        // claim: repair frames ride a lossy best-effort bus, so a stream
        // the peer fully served can still arrive with holes. Only a walk
        // that reached the requested frontier closes the session; anything
        // less keeps it armed and the stall retry re-requests the remains
        // (`commit_min + 1..`), converging over rounds.
        // The residency check starts at the LIVE commit point, not the
        // session's snapshotted one: delivering the suffix bodies is what
        // lets the group commit past `commit_to_op`, and the `commit_journal`
        // above then evicts exactly those headers. Judged from
        // `commit_to_op`, a fully successful repair would report itself
        // incomplete forever, pin the session, and block every later re-arm
        // until a view change. Ops at or below `commit_min` are committed and
        // applied, a monotone fact the flush cannot erase, so they need no
        // resident header to count as fetched.
        let fetch_complete = session.fetch_to_op <= session.commit_to_op
            || self
                .log
                .journal()
                .inner
                .repaired_window_shape(session.commit_to_op.max(commit_min), session.fetch_to_op)
                .complete;
        // A completed repair may vote in the next view at once, so the whole
        // window must be durable, also the part a history fence held back.
        let window_durable = self
            .persistence
            .as_ref()
            .is_none_or(|persistence| persistence.is_durable_through(session.fetch_to_op));
        let done = commit_min >= session.commit_to_op && fetch_complete && window_durable;
        if done {
            self.set_repair(None);
            self.transfer_rearm = None;
        }
        tracing::info!(
            target: "iggy.partitions.diag",
            plane = "partitions",
            namespace_raw = self.namespace().inner(),
            commit_min_before = before,
            commit_min_after = commit_min,
            commit_max = self.consensus().commit_max(),
            commit_to_op = session.commit_to_op,
            fetch_to_op = session.fetch_to_op,
            fetch_complete,
            done,
            "repair window commit walk finished"
        );
        if done {
            RepairConclusion::Done
        } else {
            RepairConclusion::InProgress
        }
    }

    /// Verify a repair floor above the live commit point and set it as the
    /// commit floor when the repaired window connects to what stands in below
    /// it. `Some` ends the repair with that conclusion.
    async fn settle_repair_floor(
        &mut self,
        config: &PartitionsConfig,
        session: RepairSession,
        floor: u64,
    ) -> Option<RepairConclusion> {
        // Offset continuity cannot certify that recovered bytes belong to
        // the adopted history. An evicted proof gap needs state transfer.
        // So does any jump past commands, which no machine would apply,
        // while a transfer carries the machines' snapshot.
        if self.consensus().view_log_unproven() || !self.state_machines.is_empty() {
            self.set_repair(None);
            return Some(RepairConclusion::FloorRefused {
                floor,
                to_op: session.commit_to_op,
            });
        }
        // A peer may have evicted past this replica's commit frontier;
        // an unclamped floor would drive commit_min above commit_max and
        // panic the next advance.
        let floor = floor.min(self.consensus().commit_max());
        // The floor claims "recovered durable state stands in below me".
        // Verify it: the served window must connect to the recovered
        // segments. A window starting above the durable end means ops
        // below the floor are neither locally durable nor repaired --
        // that gap is state-transfer territory, and accepting the floor
        // would silently serve a holed log. Refuse and stay gap-stopped:
        // a visible stall beats invisible loss.
        let durable_end = self.recovered_durable_offset;
        // Recovered bytes and an installed frontier both "stand in"
        // below the floor; a window connecting to either is whole. `None`
        // orders below every `Some`, so the join covers all four
        // combinations.
        let stand_in = durable_end
            .map(|durable| durable.saturating_add(1))
            .max(self.installed_frontier.map(u64::from));
        let committed_shape = self
            .log
            .journal()
            .inner
            .repaired_window_shape(floor, session.commit_to_op);
        let anchor = self.repair_window_anchor(floor, session.commit_to_op);
        let connected = match (anchor, stand_in) {
            (Some(anchor), Some(bound)) => anchor.base_offset <= bound,
            (Some(anchor), None) => anchor.base_offset == 0,
            // No batch above the floor, so nothing ties the floor to this
            // replica's offsets. The floor stands only while this journal
            // lacks an op up to the reported floor, and no shape of the
            // window above it shows that the ops the jump skips carried no
            // messages. Refused, the window goes to state transfer.
            (None, _) => false,
        };
        if connected {
            if floor > self.consensus().commit_min() {
                self.consensus().set_commit_floor(floor);
            }
        } else if let Some(conclusion) = self
            .refuse_disconnected_floor(
                config,
                session,
                floor,
                durable_end,
                anchor,
                committed_shape.complete,
            )
            .await
        {
            return Some(conclusion);
        }
        None
    }

    /// Judge a floor whose window may not connect to recovered durable state.
    ///
    /// `Some(FloorRefused)` once the refusal is final, `Some(InProgress)` while
    /// a frame still to come can land below the anchor and connect, or `None`
    /// when the walk below makes the floor moot and completion proceeds as
    /// without one.
    async fn refuse_disconnected_floor(
        &mut self,
        config: &PartitionsConfig,
        session: RepairSession,
        floor: u64,
        durable_end: Option<u64>,
        anchor: Option<RepairAnchor>,
        window_complete: bool,
    ) -> Option<RepairConclusion> {
        self.commit_journal(config).await;
        // Ops this replica already held can carry the walk past the floor.
        // Under lazy flush their headers stay resident, so the leading edge
        // below would read as resident and refuse a floor that no longer
        // moves `commit_min`, spending a state transfer on nothing. Judged by
        // the peer's unclamped floor: one clamped down to `commit_max` still
        // names ops the peer evicted.
        if session
            .floor
            .is_some_and(|raw_floor| self.consensus().commit_min() >= raw_floor)
        {
            return None;
        }
        let leading_edge_resident = self.repair_leading_edge_resident(floor, anchor);
        // Definitive once the window, or its leading edge `(floor, anchor.op)`,
        // is resident: until then a frame still to come can land below the
        // anchor and connect. The leading edge suffices because the primary
        // assigns offsets in op order.
        if window_complete || leading_edge_resident {
            let reason = if window_complete {
                "whole_window"
            } else {
                "leading_edge"
            };
            tracing::error!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = self.namespace().inner(),
                floor,
                reported_floor = ?session.floor,
                commit_to_op = session.commit_to_op,
                anchor_op = ?anchor.map(|anchor| anchor.op),
                anchor_base_offset = ?anchor.map(|anchor| anchor.base_offset),
                reason,
                recovered_durable_offset = ?durable_end,
                "refusing commit floor: repaired window does not connect \
                 to recovered durable state (needs state transfer)"
            );
            self.set_repair(None);
            return Some(RepairConclusion::FloorRefused {
                floor,
                to_op: session.commit_to_op,
            });
        }
        tracing::warn!(
            target: "iggy.partitions.diag",
            plane = "partitions",
            namespace_raw = self.namespace().inner(),
            floor,
            commit_to_op = session.commit_to_op,
            anchor_op = ?anchor.map(|anchor| anchor.op),
            anchor_base_offset = ?anchor.map(|anchor| anchor.base_offset),
            recovered_durable_offset = ?durable_end,
            "commit floor does not connect yet; repairing below the anchor"
        );
        Some(RepairConclusion::InProgress)
    }

    /// Whether another bounded repair response can fit before checkpointing.
    /// Unproven histories and unresolved floors must fetch before they can
    /// apply a prefix, so WAL backpressure must not stop their proof walks.
    #[must_use]
    pub fn repair_fetch_ready(&self) -> bool {
        self.view_fenced()
            || self.consensus.has_untrusted_log()
            || self.consensus.view_log_unproven()
            || self.consensus.commit_min() >= self.consensus.commit_max()
            || self.repair().is_some_and(|session| {
                session
                    .floor
                    .is_some_and(|floor| floor > self.consensus.commit_min())
            })
            || self.persistence.as_ref().is_none_or(|persistence| {
                persistence.has_capacity(journal::partition_journal::PREPARE_BYTES_MAX)
            })
    }

    /// Where the next pull of the repair window starts: past the resident
    /// prefix above a floor that still holds the walk, else past the held run
    /// above `commit_min`. `None` without a session.
    ///
    /// A held walk never moves `commit_min`, so pulling from it re-serves the
    /// same first chunk forever while the rest of the window stays absent.
    #[must_use]
    pub fn repair_pull_from(&self) -> Option<u64> {
        let session = self.repair()?;
        let commit_min = self.consensus().commit_min();
        let journal = &self.log.journal().inner;
        let Some(floor) = session.floor.filter(|&floor| floor > commit_min) else {
            return Some(journal.held_through(commit_min).saturating_add(1));
        };
        let mut op = floor.saturating_add(1);
        while op <= session.fetch_to_op && journal.holds_op(op) {
            op += 1;
        }
        Some(op)
    }

    /// Whether a repair request may leave out the ops that this replica holds.
    /// A donor serves a window from its bottom up, and a normal replica with a
    /// proven view log drops a repaired frame that it holds. A parked view log
    /// with a blank head takes the header of such a frame, so it keeps them.
    #[must_use]
    pub fn repair_skips_held_ops(&self) -> bool {
        let consensus = self.consensus();
        consensus.is_normal()
            && !consensus.view_log_unproven()
            && consensus
                .with_pending_view_log(|pending| {
                    pending
                        .headers
                        .first()
                        .is_some_and(|head| dvc_header_kind(head) == DvcHeaderKind::Valid)
                })
                .unwrap_or(true)
    }

    /// The last op of a repair request that starts at `from_op` and may reach
    /// `to_op`: the end of the run of missing ops there, when
    /// [`Self::repair_skips_held_ops`].
    #[must_use]
    pub fn repair_request_to_op(&self, from_op: u64, to_op: u64) -> u64 {
        let journal = &self.log.journal().inner;
        if from_op >= to_op || !self.repair_skips_held_ops() || journal.holds_op(from_op) {
            return to_op;
        }
        journal
            .held_from(from_op + 1)
            .filter(|&held| held <= to_op)
            .map_or(to_op, |held| held - 1)
    }

    /// Whether the prepares of this backup still arrive in order: no op
    /// arrived past a missing one, neither held in the journal nor dropped by
    /// the gap check, so the missing op may still be on its way.
    #[must_use]
    pub fn receives_prepares_in_order(&self) -> bool {
        let journal = &self.log.journal().inner;
        let commit_min = self.consensus().commit_min();
        self.prepare_gap_skipped_op.get() <= commit_min
            && journal
                .last_op()
                .is_none_or(|last| last <= journal.held_through(commit_min))
    }

    /// Whether this backup may leave the ops it lacks to the replication flow
    /// of its primary, see [`crate::IggyPartitions::primary_replays_missing_ops`].
    /// Only a stream that still arrives in order qualifies: an op that it
    /// skipped was lost on the way, and repair finds it at any peer. A pending
    /// view proof, a fence or a floor that holds the walk keeps its repair
    /// too, since the flow replays only the ops past the held prefix.
    #[must_use]
    pub fn may_leave_repair_to_primary(&self) -> bool {
        let commit_min = self.consensus.commit_min();
        self.consensus.is_normal()
            && !self.view_fenced()
            && self.consensus.view_log_repair_op().is_none()
            && self
                .repair()
                .is_none_or(|session| session.floor.is_none_or(|floor| floor <= commit_min))
            && self.receives_prepares_in_order()
    }

    /// The next chunk to pull right after a `RepairDone` while a floor holds
    /// the walk, or `None` when the resident prefix has not grown since the
    /// last such pull or reaches past `fetch_to_op`. A returned chunk is
    /// recorded in the session's `floor_pulled_from`, so the same start is
    /// never returned twice.
    #[must_use]
    pub fn next_floor_pull(&mut self) -> Option<u64> {
        let commit_min = self.consensus().commit_min();
        let from_op = self.repair_pull_from()?;
        let session = self.repair_mut()?;
        let floor_pending = session.floor.is_some_and(|floor| floor > commit_min);
        if !floor_pending || from_op > session.fetch_to_op || from_op <= session.floor_pulled_from {
            return None;
        }
        session.floor_pulled_from = from_op;
        Some(from_op)
    }

    /// Record what the repair request about to go out for `from_op` to `to_op`
    /// asks for: those ops, or the window below the hole that the proof walk
    /// waits on. Returns the highest op held below that hole, where the window
    /// starts. A donor serves a window from its bottom up to a disk byte
    /// budget, so a window that starts at held ops gets them again on every
    /// round and never reaches the hole.
    pub fn note_requested_ops(&self, from_op: u64, to_op: u64) -> Option<u64> {
        let Some(hole) = self.consensus().view_log_repair_op() else {
            self.requested_ops.set(RequestedOps::run(from_op, to_op));
            return None;
        };
        let held_below = self.log.journal().inner.held_below(hole);
        self.requested_ops
            .set(if self.consensus().view_log_entry_proven(hole) {
                RequestedOps::run(hole, to_op.max(hole))
            } else {
                RequestedOps::below_hole(hole, held_below)
            });
        held_below
    }

    /// The unproven hole to pull again right after a `RepairDone` when the
    /// walk gained ops below it since the last request, or `None`. The next
    /// window then starts above them. A round that brought nothing leaves the
    /// hole to the retry timer.
    #[must_use]
    pub fn next_proof_walk_pull(&self) -> Option<u64> {
        let hole = self
            .consensus()
            .view_log_repair_op()
            .filter(|&hole| !self.consensus().view_log_entry_proven(hole))?;
        let window = RequestedOps::below_hole(hole, self.log.journal().inner.held_below(hole));
        (window != self.requested_ops.get()).then_some(hole)
    }

    /// The lowest resident `SendMessages` batch in `(floor, commit_to_op]`:
    /// where the repair window begins in offset space.
    ///
    /// Read from the journal rather than tracked per session. A batch at or
    /// below the floor is not what the floor claims recovered state stands in
    /// for, and a batch resident from an earlier session or the boot WAL
    /// counts as much as one repaired now.
    pub(super) fn repair_window_anchor(
        &self,
        floor: u64,
        commit_to_op: u64,
    ) -> Option<RepairAnchor> {
        let from = floor.checked_add(1)?;
        let (op, entry) = self
            .log
            .journal()
            .inner
            .lowest_resident_send_in(from..=commit_to_op)?;
        let placed = entry
            .as_slice()
            .get(size_of::<PrepareHeader>()..)
            .is_some_and(placement::is_placed);
        if placed && self.keeps_long_term_log() {
            // A placed batch's own checksum covers its header, so its check
            // does here what the batch checksum does for a whole batch.
            let batch = decode_prepare_batch(entry.as_slice())
                .inspect_err(|error| {
                    tracing::warn!(
                        target: "iggy.partitions.diag",
                        plane = "partitions",
                        namespace_raw = self.namespace().inner(),
                        op,
                        %error,
                        "resident placed batch fails its checks; the window has no anchor"
                    );
                })
                .ok()?;
            return Some(RepairAnchor {
                op,
                base_offset: batch.header.base_offset,
            });
        }
        // The batch checksum covers `base_offset` and hashes only each frame's
        // stored checksum, so a corrupt header still yields no anchor and the
        // floor is refused, without hashing every message body.
        let batch = decode_prepare_slice_trusted(entry.as_slice())
            .inspect_err(|error| {
                tracing::warn!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    namespace_raw = self.namespace().inner(),
                    op,
                    %error,
                    "resident repair batch does not decode; the window has no anchor"
                );
            })
            .ok()?;
        let batch_checksum = batch.header.checksum_for_blob(batch.blob());
        if batch_checksum != batch.header.batch_checksum {
            tracing::warn!(
                target: "iggy.partitions.diag",
                plane = "partitions",
                namespace_raw = self.namespace().inner(),
                op,
                stored = batch.header.batch_checksum,
                computed = batch_checksum,
                "resident repair batch fails its batch checksum; the window has no anchor"
            );
            return None;
        }
        Some(RepairAnchor {
            op,
            base_offset: batch.header.base_offset,
        })
    }

    /// Whether every op in `(floor, anchor.op)` is resident, so no frame still
    /// to come can land below the anchor.
    fn repair_leading_edge_resident(&self, floor: u64, anchor: Option<RepairAnchor>) -> bool {
        anchor.is_some_and(|anchor| {
            self.log
                .journal()
                .inner
                .repaired_window_shape(floor, anchor.op.saturating_sub(1))
                .complete
        })
    }

    /// Journal a repaired `SendMessages` prepare, preserving its embedded
    /// batch stamps. A stored prepare was stamped by `append_messages` on
    /// the serving replica BEFORE it was journaled, so its `base_offset` /
    /// `base_timestamp` / `batch_checksum` are the canonical values every
    /// replica agreed on. Re-stamping from this replica's dirty counter
    /// (what the live path does) mints a second copy of the window at
    /// fresh offsets whenever recovered segments already hold the
    /// originals: the counter sits at the recovered durable END, not at
    /// the op's position in history.
    pub(super) async fn append_repaired_send_messages(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> Result<(), IggyError> {
        self.append_stored_send_messages(message, None).await
    }

    pub(super) async fn append_stored_send_messages(
        &mut self,
        message: Message<PrepareHeader>,
        recovered: Option<&PartitionPersistence>,
    ) -> Result<(), IggyError> {
        let write_lock = self.write_lock.clone();
        let _guard = write_lock.lock().await;
        let header = message.header();
        if !self.prepare_history_available(header) {
            return Err(IggyError::HistoryUnavailable);
        }
        let batch = if let Some(wal) = recovered
            && wal.segment_reference(header.op).is_some()
        {
            self.check_received_batch(header.op, decode_prepare_batch_trusted(message.as_slice())?)?
        } else {
            self.decode_received_batch(&message)?
        };
        let _: Frozen<4096> = self
            .append_canonical_send_messages(message, batch.header)
            .await?;
        Ok(())
    }

    /// Journal a `SendMessages` prepare at the offsets its batch carries: a
    /// repaired op, or a live op that fills a hole below ops repair journaled.
    /// The dirty offset only grows, so a fill below it leaves it in place. The
    /// caller holds the write lock.
    pub(super) async fn append_canonical_send_messages(
        &mut self,
        message: Message<PrepareHeader>,
        batch: BatchHeader,
    ) -> Result<Frozen<4096>, IggyError> {
        let (base_timestamp, total_size, message_count) = (
            batch.base_timestamp,
            prepare_body_length(&message),
            batch.message_count,
        );
        let last_offset = checked_batch_last_offset(&batch)?;
        let dirty = self.dirty_offset.load(Ordering::Relaxed);

        let segment_index = self.log.segments().len() - 1;
        let current_position = self.log.segments()[segment_index].current_position;
        let next_position = current_position
            .checked_add(total_size)
            .ok_or(IggyError::CannotAppendMessage)?;

        let mut journal_info = self.log.journal().info;
        journal_info.messages_count = journal_info
            .messages_count
            .checked_add(message_count)
            .ok_or(IggyError::CannotAppendMessage)?;
        journal_info.size = IggyByteSize::from(
            journal_info
                .size
                .as_bytes_u64()
                .checked_add(total_size)
                .ok_or(IggyError::CannotAppendMessage)?,
        );
        journal_info.current_offset = last_offset;
        if journal_info.first_timestamp == 0 {
            journal_info.first_timestamp = base_timestamp;
        }
        journal_info.end_timestamp = base_timestamp;
        journal_info.max_timestamp = journal_info.max_timestamp.max(base_timestamp);

        let frozen = message.into_frozen();
        self.journal_append(frozen.clone()).await?;

        self.note_append_live();
        self.dirty_offset
            .store(dirty.max(last_offset), Ordering::Relaxed);
        self.log.segments_mut()[segment_index].current_position = next_position;
        self.log.journal_mut().info = journal_info;
        Ok(frozen)
    }

    /// Retirement requests name sessions rather than histories; their prepares
    /// carry this partition's incarnation. A lifecycle fence names its
    /// incarnation in its body, which admission checks.
    pub(super) fn request_history_available(&self, header: &RoutedRequestHeader) -> bool {
        header.operation == Operation::RetireSession
            || header.operation.is_partition_lifecycle()
            || (header.partition_incarnation == self.created_revision() && !self.history_deleted())
    }

    pub(super) const fn prepare_history_available(&self, header: &PrepareHeader) -> bool {
        header.partition_incarnation == self.created_revision()
            && (matches!(header.operation, Operation::RetireSession) || !self.history_deleted())
    }

    pub(super) async fn send_prepare_ok(&self, header: &PrepareHeader) -> bool {
        if self.fatal.is_some() || self.materialization_missing {
            return false;
        }
        // An ack above an unproven window can be wiped when the window turns out
        // to break; the primary's retransmit re-drives it once the fence lifts.
        if self.view_fenced() {
            return false;
        }
        // Durable-before-send: a PrepareOk implies this replica's
        // (view, log_view), so it must not leave until they are durable, or a
        // crash could recover an older view than the one this ack helped
        // commit in, losing a committed op. Mirrors the view-change dispatch
        // gate; withhold on persist failure and let the prepare retransmit
        // (backup) or `retry_local_write` (primary) re-drive the ack once a
        // later persist succeeds.
        if (self.consensus.replica_count() > 1 || self.persistence.is_some())
            && !self.register_rebuilt_ack(header)
        {
            let _: bool = self.ensure_wal_view();
            return false;
        }
        if !self.persist_superblock_if_needed().await {
            if self.persistence.is_some() || self.io_notifier.borrow().is_some() {
                let _: Option<PrepareHeader> = self
                    .pending_persisted_acks
                    .borrow_mut()
                    .insert(header.op, *header);
            }
            return false;
        }
        // `VsrAction::RetransmitPrepares` reads from `self.log.journal`.
        // Both `SendMessages` (via `append_send_messages_to_journal`) and
        // consumer-offset ops (via `apply_replicated_operation`) append
        // to that journal before `send_prepare_ok` fires, so every op
        // that reaches here is journal-backed and ACKs as durable.
        self.record_acknowledged_op(header.op);
        send_prepare_ok_common(self.consensus(), header, true).await
    }

    /// The header of the prepare this replica applied at `op`, while the journal
    /// still holds it: the `applied_at` of
    /// [`VsrConsensus::contradicts_applied_log`](consensus::VsrConsensus::contradicts_applied_log).
    ///
    /// This journal keeps no snapshot floor. At or below `commit_min` it holds
    /// what the walk applied, resident until a flush and then in the repair ring
    /// until retention drops it, and the checkpoint prepare a boot or a state
    /// transfer restored at its commit point (a transfer clears every older
    /// entry). A repair floor jump, possible only without a prepare WAL, leaves
    /// entries the walk skipped below the floor; the view log was proven before
    /// the jump, so they are the committed ones. Ingest refuses every op at or
    /// below `commit_min`, so nothing replaces an entry there.
    #[must_use]
    pub fn applied_header(&self, op: u64) -> Option<PrepareHeader> {
        self.log.journal().inner.repair_header(op)
    }
}
