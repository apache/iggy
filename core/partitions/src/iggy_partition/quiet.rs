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

//! When the shard tick can skip a partition.
//!
//! The tick visits only the partitions that are awake. A visit of a quiet
//! partition does nothing, so the tick lets it sleep until its next timeout.
//! The contract has two halves:
//!
//! - [`IggyPartition::quiet_until`] supplies the logical tick deadline. The
//!   shard also checks the monotonic deadlines for replay, probes and lag.
//!   Either clock can wake a partition.
//! - Whatever ends that state reaches the partition through
//!   [`crate::IggyPartitions`], whose accessors wake it. Work that a task
//!   outside the pump finishes (the WAL writer, an I/O job, a transfer)
//!   starts through such an accessor too, and the partition is not quiet
//!   while that work is in flight.
//!
//! A live repair, transfer, view change, held vote or pending I/O keeps
//! the partition awake. A missing copy can wait for its source asleep.
//! A failed retention unlink and any eviction waiting on it sleep until its retry deadline.

use super::IggyPartition;
use crate::GaugeShare;
use consensus::{Consensus, Sequencer, StateTransferStage};
use iggy_common::ConsumerKind;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The tick of the shard clock before which a shard tick has nothing to
    /// do here, `u64::MAX` when no timeout runs. `None` when the next tick
    /// can have work.
    ///
    /// The shard also checks the tombstone, the placement report and the
    /// monotonic deadlines for replication and member lag.
    #[must_use]
    pub fn quiet_until(&self) -> Option<u64> {
        let waiting = self.materialization_missing
            && self.consensus.state_transfer_stage() == StateTransferStage::AwaitingTarget
            && self.transfer_rearm.is_some();
        if !self.consensus_is_settled(waiting)
            || !self.recovery_is_idle(waiting)
            || !self.storage_is_idle()
            || !self.gauges_are_level()
        {
            return None;
        }
        let mut deadline = self.consensus.next_timer_deadline()?;
        if let Some(rearm) = self.transfer_rearm
            && rearm.retry_at > self.consensus.tick_clock().now()
        {
            deadline = deadline.min(rearm.retry_at);
        }
        Some(
            self.retention_retry_deadline()
                .map_or(deadline, |retry| deadline.min(retry)),
        )
    }

    /// The levels this partition adds to the shard gauges that count
    /// sleeping partitions too.
    pub(crate) fn gauge_share(&self) -> GaugeShare {
        let (wal_disk_bytes, wal_retained_bytes) = self
            .persistence
            .as_ref()
            .map_or((0, 0), |persistence| persistence.disk_and_retained_bytes());
        let wal_reload_bytes = self
            .persistence
            .as_ref()
            .map_or(0, |persistence| persistence.reload_bytes());
        let (repair_ring_entries, repair_ring_bytes) = self.repair_ring_occupancy();
        let (poll_window_offsets, poll_window_bytes) = self.log.journal().inner.window_occupancy();
        let (stored_segments_missing, stored_segments_diverged) = self.stored_segment_findings();
        let live = !self.io_active.is_retiring();
        let recovering = self.consensus.is_storage_recovering();
        GaugeShare {
            storage_recovering: usize::from(live && recovering),
            recovery_backlog: usize::from(live && (recovering || self.materialization_missing)),
            failover_pending: usize::from(
                live && (self.consensus.votes_to_leave_view()
                    || self.consensus.view_change_in_flight()
                    || self.primary_transfer_pending()
                    || self.consensus.heartbeat_timed_out()),
            ),
            wal_disk_bytes,
            wal_retained_bytes,
            wal_reload_bytes,
            repair_ring_entries,
            repair_ring_bytes,
            poll_window_offsets,
            poll_window_bytes,
            stored_segments_missing,
            stored_segments_diverged,
        }
    }

    /// Normal status with no pending commit, view persist or queued request.
    fn consensus_is_settled(&self, waiting: bool) -> bool {
        let consensus = &self.consensus;
        let commit = consensus.commit_max();
        self.fatal.is_none()
            && consensus.is_normal()
            && (waiting || consensus.state_transfer_stage() == StateTransferStage::Idle)
            && !consensus.has_untrusted_log()
            // A missing copy cannot prove the adopted log until the transfer runs.
            && (waiting || (!consensus.is_storage_recovering() && !consensus.view_log_unproven()))
            && !consensus.is_primary_elect()
            && !consensus.needs_superblock_persist()
            && (waiting
                || (consensus.commit_min() == commit
                    && consensus.sequencer().current_sequence() == commit))
            && consensus.with_pipeline(|pipeline| pipeline.request_head().is_none())
    }

    /// No repair, transfer, fence or rebuild, which the tick drives by
    /// counting its visits, and no memory of a proof walk, which the next
    /// visit hands back to the node.
    fn recovery_is_idle(&self, waiting: bool) -> bool {
        (waiting || (!self.materialization_missing && self.transfer_rearm.is_none()))
            && self.repair.is_none()
            && self.transfer.is_none()
            && !self.view_fenced()
            && !self.holds_transfer_tail_lease()
            && self.gap_ticks.get() == 0
            && self
                .proof_walk_memory
                .as_ref()
                .is_none_or(|memory| memory.bytes() == 0)
    }

    /// No work for the I/O lane, the WAL writer or the superblock, and none
    /// that the tick starts for them.
    fn storage_is_idle(&self) -> bool {
        self.io_active.is_idle()
            && !self.has_lane_work()
            && self.maintenance.is_idle_except_retention_and_eviction()
            && self.superblock_running.get().is_none()
            && self.superblock_write_failures.get() == 0
            && self.persistence.as_ref().is_none_or(|persistence| {
                persistence.is_quiescent()
                    && !persistence.checkpoint_pending()
                    && persistence.failure().is_none()
                    // drive_persistence cannot certify a missing log before install.
                    && (self.materialization_missing
                        || persistence.certified_log_view() == Some(self.consensus.log_view()))
            })
            && !self.needs_persistence_checkpoint()
            && !self.needs_offset_reservation_extension()
            && !self.any_consumer_offset_capacity_uncertain()
    }

    /// The shard counts these states over the partitions it visits, so a
    /// partition in one of them stays awake to be counted.
    fn gauges_are_level(&self) -> bool {
        !self.owes_session_retirement()
            && self.prepare_gap_drops.get() == 0
            && ConsumerKind::ALL
                .into_iter()
                .all(|kind| self.stranded_consumer_offset_count(kind) == 0)
    }
}
