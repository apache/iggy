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
    CommitPhase, CommitStep, IggyPartition, JournaledMessages, MaterializationPhase,
    MaterializationStep, NoAckPhase, NoAckStep, PartitionShutdownPhase, PendingCheckpoint,
    PendingPartitionTransition, QuarantinePhase, SuperblockIntent, deferred_view_order,
    prepare_is_linked, prepare_is_placed,
};
use crate::PartitionsConfig;
use crate::migration_import::mark_import_resumption;
use crate::placed_read::prepare_allocation;
use crate::poll_plan::PartitionDirResolution;
use crate::state_transfer::{PartitionTransferUnavailable, TransferPlanSlot};
use crate::types::{COMMIT_WALK_OPS_MAX, FatalCommit};
use consensus::Consensus;
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{ConsumerKind, IggyError};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::send_messages::{decode_prepare_batch_trusted, stamp_prepare_for_persistence};
use server_common::sharding::IggyNamespace;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tracing::{debug, warn};

/// How long a primary transfer waits for the prepares in the pipeline to
/// commit. The transfer refuses new requests meanwhile, and a starved primary
/// commits late. Past the wait, the view change leaves the prepares to the next
/// primary, as a failover does, and a client sends the same request there.
const PRIMARY_TRANSFER_PIPELINE_WAIT: Duration = Duration::from_millis(500);

/// Why a deferred primary transfer ends without a view change.
#[derive(Debug, Clone, Copy)]
pub enum TransferCancel {
    /// The shard asked for it.
    Requested,
    /// A view frame waits for the history writes to drain.
    ViewFrame,
    /// A view change cuts the log of this replica.
    ViewTruncation,
    /// The grant expired, or the partition no longer matches it.
    NotCurrent,
    /// The link to the target went down.
    TargetDown,
    /// The partition drains for a replica move, or the cut of one is open.
    MoveDrain,
    /// The I/O work of the partition failed.
    IoFailure,
    /// A state transfer replaces the history of this replica.
    StateInstall,
    /// The partition goes into quarantine.
    Quarantine,
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) async fn stamp_and_append_messages(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> Result<JournaledMessages, IggyError> {
        let header = *message.header();
        if header.operation != Operation::SendMessages {
            return Err(IggyError::CannotAppendMessage);
        }
        if self.linked || (self.migration_import && prepare_is_linked(&message)) {
            return self.append_linked_messages(message).await;
        }

        // Only here: this is the only path that mints. A backup re-stamps what
        // the primary sends (`append_received_send_messages_to_journal`) and
        // must follow it exactly, so raising ITS counter would fork the group.
        let dirty_offset = if self.offset_space.append_live {
            self.dirty_offset
                .load(Ordering::Relaxed)
                .checked_add(1)
                .ok_or(IggyError::CannotAppendMessage)?
        } else {
            0
        };

        // Reuse the prepare's monotonic timestamp, assigned once by the primary
        // in `project()` (`next_monotonic_timestamp`) and replicated verbatim to
        // every backup. Sourcing it here instead of a fresh local `now()` makes
        // the persisted `base_timestamp` (and the `batch_checksum` derived from
        // it) byte-identical across replicas. A local `now()` diverges per node.
        let batch_timestamp = header.timestamp;
        if !self.holds_batches_of(prepare_is_placed(&message)) {
            return Err(IggyError::CannotAppendMessage);
        }
        let resumes_at = self.import_fence_resumes_at(dirty_offset);
        let (mut message, mut batch, batch_messages_count) = stamp_prepare_for_persistence(
            message,
            resumes_at.unwrap_or(dirty_offset),
            batch_timestamp,
        )
        .map_err(|_| IggyError::CannotAppendMessage)?;
        if resumes_at.is_some() {
            batch = mark_import_resumption(&mut message, dirty_offset)?;
        }

        debug_assert_eq!(batch.message_count, batch_messages_count);
        self.append_stamped_messages(message, batch).await
    }

    /// Journal the batch of a linked prepare this primary sequenced, at the
    /// offsets and with the timestamps the batch carries. Admission checked
    /// that the batch continues the log, and this replica has journaled
    /// nothing since.
    async fn append_linked_messages(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> Result<JournaledMessages, IggyError> {
        let batch = decode_prepare_batch_trusted(message.as_slice())
            .map_err(|_| IggyError::CannotAppendMessage)?;
        let Some(start) = batch.linked else {
            return Err(IggyError::CannotAppendMessage);
        };
        if batch.placement.is_some()
            || !Self::linked_batch_continues_log(
                start,
                batch.header.base_offset,
                self.mint_frontier(),
            )
        {
            return Err(IggyError::CannotAppendMessage);
        }
        self.append_stamped_messages(message, batch.header).await
    }

    #[must_use]
    pub(crate) const fn namespace(&self) -> IggyNamespace {
        IggyNamespace::from_raw(self.consensus.group())
    }

    /// The process-unique identity of this partition owner, which its I/O
    /// identities carry.
    #[must_use]
    pub const fn incarnation(&self) -> crate::PartitionIncarnation {
        self.incarnation
    }

    pub(crate) fn set_io_notifier(&self, notifier: crate::PartitionIoNotifier, bytes_max: usize) {
        self.io_bytes_max.set(bytes_max);
        *self.io_notifier.borrow_mut() = Some(notifier);
        self.notify_io();
    }

    /// Wake this incarnation's dispatcher, if one is installed.
    pub fn notify_io(&self) {
        let notifier = self.io_notifier.borrow().clone();
        if let Some(notifier) = notifier {
            notifier(self.namespace(), self.incarnation);
        }
    }

    /// [`Self::notify_io`] for a detached task that outlives this borrow.
    pub(crate) fn io_wake(&self) -> impl Fn() + 'static {
        let notifier = self.io_notifier.borrow().clone();
        let (namespace, incarnation) = (self.namespace(), self.incarnation);
        move || {
            if let Some(notifier) = &notifier {
                notifier(namespace, incarnation);
            }
        }
    }

    /// Whether the I/O lane must run this partition again: an interrupted
    /// lane while a shutdown runs that is not complete, otherwise an idle
    /// lane with work.
    #[must_use]
    pub fn needs_io_retry(&self) -> bool {
        if self.io_active.is_interrupted() {
            // File resources stay pinned while the WAL drain still needs deadline probes.
            return self
                .maintenance
                .shutdown
                .is_some_and(|phase| phase != PartitionShutdownPhase::Complete);
        }
        if self.io_active.inline_kind().is_some() {
            return !self.io_active.driving_inline();
        }
        self.io_active.get().is_none() && self.has_lane_work()
    }

    /// Work that only a turn of the I/O lane moves.
    pub(super) fn has_lane_work(&self) -> bool {
        self.pending_commit.is_some()
            || self.materialization.is_some()
            || self.transition.is_some()
            || !self.deferred_views.is_empty()
            || self.superblock_intent.get().is_some()
            || self.pending_wire_actions.borrow().is_some()
            || !self.pending_persisted_acks.borrow().is_empty()
            || !self.no_ack.is_empty()
            || self.maintenance.flush_through.is_some()
            || self.maintenance.checkpoint.is_some()
            || self.retention_lane_pending()
            || self.eviction_needs_turn()
            || self.tiering_can_run()
            || self
                .maintenance
                .shutdown
                .is_some_and(|phase| phase != PartitionShutdownPhase::Complete)
            || self.queued_requests_ready()
    }

    /// Whether a selected commit still runs on the I/O lane.
    #[must_use]
    pub const fn has_pending_commit(&self) -> bool {
        self.pending_commit.is_some()
    }

    /// Whether a retiring lane, a deferred view change, an install or a
    /// quarantine can still change the history that reads see. Local expiry
    /// may already have unlinked the front that the owner has yet to retire.
    #[must_use]
    pub fn read_history_is_changing(&self) -> bool {
        self.io_active.is_retiring()
            || self.local_expiry_pending()
            || !self.deferred_views.is_empty()
            || matches!(
                self.transition,
                Some(
                    PendingPartitionTransition::Install(_)
                        | PendingPartitionTransition::Quarantine { .. }
                )
            )
    }

    /// Whether history work or an accepted `NoAck` request must settle first.
    pub fn history_is_busy(&self) -> bool {
        self.history_writes_pending() || !self.no_ack.is_empty()
    }

    pub(crate) fn install_local_offset_count(&self) -> usize {
        self.maintenance.install_offset_origin.unwrap_or_else(|| {
            ConsumerKind::ALL
                .into_iter()
                .map(|kind| self.durable_consumer_offsets.count(kind))
                .sum()
        })
    }

    pub(crate) fn preserve_install_offset_count(&mut self) {
        if self.maintenance.install_offset_origin.is_none() {
            self.maintenance.install_offset_origin = Some(self.install_local_offset_count());
        }
    }

    pub(crate) fn clear_install_offset_count(&mut self) {
        if self.maintenance.install_offset_origin.is_some() {
            self.maintenance.install_offset_origin = None;
            self.maintenance.release_if_idle();
        }
    }

    pub(crate) fn discarded_install_op_floor(&self) -> u64 {
        self.maintenance.discarded_install_op_floor
    }

    pub(crate) fn retain_discarded_install_op(&mut self, op: u64) {
        if op > self.discarded_install_op_floor() {
            self.maintenance.discarded_install_op_floor = op;
        }
    }

    pub(crate) fn clear_discarded_install_op_through(&mut self, op: u64) {
        let floor = self.discarded_install_op_floor();
        if floor != 0 && floor <= op {
            self.maintenance.discarded_install_op_floor = 0;
            self.maintenance.release_if_idle();
        }
    }

    /// Whether a writer or transition still owns the current history.
    pub fn history_writes_pending(&self) -> bool {
        self.io_active.get().is_some()
            || self.io_active.is_retiring()
            || self.pending_commit.is_some()
            || self.materialization.is_some()
            || self.maintenance.flush_drain.is_some()
            // A flush parked behind apply holds no files. View changes and
            // repair must still be able to supply the history it is waiting on.
            || self
                .maintenance
                .flush_through
                .is_some_and(|through| through <= self.consensus.commit_min())
            || self.no_ack.front().is_some_and(|head| {
                !matches!(
                    head.phase,
                    NoAckPhase::Validate | NoAckPhase::OffsetReady(_)
                )
            })
            || self.transition.is_some()
    }

    /// Fence new admission while accepted history work drains for this grant,
    /// and the prepares in the pipeline for `PRIMARY_TRANSFER_PIPELINE_WAIT`
    /// at most. Refusal leaves the current history owner unchanged.
    pub fn defer_primary_transfer(&mut self, request: crate::PreparedPrimaryTransfer) -> bool {
        if self.transition.is_some()
            || !self.deferred_views.is_empty()
            || self.primary_transfer_refusal(&request).is_some()
            // A cut journaled above the commit point was proposed in a
            // drain, which each lane turn checks, so only a grant scans the
            // journal for one.
            || self.open_cut().is_some()
        {
            return false;
        }
        let pipeline_until =
            self.consensus.message_bus().monotonic_now() + PRIMARY_TRANSFER_PIPELINE_WAIT;
        self.transition = Some(PendingPartitionTransition::PrimaryTransfer {
            request: Box::new(request),
            pipeline_until,
            drain: None,
        });
        self.notify_io();
        true
    }

    /// Only the pump can cancel the receiver. Keep its lease until even
    /// detached reads and writes have stopped using the partition files.
    pub fn cancel_retired_transfer(&mut self) {
        if !self.io_active.is_retiring() {
            return;
        }
        self.transfer_rearm = None;
        if self.io_active.has_work() {
            if let Some(session) = self.transfer_mut() {
                session.scan = None;
                session.spill = None;
                session.seed = None;
            }
            return;
        }
        self.transfer = None;
        if matches!(
            self.transition,
            Some(PendingPartitionTransition::Install(_))
        ) {
            self.transition = None;
        }
    }

    /// Whether a deferred primary transfer still waits for its drain.
    #[must_use]
    pub const fn primary_transfer_pending(&self) -> bool {
        matches!(
            self.transition,
            Some(PendingPartitionTransition::PrimaryTransfer { .. })
        )
    }

    /// Whether this primary refuses a transfer only until it applies the start
    /// of its view and commits up to its recovery barrier, as a new primary
    /// does once a write quorum acknowledges those ops.
    #[must_use]
    pub fn view_start_refuses_transfer(&self) -> bool {
        self.consensus.is_primary()
            && self.consensus.is_normal()
            && !self.consensus.has_ceded_primaryship()
            && (!self.consensus.applied_view_start()
                || self.consensus.commit_max() < self.consensus.recovery_barrier())
    }

    /// Why the partition refuses the transfer of `request` now, `None` while
    /// it can start.
    fn primary_transfer_refusal(
        &self,
        request: &crate::PreparedPrimaryTransfer,
    ) -> Option<TransferCancel> {
        let current = request.is_active_at(self.consensus.message_bus().monotonic_now())
            && request.created_revision == self.created_revision()
            // A grant computed before a move names a view of the old voter set.
            && request.configuration_epoch == self.consensus.configuration_epoch()
            && request.expected_view == self.consensus.view()
            // A fenced backup refuses prepares while the primary keeps
            // committing, so its drain stalls until the grant expires.
            && self.consensus.is_primary()
            && self
                .consensus
                .members()
                .member(request.target)
                .is_some_and(|target| target != self.consensus.primary_index(self.consensus.view()))
            && self.consensus.is_normal()
            && !self.consensus.has_ceded_primaryship()
            && !self.consensus.is_transferring()
            && !self.consensus.view_log_unproven()
            // The same proofs `request_primary_transfer` needs, so the drain
            // never starts for a grant the election would refuse: a newer view,
            // an unapplied view start or a commit short of the recovery barrier.
            && !self.consensus.has_observed_newer_view()
            && self.consensus.applied_view_start()
            && self.consensus.commit_max() >= self.consensus.recovery_barrier()
            && self.fatal.is_none()
            && !self.materialization_missing
            && !self.io_active.is_retiring()
            && !self.is_shutting_down();
        if !current {
            return Some(TransferCancel::NotCurrent);
        }
        // The view the transfer would enter must not overflow the view counter.
        let view = self.consensus.view();
        let primary = self.consensus.primary_index(view);
        let view_overflows =
            self.consensus
                .members()
                .member(request.target)
                .is_some_and(|target| {
                    let replicas = u32::from(self.consensus.replica_count());
                    let distance = (u32::from(target) + replicas - u32::from(primary)) % replicas;
                    view.checked_add(distance).is_none()
                });
        if view_overflows {
            return Some(TransferCancel::NotCurrent);
        }
        // A view change aimed at a node that went away holds the group until
        // its status timeout, so the drain ends at once instead.
        if !self.consensus.message_bus().replica_is_up(request.target) {
            return Some(TransferCancel::TargetDown);
        }
        // A transfer would end the drain or the cut of a move early, and the
        // next primary would start the staging of the move again.
        if self.handover_drain.is_some()
            || self
                .handover()
                .is_some_and(|handover| handover.open_cut().is_some())
        {
            return Some(TransferCancel::MoveDrain);
        }
        None
    }

    /// Cancels the deferred primary transfer if it is still `request`, so a
    /// grant deferred after it keeps its drain. Returns whether it did.
    pub fn cancel_primary_transfer_of(&mut self, request: &crate::PreparedPrimaryTransfer) -> bool {
        if !matches!(
            &self.transition,
            Some(PendingPartitionTransition::PrimaryTransfer { request: pending, .. })
                if **pending == *request
        ) {
            return false;
        }
        self.cancel_primary_transfer(TransferCancel::Requested);
        true
    }

    pub(crate) fn cancel_primary_transfer(&mut self, cause: TransferCancel) {
        let Some(PendingPartitionTransition::PrimaryTransfer { request, drain, .. }) =
            self.transition.take_if(|transition| {
                matches!(
                    transition,
                    PendingPartitionTransition::PrimaryTransfer { .. }
                )
            })
        else {
            return;
        };
        debug!(
            target: "partitions::iggy_partition",
            namespace_raw = self.namespace().inner(),
            created_revision = request.created_revision,
            previous_view = request.expected_view,
            target = request.target,
            ?cause,
            "cancelled a deferred primary transfer"
        );
        if let (Some(persistence), Some(drain)) = (&self.persistence, drain) {
            persistence.finish_drain(&drain);
        }
        self.notify_io();
    }

    /// Both incoming votes and outgoing actions name members of the old epoch.
    pub(crate) fn drop_old_epoch_views(&mut self) {
        *self.pending_wire_actions.get_mut() = None;
        self.deferred_views.clear();
        if !matches!(
            self.transition,
            Some(PendingPartitionTransition::View { .. })
        ) {
            return;
        }
        if let Some(PendingPartitionTransition::View { drain }) = self.transition.take()
            && let (Some(persistence), Some(drain)) = (&self.persistence, drain)
        {
            persistence.finish_drain(&drain);
        }
        self.notify_io();
    }

    /// Keep the newest frame per phase and sender until history writes drain.
    pub fn defer_view_transition(&mut self, message: server_common::MessageBag) {
        let Some((view, phase, sender)) = deferred_view_order(&message) else {
            return;
        };
        if sender >= self.consensus.replica_count() {
            return;
        }
        self.cancel_primary_transfer(TransferCancel::ViewFrame);
        if let Some(pending) = self.deferred_views.iter_mut().find(|pending| {
            deferred_view_order(pending).is_some_and(|(_, pending_phase, pending_sender)| {
                pending_phase == phase && pending_sender == sender
            })
        }) {
            if deferred_view_order(pending).is_some_and(|(pending_view, _, _)| view >= pending_view)
            {
                *pending = message;
            }
        } else {
            self.deferred_views.push(message);
        }
        if self.transition.is_none() {
            self.transition = Some(PendingPartitionTransition::View { drain: None });
        }
        self.notify_io();
    }

    /// Whether file jobs are submitted through the shard's bounded I/O lane.
    pub fn has_io_dispatcher(&self) -> bool {
        self.io_notifier.borrow().is_some()
    }

    /// Cuts `ops` from the log on the I/O lane once the persistence queue
    /// drains, then returns `actions` and `peer` as
    /// [`crate::PartitionIoStep::ViewApplied`].
    pub fn defer_view_truncation(
        &mut self,
        ops: std::ops::RangeInclusive<u64>,
        actions: Vec<consensus::VsrAction>,
        peer: Option<u8>,
    ) {
        self.cancel_primary_transfer(TransferCancel::ViewTruncation);
        self.transition = Some(PendingPartitionTransition::Truncate {
            ops,
            drain: None,
            actions,
            peer,
        });
        self.notify_io();
    }

    /// Run a view adoption's `actions` once the pending truncation lands, so the
    /// pipeline rebuild reads the journal after the cut.
    pub fn defer_view_adoption(&mut self, adoption: Vec<consensus::VsrAction>, from: u8) {
        if let Some(PendingPartitionTransition::Truncate { actions, peer, .. }) =
            &mut self.transition
        {
            actions.extend(adoption);
            *peer = Some(from);
        }
    }

    /// Whether a log cut from [`Self::defer_view_truncation`] still waits for
    /// the I/O lane.
    #[must_use]
    pub const fn view_truncation_pending(&self) -> bool {
        matches!(
            self.transition,
            Some(PendingPartitionTransition::Truncate { .. })
        )
    }

    /// Whether the reservation of `identity` still belongs to the `NoAck`
    /// head of this incarnation on a lane that is not retiring, so the lane
    /// keeps it between turns.
    #[must_use]
    pub fn retains_io_reservation(&self, identity: crate::PartitionIoIdentity) -> bool {
        identity.incarnation == self.incarnation
            && !self.io_active.is_retiring()
            && identity.continuation == crate::PartitionIoContinuation::NoAck
            && self
                .no_ack
                .front()
                .is_some_and(|head| Some(head.local_order) == identity.local_order)
    }

    /// One complete owner mutation per call. File execution is always separate.
    pub async fn resume_io(&mut self, config: &PartitionsConfig) -> crate::PartitionIoStep {
        let step = match self.resume_io_inner(config).await {
            Ok(step) => step,
            Err(error) => {
                self.cancel_primary_transfer(TransferCancel::IoFailure);
                self.fail_io_work(&error, false);
                if self.maintenance.shutdown.is_some() {
                    self.maintenance.shutdown = Some(PartitionShutdownPhase::Complete);
                }
                crate::PartitionIoStep::Pending
            }
        };
        if matches!(step, crate::PartitionIoStep::Progress)
            && self.maintenance.sidecar_schedule.yielding
        {
            self.maintenance.sidecar_schedule.yielding = false;
        }
        // Maintenance work outside this lane notifies it, so the last call of
        // a run sees the finished state here.
        self.maintenance.release_if_idle();
        step
    }

    async fn resume_inline_io(
        &mut self,
        kind: crate::io::InlineIoKind,
    ) -> Result<crate::PartitionIoStep, IggyError> {
        if !self.io_active.inline_ready()
            && let Some(notifier) = self.io_notifier.borrow().clone()
        {
            self.io_active.drive_inline(
                self.consensus.message_bus(),
                notifier,
                self.namespace(),
                self.incarnation,
            );
            return Ok(crate::PartitionIoStep::Pending);
        }
        match kind {
            crate::io::InlineIoKind::Install => self.settle_inline_install_io().await,
            crate::io::InlineIoKind::Retention(_) => {
                let _removal = self.settle_inline_retention_io().await?;
            }
        }
        Ok(crate::PartitionIoStep::Progress)
    }

    async fn resume_io_inner(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<crate::PartitionIoStep, IggyError> {
        if let Some(kind) = self.io_active.inline_kind() {
            return self.resume_inline_io(kind).await;
        }
        if let Some(PendingPartitionTransition::PrimaryTransfer { request, .. }) = &self.transition
            && let Some(cause) = self.primary_transfer_refusal(request)
        {
            self.cancel_primary_transfer(cause);
        }
        if self.transition.is_none() && !self.deferred_views.is_empty() {
            self.transition = Some(PendingPartitionTransition::View { drain: None });
        }
        if self.io_active.get().is_some() {
            if self.io_active.is_interrupted() {
                self.finish_shutdown_without_flush();
            }
            return Ok(crate::PartitionIoStep::Pending);
        }
        if self.io_active.is_retiring() {
            if !self.io_active.is_deleting()
                && matches!(
                    self.transition,
                    Some(PendingPartitionTransition::Quarantine { .. })
                )
            {
                if self.superblock_intent.get().is_some() {
                    return self.io_plan(crate::PartitionIoContinuation::Superblock);
                }
                return Ok(self.drive_quarantine_io().await);
            }
            if !self.io_active.has_work() && !self.io_active.is_deleting() {
                self.finish_shutdown_without_flush();
            }
            return Ok(crate::PartitionIoStep::Pending);
        }
        if self.transition.is_some()
            && let Some(head) = self.no_ack.front()
            && matches!(
                head.phase,
                NoAckPhase::Validate | NoAckPhase::OffsetReady(_)
            )
        {
            // Admission stops while a transition is pending, so the head
            // predates the transition.
            self.fail_no_ack(IggyError::TransientNotAccepted, false);
        }
        if self.no_ack_ready() {
            match self.drive_no_ack() {
                NoAckStep::Progress => return Ok(crate::PartitionIoStep::Progress),
                NoAckStep::Ready => {
                    return match self.io_plan(crate::PartitionIoContinuation::NoAck) {
                        Ok(step) => Ok(step),
                        Err(error) => {
                            self.fail_no_ack(error, false);
                            Ok(crate::PartitionIoStep::Progress)
                        }
                    };
                }
                NoAckStep::Reply => {
                    self.deliver_no_ack_reply().await;
                    return Ok(crate::PartitionIoStep::Progress);
                }
                NoAckStep::Pending => {}
            }
        }
        if self.superblock_intent.get().is_some()
            && (!self.superblock_write_is_backed_off()
                || self
                    .superblock_intent
                    .get()
                    .is_some_and(SuperblockIntent::final_write))
        {
            return self.io_plan(crate::PartitionIoContinuation::Superblock);
        }
        if self.fatal.is_some()
            && !matches!(
                self.transition,
                Some(PendingPartitionTransition::Install(_))
            )
        {
            self.finish_shutdown_without_flush();
            return Ok(crate::PartitionIoStep::Pending);
        }
        self.resume_commit_io(config).await
    }

    /// Replication and commit work, reached once no I/O is in flight and
    /// no superblock write or fatal commit is due.
    async fn resume_commit_io(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<crate::PartitionIoStep, IggyError> {
        if self.retention_trim_pending()
            && !matches!(
                self.transition,
                Some(PendingPartitionTransition::Install(_))
            )
        {
            return self.io_plan(crate::PartitionIoContinuation::Retention);
        }
        let has_pending_wire_actions = self.pending_wire_actions.borrow().is_some();
        if has_pending_wire_actions && self.persist_superblock_if_needed().await {
            let pending = self.pending_wire_actions.borrow_mut().take();
            if let Some(pending) = pending
                && pending.matches(&self.consensus)
            {
                return Ok(crate::PartitionIoStep::WireActions(pending.actions));
            }
            return Ok(crate::PartitionIoStep::Progress);
        }
        if self.resume_pending_prepare_ack().await {
            return Ok(crate::PartitionIoStep::Progress);
        }
        if self.pending_commit.is_some() {
            return match self.drive_commit()? {
                CommitStep::Progress => Ok(crate::PartitionIoStep::Progress),
                CommitStep::Pending => Ok(crate::PartitionIoStep::Pending),
                CommitStep::Ready => self.io_plan(crate::PartitionIoContinuation::Commit),
                CommitStep::Publish => {
                    self.finish_pending_commit(config).await;
                    Ok(crate::PartitionIoStep::Progress)
                }
            };
        }
        if self.materialization.is_some() {
            return match self.drive_materialization()? {
                MaterializationStep::Progress | MaterializationStep::Complete => {
                    Ok(crate::PartitionIoStep::Progress)
                }
                MaterializationStep::Pending => Ok(crate::PartitionIoStep::Pending),
                MaterializationStep::Ready => {
                    self.io_plan(crate::PartitionIoContinuation::Materialization)
                }
            };
        }
        if let Some(mut through) = self.maintenance.flush_through {
            if self.is_shutting_down() {
                // A force flush requested before shutdown may still be waiting
                // for repair. Shutdown drains that suffix as WAL, not segment data.
                through = through.min(self.shutdown_flush_target());
                self.maintenance.flush_through = Some(through);
            }
            // The backup applies from resident headers. A standalone flush
            // must leave the apply walk in charge until it reaches this op.
            // Do not pause WAL admission while that walk may still need repair.
            if through > self.consensus.commit_min() {
                self.release_flush_drain();
                return self.resume_handoff_io(config).await;
            }
            if self.maintenance.flush_needs_drain
                && self.maintenance.flush_drain.is_none()
                && let Some(persistence) = self
                    .persistence
                    .as_ref()
                    .filter(|persistence| persistence.segment_checkpoint().is_some())
            {
                self.start_persistence();
                self.maintenance.flush_drain =
                    Some(persistence.begin_drain(self.consensus.message_bus().monotonic_now()));
            }
            if let Some(drain) = self.maintenance.flush_drain.as_ref()
                && let Some(persistence) = self.persistence.as_ref()
                && !persistence
                    .observe_drain(drain, self.consensus.message_bus().monotonic_now())
                    .map_err(|_| IggyError::CannotSyncFile)?
            {
                return Ok(crate::PartitionIoStep::Pending);
            }
            let ready_through = self.flushable_through(through);
            let prefix = self.materializable_prefix_len(ready_through);
            let retained = self
                .log
                .journal()
                .inner
                .with_entries(|entries| entries.len().saturating_sub(prefix));
            // A partial flush waits until it frees at least as many entries as
            // it keeps, so a slow writer gets fewer and larger flushes.
            if ready_through == through || prefix >= retained {
                if self.checkpoint_staging_precedes(ready_through)
                    && self.materialization_may_rotate(prefix)
                    && let Some(step) = self.resume_checkpoint_io(config)
                {
                    return Ok(step);
                }
                if self.begin_materialization(
                    ready_through,
                    self.effective_size_of_messages_required_to_save(config),
                )? && (self.materialization.is_some() || ready_through == through)
                {
                    if self.materialization.is_none() {
                        self.finish_flush();
                    }
                    return Ok(crate::PartitionIoStep::Progress);
                }
            }
        }
        self.resume_handoff_io(config).await
    }

    /// Hands the partition over to a new primary or applies a deferred view
    /// change once the committed prefix and the persistence queue drained.
    #[expect(
        clippy::expect_used,
        reason = "`transition` is `View` only while `deferred_views` holds a message: \
                  `defer_view_transition` and `resume_io_inner` set it with a message queued, \
                  and the one `swap_remove` of a message runs after `transition.take()` here"
    )]
    async fn resume_handoff_io(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<crate::PartitionIoStep, IggyError> {
        if matches!(
            self.transition,
            Some(PendingPartitionTransition::PrimaryTransfer { .. })
        ) && self.consensus.request_queue_len() > 0
        {
            self.deny_queued_requests("primary transfer queued request reply failed")
                .await;
            return Ok(crate::PartitionIoStep::Progress);
        }
        if let Some(PendingPartitionTransition::PrimaryTransfer { pipeline_until, .. }) =
            &self.transition
            && (self.consensus.commit_min() < self.consensus.commit_max()
                || (!self.consensus.pipeline_is_empty()
                    && self.consensus.message_bus().monotonic_now() < *pipeline_until))
        {
            // Commit selection refuses history transitions. This synchronous
            // window keeps admission fenced between pump events while draining
            // the already committed prefix before handing leadership away.
            let transition = self.transition.take();
            let mut headers = self.select_persistable_commits(config);
            let reply = !headers.is_empty();
            if headers.is_empty() {
                headers = self.collect_committable_from_journal(COMMIT_WALK_OPS_MAX, config);
            }
            let selected = self.select_commit(headers, config, reply);
            self.transition = transition;
            if !selected
                && self.checkpoint_staging_precedes(self.consensus.commit_max())
                && let Some(step) = self.resume_checkpoint_io(config)
            {
                return Ok(step);
            }
            return Ok(if selected {
                crate::PartitionIoStep::Progress
            } else {
                crate::PartitionIoStep::Pending
            });
        }
        if let Some(
            PendingPartitionTransition::View { drain }
            | PendingPartitionTransition::PrimaryTransfer { drain, .. },
        ) = &mut self.transition
        {
            if let Some(persistence) = &self.persistence {
                let now = self.consensus.message_bus().monotonic_now();
                let drain = drain.get_or_insert_with(|| persistence.begin_drain(now));
                if !persistence
                    .observe_drain(drain, now)
                    .map_err(|_| IggyError::CannotSyncFile)?
                {
                    return Ok(crate::PartitionIoStep::Pending);
                }
                persistence.finish_drain(drain);
            }
            if let Some(PendingPartitionTransition::PrimaryTransfer { request, .. }) =
                self.transition.take()
            {
                return Ok(crate::PartitionIoStep::PrimaryTransfer(*request));
            }
            let next = self
                .deferred_views
                .iter()
                .enumerate()
                .min_by_key(|(_, message)| deferred_view_order(message))
                .map(|(index, _)| index)
                .expect("a view transition owns a deferred message");
            let message = self.deferred_views.swap_remove(next);
            return Ok(crate::PartitionIoStep::Transition(message));
        }
        self.resume_truncate_or_install_io(config).await
    }

    /// Cuts the log after a view change or drives a state transfer install.
    #[expect(
        clippy::expect_used,
        reason = "the branch above stores a drain when the truncation has none"
    )]
    async fn resume_truncate_or_install_io(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<crate::PartitionIoStep, IggyError> {
        if let Some(PendingPartitionTransition::Truncate {
            ops: truncated_ops,
            drain,
            ..
        }) = &mut self.transition
        {
            if let Some(persistence) = &self.persistence {
                if drain.is_none() {
                    persistence.truncate_from(*truncated_ops.start());
                    if persistence.start() {
                        self.consensus
                            .message_bus()
                            .spawn(Rc::clone(persistence).run());
                    }
                    *drain =
                        Some(persistence.begin_drain(self.consensus.message_bus().monotonic_now()));
                }
                let drain = drain.as_ref().expect("truncate drain exists");
                if !persistence
                    .observe_drain(drain, self.consensus.message_bus().monotonic_now())
                    .map_err(|_| IggyError::CannotSyncFile)?
                {
                    return Ok(crate::PartitionIoStep::Pending);
                }
                persistence.finish_drain(drain);
            }
            let Some(PendingPartitionTransition::Truncate {
                ops, actions, peer, ..
            }) = self.transition.take()
            else {
                unreachable!("truncate transition exists");
            };
            let from_op = *ops.start();
            // Another cut that lands first leaves the marked entries resident, so the
            // marker stays for the proof that finds them again.
            let unproven_drop = self
                .unproven_drop_from
                .is_some_and(|marked| from_op <= marked);
            if unproven_drop {
                self.unproven_drop_from = None;
            }
            let removed = self.remove_resident_range(ops).await?;
            if unproven_drop {
                self.note_unproven_dropped(from_op, removed);
            }
            return Ok(crate::PartitionIoStep::ViewApplied { actions, peer });
        }
        if matches!(
            self.transition,
            Some(PendingPartitionTransition::Install(_))
        ) {
            return Ok(self.drive_install_io().await);
        }
        self.resume_background_io(config).await
    }

    /// State transfer, maintenance, queued requests, new commits and shutdown,
    /// in that order of priority.
    async fn resume_background_io(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<crate::PartitionIoStep, IggyError> {
        if !self.is_shutting_down()
            && self.transfer().is_some_and(|session| {
                session.target_accepted
                    && (session
                        .scan
                        .as_ref()
                        .is_some_and(crate::state_transfer::LocalWork::landed)
                        || session
                            .seed
                            .as_ref()
                            .is_some_and(crate::state_transfer::PrefixSeed::landed)
                        || session
                            .artifacts
                            .iter()
                            .all(consensus::ChunkProgress::complete))
            })
            && self.consensus.state_transfer_stage() == consensus::StateTransferStage::Fetching
        {
            return Ok(crate::PartitionIoStep::TransferReady);
        }
        if self.materialization_missing {
            if self.maintenance.shutdown == Some(PartitionShutdownPhase::DrainAccepted) {
                self.maintenance.shutdown = Some(PartitionShutdownPhase::DrainWriters);
            }
            if self.maintenance.shutdown.is_some() {
                return Ok(self.drive_shutdown_io());
            }
            return Ok(crate::PartitionIoStep::Pending);
        }
        if self.maintenance.shutdown.is_none() && self.drive_transfer_plan() {
            return Ok(crate::PartitionIoStep::Progress);
        }
        if let Some(step) = self.resume_checkpoint_io(config) {
            return Ok(step);
        }
        // A full queue can stay due despite per-entry backoff. Give other
        // ready work a turn before taking another sidecar retry.
        let retention = self.ready_retention_continuation();
        if let Some(continuation) = retention
            && (continuation != crate::PartitionIoContinuation::RetentionSidecars
                || !self.maintenance.sidecar_schedule.yielding)
        {
            return self.io_plan(continuation);
        }
        if self.drive_eviction_check() {
            return self.io_plan(crate::PartitionIoContinuation::Eviction);
        }
        let tiering = self.tiering_is_ready();
        if tiering && !self.tiering_yields() {
            return self.io_plan(crate::PartitionIoContinuation::Tiering);
        }
        if self.maintenance.shutdown.is_some() && self.consensus.request_queue_len() > 0 {
            self.deny_queued_requests("shutdown queued request reply failed")
                .await;
            return Ok(crate::PartitionIoStep::Progress);
        }
        if self.queued_requests_ready() {
            let queued = self.consensus.request_queue_len();
            self.drain_request_queue_into_prepares(consensus::PIPELINE_PREPARE_QUEUE_MAX)
                .await;
            if self.consensus.request_queue_len() < queued {
                return Ok(crate::PartitionIoStep::Progress);
            }
        }
        let mut headers = self.select_persistable_commits(config);
        let reply = !headers.is_empty() && self.consensus.is_primary();
        if headers.is_empty() {
            headers = self.collect_committable_from_journal(COMMIT_WALK_OPS_MAX, config);
        }
        if self.select_commit(headers, config, reply) {
            return Ok(crate::PartitionIoStep::Progress);
        }
        if tiering {
            return self.io_plan(crate::PartitionIoContinuation::Tiering);
        }
        if let Some(continuation) = retention {
            return self.io_plan(continuation);
        }
        Ok(self.drive_shutdown_io())
    }

    pub(crate) fn plan_install_io(&mut self) -> crate::PartitionIoStep {
        match self.io_plan(crate::PartitionIoContinuation::Install) {
            Ok(step) => step,
            Err(error) => {
                self.fail_install_capture(error);
                crate::PartitionIoStep::Progress
            }
        }
    }

    fn resume_checkpoint_io(
        &mut self,
        config: &PartitionsConfig,
    ) -> Option<crate::PartitionIoStep> {
        match self.drive_checkpoint_io(config) {
            Ok(step) => step,
            Err(error) => {
                self.fail_io_work(&error, true);
                Some(crate::PartitionIoStep::Pending)
            }
        }
    }

    pub(super) fn io_plan(
        &self,
        continuation: crate::PartitionIoContinuation,
    ) -> Result<crate::PartitionIoStep, IggyError> {
        let materialization = continuation == crate::PartitionIoContinuation::Materialization
            || (continuation == crate::PartitionIoContinuation::Commit
                && self
                    .pending_commit
                    .as_ref()
                    .is_some_and(|pending| matches!(pending.phase, CommitPhase::Materialize)));
        let mut allocation_charge = if continuation == crate::PartitionIoContinuation::Install {
            self.install_io_charge()
                .ok_or(IggyError::CannotWriteToFile)?
        } else if materialization
            && let Some(MaterializationPhase::Save(chunk)) =
                self.materialization.as_ref().map(|pending| pending.phase)
        {
            chunk.allocation_charge
        } else {
            crate::io::file_phase_charge::<SB>(
                std::iter::once(self.partition_dir.as_deref())
                    .chain(ConsumerKind::ALL.map(|kind| self.consumer_offsets_dir(kind)))
                    .flatten(),
            )
            .ok_or(IggyError::CannotWriteToFile)?
        };
        if continuation == crate::PartitionIoContinuation::Commit
            && let Some(pending) = &self.pending_commit
            && matches!(pending.phase, CommitPhase::OffsetReady(_))
        {
            allocation_charge = allocation_charge
                .checked_mul(pending.offset_batch.len() + 1)
                .ok_or(IggyError::CannotWriteToFile)?;
        }
        if continuation == crate::PartitionIoContinuation::Tiering
            && let Some(pending) = &self.maintenance.tiering
        {
            allocation_charge = allocation_charge
                .checked_add(pending.read_len)
                .ok_or(IggyError::CannotWriteToFile)?;
        }
        if continuation == crate::PartitionIoContinuation::Checkpoint
            && let Some(PendingCheckpoint::Receipts(_, receipts)) = &self.maintenance.checkpoint
        {
            allocation_charge = allocation_charge
                .checked_add(receipts.capacity())
                .ok_or(IggyError::CannotWriteToFile)?;
        }
        if allocation_charge > self.io_bytes_max.get() {
            return Err(IggyError::CannotWriteToFile);
        }
        Ok(crate::PartitionIoStep::Ready(crate::PartitionIoPlan {
            continuation,
            allocation_charge,
        }))
    }

    /// Caller must reserve the plan's slot and byte charge before capture.
    ///
    /// # Errors
    /// Rejects exhausted identity space or a phase whose captured resources changed.
    pub fn capture_io(
        &mut self,
        plan: crate::PartitionIoPlan,
        config: &PartitionsConfig,
    ) -> Result<Option<crate::CapturedPartitionIo<SB>>, IggyError> {
        if self.io_active.inline_kind().is_some()
            || self.io_active.get().is_some()
            || self.io_active.is_deleting()
            || (self.io_active.is_retiring()
                && !matches!(
                    self.transition,
                    Some(PendingPartitionTransition::Quarantine { .. })
                ))
        {
            return Ok(None);
        }
        let sequence = self
            .io_sequence
            .get()
            .checked_add(1)
            .ok_or(IggyError::CannotWriteToFile)?;
        let mut gate = None;
        let job = match plan.continuation {
            crate::PartitionIoContinuation::Commit => self.capture_commit_phase(config)?,
            crate::PartitionIoContinuation::NoAck => Some(self.capture_no_ack_phase()?),
            crate::PartitionIoContinuation::Materialization => {
                self.capture_materialization(config)?
            }
            crate::PartitionIoContinuation::Install => self.capture_install_io(config)?,
            crate::PartitionIoContinuation::Quarantine => self.capture_quarantine_io()?,
            crate::PartitionIoContinuation::Retention
            | crate::PartitionIoContinuation::RetentionCleanup
            | crate::PartitionIoContinuation::RetentionSidecars => {
                self.capture_retention_io(plan.continuation)
            }
            crate::PartitionIoContinuation::Eviction => self.capture_segment_eviction(),
            crate::PartitionIoContinuation::Tiering => self
                .next_tiering_job()
                .map(|job| crate::PartitionIoJob::Tiering(Box::new(job))),
            crate::PartitionIoContinuation::Checkpoint => self.capture_checkpoint_phase()?,
            crate::PartitionIoContinuation::Superblock => {
                let Some(guard) = self.superblock_lock.try_acquire_owned() else {
                    return Ok(None);
                };
                let Some(intent) = self.superblock_intent.take() else {
                    guard.release();
                    return Ok(None);
                };
                let Some(superblock) = self.superblock.as_ref() else {
                    guard.release();
                    return Ok(None);
                };
                let state = self.superblock_state(intent);
                self.superblock_running
                    .set(Some((intent, self.superblock_write_is_backed_off())));
                gate = Some(guard);
                Some(crate::PartitionIoJob::Superblock(
                    crate::io::SuperblockIoJob {
                        superblock: Rc::clone(&superblock.store),
                        state,
                    },
                ))
            }
        };
        let Some(job) = job else {
            return Ok(None);
        };
        // Only a captured job outside retention spends the turn owed by sidecars.
        if self.maintenance.sidecar_schedule.yielding
            && !matches!(job, crate::PartitionIoJob::Retention(_))
        {
            self.maintenance.sidecar_schedule.yielding = false;
        }
        let identity = crate::PartitionIoIdentity {
            namespace: self.namespace(),
            incarnation: self.incarnation,
            history: self.poll_history,
            sequence,
            continuation: plan.continuation,
            local_order: (plan.continuation == crate::PartitionIoContinuation::NoAck)
                .then(|| self.no_ack.front().map(|head| head.local_order))
                .flatten(),
        };
        self.io_sequence.set(sequence);
        self.io_active.set(Some(identity));
        Ok(Some(crate::CapturedPartitionIo {
            storage: self.storage(),
            identity,
            job,
            gate,
            quiescence: Rc::clone(&self.io_active),
        }))
    }

    /// # Errors
    /// Rejects obsolete identities and propagates the phase's storage failure.
    pub fn accept_io(
        &mut self,
        identity: crate::PartitionIoIdentity,
        result: crate::PartitionIoResult,
    ) -> Result<(), IggyError> {
        if self.io_active.get() != Some(identity) || identity.incarnation != self.incarnation {
            return Err(IggyError::CannotWriteToFile);
        }
        self.io_active.set(None);
        if self.io_active.is_retiring()
            && !matches!(
                identity.continuation,
                crate::PartitionIoContinuation::Superblock
                    | crate::PartitionIoContinuation::Quarantine
            )
        {
            drop(result);
            self.notify_io();
            return Ok(());
        }
        if identity.history != self.poll_history {
            self.fence_flush_failure();
            return Err(IggyError::CannotWriteToFile);
        }
        let outcome = match identity.continuation {
            crate::PartitionIoContinuation::Commit => self.accept_commit_phase(result),
            crate::PartitionIoContinuation::Materialization => {
                self.accept_materialization_phase(result)
            }
            crate::PartitionIoContinuation::NoAck => {
                self.accept_no_ack_phase(result);
                Ok(())
            }
            crate::PartitionIoContinuation::Install => {
                self.accept_install_io(result);
                Ok(())
            }
            crate::PartitionIoContinuation::Quarantine => {
                let Some(PendingPartitionTransition::Quarantine { phase, .. }) =
                    self.transition.as_mut()
                else {
                    return Err(IggyError::CannotDeleteFile);
                };
                let crate::PartitionIoResult::Quarantine(outcome) = result else {
                    return Err(IggyError::CannotDeleteFile);
                };
                *phase = QuarantinePhase::Done(outcome.map(Some));
                Ok(())
            }
            crate::PartitionIoContinuation::Retention
            | crate::PartitionIoContinuation::RetentionCleanup => {
                let crate::PartitionIoResult::Retention(result) = result else {
                    return Err(IggyError::CannotDeleteFile);
                };
                let retryable = matches!(result, crate::io::RetentionIoResult::ExpiryFailed(_));
                let outcome = self.accept_segment_removal(result).map(|_| ());
                if retryable {
                    self.notify_io();
                    return outcome;
                }
                outcome
            }
            crate::PartitionIoContinuation::RetentionSidecars => {
                let crate::PartitionIoResult::Retention(result) = result else {
                    return Err(IggyError::CannotDeleteFile);
                };
                self.accept_retention_sidecars(&result).map(|_| ())
            }
            crate::PartitionIoContinuation::Eviction => {
                self.accept_segment_eviction(result).map(|_| ())
            }
            crate::PartitionIoContinuation::Tiering => self.accept_tiering(result),
            crate::PartitionIoContinuation::Checkpoint => self.accept_checkpoint_io(result),
            crate::PartitionIoContinuation::Superblock => {
                let Some((intent, backoff)) = self.superblock_running.take() else {
                    return Err(IggyError::CannotWriteToFile);
                };
                let crate::PartitionIoResult::Superblock(result) = result else {
                    return Err(IggyError::CannotWriteToFile);
                };
                self.finish_superblock_io(intent, backoff, result);
                Ok(())
            }
        };
        if let Err(error) = &outcome {
            self.fail_io_work(
                error,
                identity.continuation == crate::PartitionIoContinuation::Checkpoint,
            );
        }
        self.notify_io();
        outcome
    }

    fn capture_quarantine_io(&mut self) -> Result<Option<crate::PartitionIoJob<SB>>, IggyError> {
        let Some(PendingPartitionTransition::Quarantine { phase, .. }) = self.transition.as_mut()
        else {
            return Ok(None);
        };
        *phase = QuarantinePhase::Submitted;
        Ok(Some(crate::PartitionIoJob::Quarantine {
            directory: self
                .partition_dir
                .clone()
                .ok_or(IggyError::CannotDeleteFile)?,
            revision: self.created_revision(),
            replicated: self.consensus.replica_count() > 1,
        }))
    }

    /// Accepts a superblock write and follows the peer log that waited for it.
    fn finish_superblock_io(
        &mut self,
        intent: SuperblockIntent,
        backoff: bool,
        result: crate::io::SuperblockIoResult,
    ) {
        let succeeded = self.accept_superblock(result, backoff);
        self.superblock_completed.set(Some((intent, succeeded)));
        // An advance and the collapse of a committed rewind both leave the peer
        // log on another floor than the committed manifest until they are
        // written. A restart can queue the collapse of a rewind that a replayed
        // manifest overtakes before it lands, which leaves the log above the
        // record until the follow advances it again.
        let peer_log_waits = !self.io_active.is_retiring()
            && self.peer_log().is_some_and(|peer| {
                let applied = peer.applied().and_then(|applied| applied.floor);
                applied
                    != self
                        .committed_peer_manifest()
                        .and_then(|manifest| manifest.floor)
                    || applied.map_or(0, |floor| floor.saturating_add(1))
                        > self.durable_offset_frontier.get()
            });
        if succeeded && peer_log_waits {
            self.follow_committed_peer_manifest();
        }
        if !succeeded && !self.io_active.is_retiring() && self.superblock_intent.get().is_none() {
            match intent {
                SuperblockIntent::Advance { .. } => {
                    self.superblock_intent.set(Some(intent));
                }
                // The follow queues the collapse of a waiting rewind again.
                SuperblockIntent::Collapse { .. } if peer_log_waits => {
                    self.follow_committed_peer_manifest();
                }
                SuperblockIntent::Collapse { .. }
                | SuperblockIntent::Install(_)
                | SuperblockIntent::InstallReserved { .. }
                | SuperblockIntent::Quarantine(_) => {}
            }
        }
    }

    /// Fails or drops the work of `continuation` when its file job could not
    /// be captured, and wakes the I/O lane.
    pub fn reject_io_capture(
        &mut self,
        continuation: crate::PartitionIoContinuation,
        error: IggyError,
    ) {
        match continuation {
            crate::PartitionIoContinuation::NoAck => {
                let file_attempted = self.no_ack.front().is_some_and(|head| {
                    matches!(
                        head.phase,
                        NoAckPhase::Directory | NoAckPhase::DirectorySubmitted
                    )
                });
                self.fail_no_ack(error, file_attempted);
            }
            crate::PartitionIoContinuation::Install => self.fail_install_capture(error),
            crate::PartitionIoContinuation::Quarantine => {
                if let Some(PendingPartitionTransition::Quarantine { phase, .. }) =
                    &mut self.transition
                {
                    *phase = QuarantinePhase::Done(Err(std::io::Error::other(error)));
                }
            }
            crate::PartitionIoContinuation::Retention
            | crate::PartitionIoContinuation::RetentionCleanup => {
                self.maintenance.retention = super::RetentionCutoffs::default();
            }
            crate::PartitionIoContinuation::RetentionSidecars => {}
            crate::PartitionIoContinuation::Eviction => self.stop_eviction(),
            crate::PartitionIoContinuation::Tiering => self.maintenance.tiering = None,
            crate::PartitionIoContinuation::Commit
            | crate::PartitionIoContinuation::Materialization
            | crate::PartitionIoContinuation::Superblock
            | crate::PartitionIoContinuation::Checkpoint => self.fail_io_work(
                &error,
                continuation == crate::PartitionIoContinuation::Checkpoint,
            ),
        }
        self.notify_io();
    }

    /// Fences the partition through [`Self::fence_flush_failure`] when
    /// `identity` is the job in flight, and wakes the I/O lane.
    pub fn interrupt_io(&mut self, identity: crate::PartitionIoIdentity) {
        if self.io_active.get() == Some(identity) {
            self.fence_flush_failure();
            self.notify_io();
        }
    }

    /// Starts the shutdown drain of accepted work, unless a shutdown phase
    /// already runs. A flush that a transfer plan asked for now fences the
    /// partition when it fails, as a shutdown flush does.
    pub fn begin_shutdown_io(&mut self) {
        if self.maintenance.shutdown.is_none() {
            self.maintenance.shutdown = Some(PartitionShutdownPhase::DrainAccepted);
        }
        self.maintenance.transfer_flush = false;
        self.notify_io();
    }

    /// Shutdown closes admission while previously accepted work drains.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.maintenance.shutdown.is_some()
    }

    /// Whether shutdown finished. No job may be in flight unless it was
    /// interrupted. Then either the shutdown phase is complete and nothing
    /// more can or must be flushed, or the partition is being deleted and its
    /// persistence queue is idle.
    #[must_use]
    pub fn shutdown_io_complete(&self) -> bool {
        self.io_active.inline_kind().is_none()
            && (self.io_active.get().is_none() || self.io_active.is_interrupted())
            && ((self.maintenance.shutdown == Some(PartitionShutdownPhase::Complete)
                && (self.fatal.is_some()
                    || self.materialization_missing
                    || self.io_active.is_retiring()
                    || self
                        .flush_completed_through
                        .is_some_and(|through| through >= self.shutdown_flush_target())))
                || (self.io_active.is_deleting()
                    && self
                        .persistence
                        .as_ref()
                        .is_none_or(|persistence| persistence.is_quiescent())))
    }

    fn fail_io_work(&mut self, error: &IggyError, checkpoint_failure: bool) {
        if self.pending_commit.is_none()
            && self.maintenance.transfer_flush
            && !checkpoint_failure
            && !matches!(
                self.maintenance.checkpoint,
                Some(PendingCheckpoint::Flush(_))
            )
        {
            self.materialization = None;
            self.finish_flush();
            self.flush_completed_through = None;
            let mut plan = self.transfer_plan.borrow_mut();
            if matches!(*plan, Some(TransferPlanSlot::Wanted)) {
                *plan = Some(TransferPlanSlot::Failed(Box::new(
                    PartitionTransferUnavailable::FlushFailed(error.clone()),
                )));
            }
        } else {
            self.fail_pending_commit(error);
            self.fence_flush_failure();
        }
    }

    pub(super) fn defer_flush(&mut self, through: u64) {
        self.maintenance.flush_through = Some(
            self.maintenance
                .flush_through
                .map_or(through, |pending| pending.max(through)),
        );
    }

    /// A Replicated commit runs ahead of the WAL writer, so its flush takes the
    /// written prefix and leaves the rest for a later writer completion.
    pub(super) fn flushable_through(&self, through: u64) -> u64 {
        self.persistence
            .as_ref()
            .filter(|persistence| {
                persistence.segment_checkpoint().is_some() && !self.durability().is_persisted()
            })
            .map_or(through, |persistence| through.min(persistence.written_op()))
    }

    pub(super) fn request_flush(&mut self, through: u64) {
        self.defer_flush(through);
        self.maintenance.flush_needs_drain = true;
        self.notify_io();
    }

    pub(super) fn finish_flush(&mut self) {
        if let Some(through) = self.maintenance.flush_through.take() {
            self.flush_completed_through = Some(through);
        }
        self.maintenance.flush_needs_drain = false;
        self.maintenance.transfer_flush = false;
        self.release_flush_drain();
    }

    fn release_flush_drain(&mut self) {
        if let Some(drain) = self.maintenance.flush_drain.take()
            && let Some(persistence) = self.persistence.as_ref()
        {
            persistence.finish_drain(&drain);
        }
    }

    /// Whether the next offer round hashes against a pinned plan, instead of
    /// returning at once to wait for the pin.
    #[must_use]
    pub fn transfer_plan_pinned(&self) -> bool {
        matches!(
            *self.transfer_plan.borrow(),
            Some(TransferPlanSlot::Pinned(_))
        )
    }

    /// Empties the transfer plan slot. A pinned plan kept the shard's shed
    /// out of the repair ring, so the ring queues for the shed again.
    pub(crate) fn drop_transfer_plan(&self) {
        if matches!(
            self.transfer_plan.borrow_mut().take(),
            Some(TransferPlanSlot::Pinned(_))
        ) {
            self.log.journal().inner.queue_ring_shed();
        }
    }

    /// The plan an offer round hashes against, or `None` while the flush that
    /// has to come before it runs. A mounted owner pins the plan in the I/O
    /// turn that finds every applied op in its segment, so commits landing
    /// between rounds cannot starve it. One without an owner flushes and
    /// captures inline.
    pub(crate) async fn request_transfer_plan(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Option<Rc<crate::state_transfer::TransferPlan>>, PartitionTransferUnavailable> {
        if !self.has_io_dispatcher() {
            if !self
                .flush_committed_messages(config)
                .await
                .map_err(PartitionTransferUnavailable::FlushFailed)?
            {
                return Ok(None);
            }
            return self.capture_transfer_plan().map(|plan| Some(Rc::new(plan)));
        }
        if self.fatal.is_some() {
            return Err(PartitionTransferUnavailable::FlushFailed(
                IggyError::CannotSyncFile,
            ));
        }
        // An install or a quarantine rewrites the files a plan names.
        if self.transition.is_some() || self.io_active.is_retiring() {
            return Ok(None);
        }
        let slot = self.transfer_plan.borrow_mut().take();
        match slot {
            Some(TransferPlanSlot::Pinned(plan)) => {
                *self.transfer_plan.borrow_mut() = Some(TransferPlanSlot::Pinned(Rc::clone(&plan)));
                Ok(Some(plan))
            }
            Some(TransferPlanSlot::Failed(error)) => Err(*error),
            Some(TransferPlanSlot::Wanted) | None => {
                *self.transfer_plan.borrow_mut() = Some(TransferPlanSlot::Wanted);
                self.notify_io();
                Ok(None)
            }
        }
    }

    /// Pins the plan a transfer request waits for in the turn that finds every
    /// applied op in its segment, flushing the applied prefix first while any
    /// of it is still resident.
    pub(super) fn drive_transfer_plan(&mut self) -> bool {
        if !matches!(*self.transfer_plan.borrow(), Some(TransferPlanSlot::Wanted))
            // Unlike a history transition, an outbound offer cannot unblock
            // apply. Do not let its flush merge into a parked force flush.
            || self.maintenance.flush_through.is_some()
            || self.history_writes_pending()
        {
            return false;
        }
        let commit_min = self.consensus.commit_min();
        if self.materializable_prefix_len(commit_min) > 0 {
            self.maintenance.transfer_flush = true;
            self.defer_flush(commit_min);
            self.notify_io();
            return true;
        }
        // A flush through a committed op the walk has not applied yet leaves
        // its bytes in the segments, past the op the plan would name.
        if self.consensus.commit_max() > commit_min
            && !commit_min
                .checked_add(1)
                .is_some_and(|next| self.log.journal().inner.holds_op(next))
        {
            return false;
        }
        let slot = match self.capture_transfer_plan() {
            Ok(plan) => TransferPlanSlot::Pinned(Rc::new(plan)),
            Err(error) => TransferPlanSlot::Failed(Box::new(error)),
        };
        *self.transfer_plan.borrow_mut() = Some(slot);
        true
    }

    fn drive_shutdown_io(&mut self) -> crate::PartitionIoStep {
        if !self.materialization_missing
            && matches!(
                self.maintenance.shutdown,
                Some(
                    PartitionShutdownPhase::CheckpointHold
                        | PartitionShutdownPhase::DrainWriters
                        | PartitionShutdownPhase::Collapse
                        | PartitionShutdownPhase::Complete
                )
            )
            && self
                .flush_completed_through
                .is_none_or(|through| through < self.shutdown_flush_target())
        {
            self.maintenance.shutdown_drain = None;
            self.maintenance.shutdown = Some(PartitionShutdownPhase::DrainAccepted);
        }
        match self.maintenance.shutdown {
            Some(PartitionShutdownPhase::DrainAccepted) => {
                if !self.no_ack.is_empty() || self.consensus.request_queue_len() > 0 {
                    return crate::PartitionIoStep::Pending;
                }
                // A stopping backup may never ack the uncommitted pipeline tail.
                self.request_flush(self.shutdown_flush_target());
                self.maintenance.shutdown = Some(PartitionShutdownPhase::Flush);
                crate::PartitionIoStep::Progress
            }
            Some(PartitionShutdownPhase::Flush)
                if self.maintenance.flush_through.is_none() && self.materialization.is_none() =>
            {
                self.maintenance.shutdown = Some(if self.holds_shutdown_for_checkpoint() {
                    PartitionShutdownPhase::CheckpointHold
                } else {
                    PartitionShutdownPhase::DrainWriters
                });
                crate::PartitionIoStep::Progress
            }
            Some(PartitionShutdownPhase::CheckpointHold) => {
                if self.holds_shutdown_for_checkpoint() {
                    return crate::PartitionIoStep::Pending;
                }
                self.maintenance.shutdown = Some(PartitionShutdownPhase::DrainWriters);
                crate::PartitionIoStep::Progress
            }
            Some(PartitionShutdownPhase::DrainWriters) => {
                match self.drain_wal_for_shutdown() {
                    None => return crate::PartitionIoStep::Pending,
                    Some(Ok(())) => {}
                    Some(Err(error)) => {
                        warn!(target: "partitions::iggy_partition", %error, "partition shutdown could not drain its WAL");
                        self.fence_flush_failure();
                        self.maintenance.shutdown = Some(PartitionShutdownPhase::Complete);
                        return crate::PartitionIoStep::Progress;
                    }
                }
                self.maintenance.shutdown = Some(if self.materialization_missing {
                    PartitionShutdownPhase::Complete
                } else {
                    PartitionShutdownPhase::Collapse
                });
                crate::PartitionIoStep::Progress
            }
            Some(PartitionShutdownPhase::Collapse) => {
                let verdict = self
                    .collapse_superblock_intent()
                    .map_or(crate::PartitionIoVerdict::Ready, |intent| {
                        self.request_superblock_intent(intent)
                    });
                if verdict == crate::PartitionIoVerdict::Pending {
                    return crate::PartitionIoStep::Pending;
                }
                if verdict == crate::PartitionIoVerdict::Failed {
                    warn!(
                        target: "partitions::iggy_partition",
                        namespace_raw = self.namespace().inner(),
                        "could not collapse the offset reservation on shutdown; the restart will retain its gap"
                    );
                }
                self.maintenance.shutdown = Some(PartitionShutdownPhase::Complete);
                crate::PartitionIoStep::Progress
            }
            _ => crate::PartitionIoStep::Pending,
        }
    }

    fn finish_shutdown_without_flush(&mut self) {
        if !self
            .maintenance
            .shutdown
            .is_some_and(|phase| phase != PartitionShutdownPhase::Complete)
        {
            return;
        }
        // Interrupted file jobs keep their resources, but accepted WAL writes
        // still need to reach the recovery frontier before shutdown completes.
        match self.drain_wal_for_shutdown() {
            None => return,
            Some(Err(error)) => {
                warn!(target: "partitions::iggy_partition", %error, "partition could not drain its WAL on shutdown");
            }
            Some(Ok(())) => {}
        }
        self.maintenance.shutdown = Some(PartitionShutdownPhase::Complete);
    }

    /// Publishes what the WAL accepted, because recovery keeps only the segment
    /// bytes that the durable WAL frontier covers. `None` while the drain runs.
    fn drain_wal_for_shutdown(&mut self) -> Option<std::io::Result<()>> {
        let Some(persistence) = &self.persistence else {
            return Some(Ok(()));
        };
        if self.maintenance.shutdown_drain.is_none() && persistence.segment_checkpoint().is_some() {
            persistence.sync();
        }
        self.start_persistence();
        let now = self.consensus.message_bus().monotonic_now();
        let drain = self
            .maintenance
            .shutdown_drain
            .get_or_insert_with(|| persistence.begin_drain(now));
        match persistence.observe_drain(drain, now) {
            Ok(false) => None,
            Ok(true) => Some(Ok(())),
            Err(error) => Some(Err(error)),
        }
    }

    // Shutdown rejects repair, so only the locally applicable prefix can be
    // flushed. Accepted WAL entries above it are kept by the writer drain.
    fn shutdown_flush_target(&self) -> u64 {
        let applied = self.consensus.commit_min();
        // Neither a receive-side transfer nor view-log proof can wait on a
        // peer during shutdown. The commit walk cannot pass either one.
        if self.consensus.is_transferring()
            || !self
                .consensus
                .view_log_entry_proven(applied.saturating_add(1))
        {
            return applied;
        }
        let mut through = self.consensus.commit_max();
        if self.view_fenced() {
            through = through.min(self.recovered_commit);
        }
        if let Some(persistence) = &self.persistence {
            through = through.min(persistence.head());
        }
        self.log
            .journal()
            .inner
            .held_through_until(applied, through)
    }

    pub(super) async fn resume_pending_prepare_ack(&self) -> bool {
        if self.consensus.needs_superblock_persist() {
            return false;
        }
        let header = self
            .pending_persisted_acks
            .borrow()
            .first_key_value()
            .map(|(_, header)| *header);
        let Some(header) = header else {
            return false;
        };
        if self
            .log
            .journal()
            .inner
            .repair_header(header.op)
            .is_none_or(|stored| stored.checksum != header.checksum)
        {
            let _: Option<PrepareHeader> =
                self.pending_persisted_acks.borrow_mut().remove(&header.op);
            return true;
        }
        if !self.send_prepare_ok(&header).await {
            return false;
        }
        let _: Option<PrepareHeader> = self.pending_persisted_acks.borrow_mut().remove(&header.op);
        true
    }

    pub(super) async fn finish_pending_commit(&mut self, config: &PartitionsConfig) {
        if let Some(committed) = self.publish_pending_commit() {
            let committed_count = committed.len();
            self.deliver_commit_replies(committed).await;
            self.drain_no_ack().await;
            self.drain_request_queue_into_prepares(committed_count)
                .await;
        }
        self.flush_held_by_checkpoint(config).await;
    }

    /// Runs the flush that a commit left for the end of the checkpoint, since
    /// no later commit may come to find it due. The I/O lane runs it where
    /// there is one.
    pub(super) async fn flush_held_by_checkpoint(&mut self, config: &PartitionsConfig) {
        if self.has_io_dispatcher() {
            self.schedule_held_flush();
            return;
        }
        let Some(through) = self.take_held_flush() else {
            return;
        };
        match self.commit_messages_inner(config, true, through).await {
            Ok(true) => {}
            Ok(false) => self.maintenance.flush_after_checkpoint = Some(through),
            Err(error) => {
                warn!(target: "partitions::iggy_partition", namespace_raw = self.namespace().inner(), %error, "flush after a checkpoint failed");
                self.fence_flush_failure();
            }
        }
    }

    /// Hands a held flush to the I/O lane. The shard tick calls this too,
    /// because a full inbox drops the notice that the checkpoint ended.
    pub(super) fn schedule_held_flush(&mut self) {
        if self.has_io_dispatcher()
            && let Some(through) = self.take_held_flush()
        {
            self.defer_flush(through);
            self.notify_io();
        }
    }

    /// The op to flush through, once neither a checkpoint nor a commit is in
    /// the way. `None` as well when another flush covered it meanwhile, and
    /// during an install, which takes the segments away before the journal.
    fn take_held_flush(&mut self) -> Option<u64> {
        // Through the shared borrow, since a mutable one boxes idle state.
        let through = self.maintenance.flush_after_checkpoint?;
        if self.fatal.is_some()
            || matches!(
                self.transition,
                Some(PendingPartitionTransition::Install(_))
            )
            || self.pending_commit.is_some()
            || self.persistence_checkpoint_pending()
        {
            return None;
        }
        self.maintenance.flush_after_checkpoint = None;
        // The shutdown flushes on its own.
        (!self.is_shutting_down() && self.materializable_prefix_len(through) > 0).then_some(through)
    }

    pub(crate) fn invalidate_workerless_offset_files(&self) {
        self.workerless_offset_files.clear();
    }

    /// Checksum of the prepare accepted into this replica's WAL at `op`, readable after
    /// the journal has evicted the header and until a checkpoint reclaims it.
    #[must_use]
    pub fn wal_checksum(&self, op: u64) -> Option<u128> {
        self.persistence
            .as_ref()
            .and_then(|persistence| persistence.checksum(op))
    }

    /// The commit fault that fenced this partition, if one has.
    #[must_use]
    pub const fn fatal(&self) -> Option<&FatalCommit> {
        self.fatal.as_ref()
    }

    /// Consecutive superblock write failures for this group, for the shard's
    /// wedge fail-stop. A partition that cannot record its state withholds every
    /// view-scoped send and refuses every append, so past some window it is
    /// serving nothing and a supervisor should be handling it instead.
    #[must_use]
    pub const fn superblock_write_failures(&self) -> u64 {
        self.superblock_write_failures.get()
    }

    /// Fence this partition after the shutdown flush failed to persist its
    /// committed journal prefix: that data is cluster-committed and now lives
    /// only in this process's memory, so the shard must not report a clean
    /// exit over it. A fault the commit path already recorded is kept, since
    /// it names the op that first diverged; `commit_min` here only bounds
    /// where the unpersisted prefix ends.
    pub const fn fence_flush_failure(&mut self) {
        if self.fatal.is_none() {
            self.fatal = Some(FatalCommit {
                namespace_raw: self.namespace().inner(),
                op: self.consensus.commit_min(),
                operation: Some(Operation::SendMessages),
            });
        }
    }

    pub(crate) const fn fence_install_failure(&mut self, op: u64) {
        if self.fatal.is_none() {
            self.fatal = Some(FatalCommit {
                namespace_raw: self.consensus.group(),
                op,
                operation: Some(Operation::SendMessages),
            });
        }
    }

    /// Whether this partition is backed by an on-disk directory rather than
    /// purely in-memory storage.
    #[must_use]
    pub const fn has_partition_dir(&self) -> bool {
        self.partition_dir.is_some()
    }

    pub(crate) fn partition_dir(&self) -> Option<String> {
        if self.partition_dir.is_some() {
            return self.partition_dir.clone();
        }
        // Writer-derived fallback for partitions built without
        // `set_partition_dir`. Unreliable mid-rotation: sealed segments
        // drop their writer, so prefer the stored path above.
        self.log
            .messages_writers()
            .iter()
            .rev()
            .flatten()
            .next()
            .and_then(|writer| {
                std::path::Path::new(&writer.path())
                    .parent()
                    .map(|dir| dir.to_string_lossy().into_owned())
            })
    }

    /// [`Self::partition_dir`] upgraded with the reason a dir is absent, so a
    /// disk poll can tell file-less (simulated) storage from a live partition
    /// whose dir is transiently unresolvable mid-rotation. Storage readers,
    /// unlike writers, survive segment sealing, so any present reader or
    /// writer proves file-backed data exists behind the missing dir.
    pub(super) fn partition_dir_resolution(&self) -> PartitionDirResolution {
        if let Some(dir) = self.partition_dir() {
            return PartitionDirResolution::Resolved(dir);
        }
        let file_backed =
            self.log.storages().iter().any(|storage| {
                storage.messages_reader.is_some() || storage.messages_size.is_some()
            });
        if file_backed {
            PartitionDirResolution::Unresolvable
        } else if self.peer_log.is_some() {
            // A partition without files that follows a peer's log reads each
            // segment from the peer's store. Its polls only name the indexes
            // that they fetch after a directory, and the peer's store keeps
            // them, so a name of this incarnation stands in for one.
            PartitionDirResolution::Resolved(format!(
                "in-memory/{}-{}",
                self.namespace().inner(),
                self.created_revision()
            ))
        } else {
            PartitionDirResolution::NoFiles
        }
    }

    /// The directory where the polls of remote segments put the `.index`
    /// files that they fetch, `None` while they fetch none.
    pub(crate) fn fetched_index_dir(&self) -> Option<String> {
        match self.partition_dir_resolution() {
            PartitionDirResolution::Resolved(directory) => Some(directory),
            PartitionDirResolution::NoFiles | PartitionDirResolution::Unresolvable => None,
        }
    }

    pub(super) fn has_persisted_segment_bytes(&self) -> bool {
        self.log
            .segments()
            .iter()
            .any(|segment| segment.size.as_bytes_u64() > 0)
    }

    /// Mean encoded bytes per committed message, including its share of the
    /// batch headers, or `None` while the partition has committed nothing.
    ///
    /// Both counters are relaxed loads that retention also decrements, so this
    /// is a hint. It sizes the reads of a disk poll and what they reserve,
    /// where being wrong costs an extra read or a shorter reply.
    pub(super) fn mean_encoded_message_size(&self) -> Option<u32> {
        let messages = self.stats.messages_count_inconsistent();
        let bytes = self.stats.size_bytes_inconsistent();
        (messages > 0).then(|| u32::try_from(bytes / messages).unwrap_or(u32::MAX))
    }

    /// The bytes that a poll for `count` messages is expected to read, at
    /// least what a read allocates for the widest batch the partition knows
    /// of, as a read takes whole batches. `None` while the partition has
    /// committed nothing.
    ///
    /// An expectation, not a bound: a batch can be wider. A read that budgets
    /// for it needs [`crate::PollPlan::with_first_batch_limit`].
    #[must_use]
    pub fn expected_poll_bytes(&self, count: u32) -> Option<u32> {
        let selected =
            u64::from(self.mean_encoded_message_size()?).saturating_mul(u64::from(count));
        let bytes = match self.read_policy.widest_batch() {
            0 => selected,
            widest => {
                let widest = usize::try_from(widest).unwrap_or(usize::MAX);
                selected.max(prepare_allocation(widest) as u64)
            }
        };
        Some(u32::try_from(bytes).unwrap_or(u32::MAX))
    }
}
