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
    IggyPartition, JournaledMessages, PREPARE_GAP_LOG_INTERVAL_MICROS, PartitionLifecycle,
    PendingConsumerOffsetCommit, PendingConsumerOffsetMutation,
    journaled_prepare_matches_retransmit, prepare_body_length,
};
use crate::state_machine::MachineCommand;
use crate::types::{COMMIT_WALK_OPS_MAX, FatalCommit};
use crate::view_fence::ViewWindowVerdict;
use crate::{AppendResult, PartitionsConfig};
use consensus::{
    Consensus, ContradictionSource, PartitionDiagEvent, Pipeline, PlaneKind, RepairEvidence,
    ReplicaLogContext, Sequencer, SimEventKind, ack_preflight, ack_quorum_reached,
    emit_namespace_progress_event, emit_partition_diag, fence_old_prepare_by_commit,
    repaired_frontier_update, repaired_prepare_evidence, replicate_frozen_prepare,
    replicate_preflight, restamp_prepare_view, verify_prepare_body, verify_prepare_header,
};
use iggy_binary_protocol::requests::system::RetireSessionsRequest;
use iggy_binary_protocol::{Operation, PrepareHeader, PrepareOkHeader, WireDecode};
use iggy_common::{IggyByteSize, IggyError};
use journal::superblock::SuperblockStore;
use message_bus::{MessageBus, is_auto_commit_client};
use server_common::Message;
use server_common::iobuf::Frozen;
use server_common::send_messages::BatchHeader;
use std::sync::atomic::Ordering;
use tracing::{debug, warn};

use journal::Journal;

#[derive(Clone, Copy)]
pub(super) enum PrepareSource {
    Projected,
    Received,
}

pub enum ReplicatedOperation {
    Append,
    Send,
    Offset(PendingConsumerOffsetCommit),
}

impl TryFrom<&Message<PrepareHeader>> for ReplicatedOperation {
    type Error = IggyError;

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only partition operations have a replayable body in the partition journal"
    )]
    fn try_from(message: &Message<PrepareHeader>) -> Result<Self, Self::Error> {
        let header = message.header();
        let body = message.body();
        match header.operation {
            operation if operation.is_partition_lifecycle() => {
                let _: PartitionLifecycle = PartitionLifecycle::decode(operation, body)?;
            }
            Operation::StateMachineCommand => {
                // Command ownership is checked at apply. Replay still requires a valid envelope.
                let _: MachineCommand<'_> =
                    MachineCommand::decode(body).map_err(|_| IggyError::InvalidCommand)?;
            }
            Operation::RollSegment if body.is_empty() => {}
            Operation::RetireSession => {
                let retirement = RetireSessionsRequest::decode_from(body)
                    .map_err(|_| IggyError::InvalidCommand)?;
                if retirement
                    .identities
                    .iter()
                    .any(|identity| is_auto_commit_client(identity.client_id))
                {
                    return Err(IggyError::InvalidCommand);
                }
            }
            Operation::SendMessages => return Ok(Self::Send),
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset => {
                return PendingConsumerOffsetCommit::decode(header, body).map(Self::Offset);
            }
            _ => return Err(IggyError::InvalidCommand),
        }
        Ok(Self::Append)
    }
}

pub fn checked_batch_last_offset(batch: &BatchHeader) -> Result<u64, IggyError> {
    let delta = batch
        .message_count
        .checked_sub(1)
        .ok_or(IggyError::InvalidCommand)?;
    batch
        .base_offset
        .checked_add(u64::from(delta))
        .ok_or(IggyError::CannotAppendMessage)
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether this replica applied the op of `header` already or holds this
    /// prepare, so a prepare that arrives again carries nothing new. A replay
    /// in a newer view rewrites only the view, so the checksum still matches.
    #[must_use]
    pub fn holds_prepare(&self, header: &PrepareHeader) -> bool {
        header.op <= self.consensus.commit_min()
            || self
                .log
                .journal()
                .inner
                .header_by_op(header.op)
                .is_some_and(|held| held.checksum == header.checksum)
    }

    /// # Panics
    /// Panics on a primary when a prepare's op is ahead of the local
    /// sequencer: journaling it would make the next op assignment collide,
    /// which is unrecoverable in place.
    pub async fn on_replicate(&mut self, message: Message<PrepareHeader>) {
        self.replicate(message, PrepareSource::Received).await;
    }

    pub(super) async fn replicate(
        &mut self,
        message: Message<PrepareHeader>,
        source: PrepareSource,
    ) {
        if self.refuses_prepares() {
            self.notify_io();
            return;
        }

        self.resynchronize_consumer_offset_reservations();
        let header = *message.header();
        // Only projection just sealed this buffer. A primary can also receive
        // a retransmit and must verify it like any other replica.
        let just_sealed = matches!(source, PrepareSource::Projected)
            && header.operation == Operation::SendMessages
            && self.consensus().is_primary();
        if !just_sealed && let Err(reason) = verify_prepare_header(&header) {
            self.log_invalid_prepare(&header, reason);
            return;
        }
        if !self.prepare_history_available(&header) {
            warn!(
                target: "partitions::iggy_partition",
                op = header.op,
                namespace_raw = header.group,
                "discarding prepare from unavailable partition history"
            );
            return;
        }
        let current_op = {
            let consensus = self.consensus();
            match replicate_preflight(consensus, &header) {
                Ok(current_op) => current_op,
                Err(reason) => {
                    emit_partition_diag(
                        tracing::Level::WARN,
                        &PartitionDiagEvent::new(
                            ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                            "ignoring prepare during replicate preflight",
                        )
                        .with_operation(header.operation)
                        .with_op(header.op)
                        .with_reason(reason.as_str()),
                    );
                    return;
                }
            }
        };
        let fenced_by_commit = fence_old_prepare_by_commit(self.consensus(), &header);
        if fenced_by_commit {
            self.answer_committed_retransmit(&message, &header).await;
            return;
        }
        // A Break drops the window from the broken op, inline or on the I/O lane
        // once a mounted partition's other history work settles. Either way this
        // prepare would sit above the cut on a head that does not chain to it.
        // The fence keeps its anchor. The primary resends only ops still short
        // of quorum, so gap repair, not a retransmit, may be what refills it.
        if self.consensus().is_follower() && self.offer_view_anchor(&header) {
            let verdict = self.prove_view_window().await;
            if matches!(verdict, Some(ViewWindowVerdict::Break { .. })) || self.refuses_prepares() {
                self.notify_io();
                return;
            }
        }

        let journal_holds_op = self.log.journal().inner.holds_op(header.op);
        if journal_holds_op {
            self.reack_journaled_prepare(&message, &header).await;
            return;
        }

        // A StartView can announce bodies this backup still lacks. Live
        // same-view retransmits may fill its next verified slot, unless the
        // parked log names another prepare there; repair frames above commit
        // still require the elected canonical headers.
        let is_backup = self.consensus().is_follower();
        if !self.admits_sequenced_prepare(&header, current_op, is_backup) {
            return;
        }
        if !just_sealed && let Err(reason) = verify_prepare_body(&header, message.as_slice()) {
            self.log_invalid_prepare(&header, reason);
            return;
        }
        // The primary also submits its own poll offset commits through on_replicate.
        let locally_sequenced =
            !is_backup && (header.operation != Operation::SendMessages || just_sealed);
        let Some(frozen_for_forward) = self
            .apply_sequenced_prepare(message, &header, locally_sequenced)
            .await
        else {
            return;
        };
        self.forward_sequenced_prepare(frozen_for_forward, &header, current_op, is_backup)
            .await;
    }

    fn log_invalid_prepare(&self, header: &PrepareHeader, reason: &str) {
        emit_partition_diag(
            tracing::Level::WARN,
            &PartitionDiagEvent::new(
                self.diag_ctx(),
                "discarding prepare that failed its own integrity check",
            )
            .with_operation(header.operation)
            .with_op(header.op)
            .with_reason(reason),
        );
    }

    /// Answer a retransmit of an op this replica committed: re-ack it when the
    /// retained bytes prove it is the same prepare, unless it contradicts the
    /// applied log.
    async fn answer_committed_retransmit(
        &self,
        message: &Message<PrepareHeader>,
        header: &PrepareHeader,
    ) {
        if self.consensus().contradicts_applied_log(
            PlaneKind::Partitions,
            ContradictionSource::Prepare,
            header.view,
            [header],
            |op| self.applied_header(op),
        ) {
            return;
        }
        emit_partition_diag(
            tracing::Level::DEBUG,
            &PartitionDiagEvent::new(self.diag_ctx(), "received committed prepare retransmission")
                .with_operation(header.operation)
                .with_op(header.op),
        );
        // A new primary may still need quorum for an op committed here.
        // Retained bytes prove its identity, or the header and the batch
        // checksum kept for a body that went back to its segment. The ack
        // gate proves durability.
        let journal = &self.log.journal().inner;
        let same_prepare = journal.repair_entry(header.op).map_or_else(
            || {
                journal
                    .evicted_header(header.op)
                    .is_some_and(|released| released.matches_retransmit(message))
            },
            |journaled| journaled_prepare_matches_retransmit(&journaled, message),
        );
        if same_prepare {
            let _: bool = self.send_prepare_ok(header).await;
        }
    }

    /// Re-ack a retransmit of a prepare the journal holds, and forward it
    /// again, restamped for the current view. A copy that differs from the
    /// journaled entry is refused.
    async fn reack_journaled_prepare(
        &self,
        message: &Message<PrepareHeader>,
        header: &PrepareHeader,
    ) {
        // Re-ack retransmissions so a lost acknowledgement cannot stall commit.
        emit_partition_diag(
            tracing::Level::DEBUG,
            &PartitionDiagEvent::new(self.diag_ctx(), "journal already holds prepare, re-acking")
                .with_operation(header.operation)
                .with_op(header.op),
        );
        let Some(journaled) = self.log.journal().inner.repair_entry(header.op) else {
            emit_partition_diag(
                tracing::Level::ERROR,
                &PartitionDiagEvent::new(
                    self.diag_ctx(),
                    "journal header exists without matching prepare bytes",
                )
                .with_operation(header.operation)
                .with_op(header.op),
            );
            return;
        };
        if !journaled_prepare_matches_retransmit(&journaled, message) {
            emit_partition_diag(
                tracing::Level::WARN,
                &PartitionDiagEvent::new(
                    self.diag_ctx(),
                    "rejecting retransmitted prepare that differs from the journaled entry",
                )
                .with_operation(header.operation)
                .with_op(header.op),
            );
            return;
        }
        let Some(frozen_for_forward) = restamp_prepare_view(journaled, header.view) else {
            emit_partition_diag(
                tracing::Level::ERROR,
                &PartitionDiagEvent::new(
                    self.diag_ctx(),
                    "failed to restamp journaled prepare for retransmission",
                )
                .with_operation(header.operation)
                .with_op(header.op),
            );
            return;
        };
        let prepare_to_persist = self
            .persistence
            .as_ref()
            .map(|_| frozen_for_forward.clone());
        let consensus = self.consensus();
        if consensus.is_follower() && header.op > consensus.sequencer().current_sequence() {
            // Repair can hold this op above a hole, so the head moves only
            // along the contiguous run.
            self.advance_head_over_journaled_run();
            consensus.observe_prepare_timestamp(header.timestamp);
        }
        if let Err(error) = replicate_frozen_prepare(consensus, frozen_for_forward).await {
            let is_transport_error = error.is_transport();
            emit_partition_diag(
                if is_transport_error {
                    tracing::Level::WARN
                } else {
                    tracing::Level::ERROR
                },
                &PartitionDiagEvent::new(
                    self.diag_ctx(),
                    "failed to enqueue retransmitted prepare for replication",
                )
                .with_operation(header.operation)
                .with_op(header.op)
                .with_error(error.to_string()),
            );
            if !is_transport_error {
                return;
            }
        }
        if let Some(prepare) = prepare_to_persist
            && !self.submit_prepare_persistence(prepare, header.operation)
        {
            return;
        }
        let _: bool = self.send_prepare_ok(header).await;
    }

    /// Whether a prepare that no earlier gate answered goes on to the journal:
    /// a backup drops one above a gap, and a primary drops one ahead of its
    /// sequencer.
    fn admits_sequenced_prepare(
        &self,
        header: &PrepareHeader,
        current_op: u64,
        is_backup: bool,
    ) -> bool {
        if is_backup {
            let fills_announced_gap = header.op <= current_op
                && self.view_log_admits(header)
                && self
                    .log
                    .journal()
                    .inner
                    .repaired_window_shape(self.consensus().commit_min(), header.op - 1)
                    .complete
                && self.chains_to_journaled_predecessor(header);
            if header.op != current_op + 1 && !fills_announced_gap {
                // `sequence` is what separates the two shapes this line covers:
                // a forward gap (op above the sequencer, the hole the repair
                // driver closes) and a retransmit of an op this replica already
                // sequenced. Without it they read identically.
                self.record_prepare_gap(header, current_op, "dropping out-of-order prepare (gap)");
                // An op at or below the head is a retransmit, which the primary
                // sends straight to every backup that has not acknowledged it.
                return false;
            }
            // While a transfer re-arm waits, an op above a hole only grows a
            // journal that the install wipes. A `StartView` adopted in the wait
            // lifts the head above the hole, so the next live op passes the gap
            // check. The lowest missing op still lands, so the live stream can
            // fill the hole.
            if self.transfer_rearm.is_some() && header.op > self.held_through() + 1 {
                self.record_prepare_gap(
                    header,
                    current_op,
                    "dropping prepare above a hole while a transfer re-arm waits",
                );
                return false;
            }
        } else {
            // Primary: `push_prepare_entry` pre-advanced the sequencer, so a
            // locally-originated prepare always satisfies
            // `header.op == current_op`. The two violation directions carry
            // very different risk:
            // - below the sequencer: a duplicate delivery (parked-frame
            //   redispatch, retransmit echo) of an op this primary already
            //   sequenced. Proceeding is safe only because the two gates above
            //   already returned for every copy this replica can still see:
            //   `fence_old_prepare_by_commit` drops the executed ops and
            //   `journal_holds_op` the resident ones, so reaching here means
            //   the journal lacks this op and has to be given it. Apply is not
            //   idempotent: the journal's op index is last-write-wins, so
            //   appending an op it already holds would orphan the first copy.
            // - above the sequencer: journaling an op the sequencer has not
            //   assigned yet means the next local assignment would collide
            //   with it. Unreachable today (view fences run first, one
            //   primary per view, fanout targets only backups), so
            //   trip the invariant in debug; in release log loudly and drop
            //   rather than crash a library or corrupt op assignment.
            if header.op > current_op {
                debug_assert!(
                    header.op <= current_op,
                    "primary: prepare op {} ahead of sequencer {}; next op assignment would collide",
                    header.op,
                    current_op
                );
                emit_partition_diag(
                    tracing::Level::ERROR,
                    &PartitionDiagEvent::new(
                        self.diag_ctx(),
                        "primary prepare ahead of sequencer; dropping to avoid op-assignment collision",
                    )
                    .with_operation(header.operation)
                    .with_op(header.op),
                );
                return false;
            }
            if header.op < current_op {
                emit_partition_diag(
                    tracing::Level::WARN,
                    &PartitionDiagEvent::new(
                        self.diag_ctx(),
                        "primary received prepare below sequencer; applying idempotently",
                    )
                    .with_operation(header.operation)
                    .with_op(header.op)
                    .with_reason("duplicate delivery"),
                );
            }
        }
        true
    }

    /// Journal and apply the prepare, and return the frozen copy to forward.
    /// `None` when the apply failed, after a primary fenced the partition.
    async fn apply_sequenced_prepare(
        &mut self,
        message: Message<PrepareHeader>,
        header: &PrepareHeader,
        locally_sequenced: bool,
    ) -> Option<Frozen<4096>> {
        // The journal and primary fanout share the frozen allocation.
        let replicated_result = if !locally_sequenced && header.operation == Operation::SendMessages
        {
            self.append_received_send_messages_to_journal(message).await
        } else {
            self.apply_replicated_operation(message).await
        };
        let frozen_for_forward = match replicated_result {
            Ok(frozen) => frozen,
            Err(error) => {
                // A replica refusing a received send here is expected: it rejects
                // any prepare whose `base_offset` does not continue its own
                // counter, which is exactly what a dropped or out-of-order
                // prepare leaves, and withholding `PrepareOk` is the fail-closed
                // answer. The primary retransmits, journal repair fills the gap,
                // and the group elects around the replica if it cannot catch up.
                // Nothing here is owed an ack this replica already skipped.
                //
                // For a local prepare the same return is unrecoverable. The op is
                // already in the pipeline with the sequencer advanced past it
                // (`push_prepare_entry`), and this sits ahead of
                // `send_prepare_ok`, so it never gets its ack and `commit_max`
                // can never pass it: every later op journals fine and queues
                // behind it forever. Nothing lifts that: the op never reached
                // the journal, so `retry_local_write` has nothing to re-submit,
                // and a solo group never starts a view change. Clients get no
                // reply at all, since replies are generated on commit, so they
                // wait out their read timeout, and once the queues fill so does
                // every send after.
                //
                // So fence there, the way a failed local commit of a
                // cluster-committed op does: the shard picks `fatal` up on its
                // next tick and takes the node down. A one-second superblock
                // backoff must not cost a partition the rest of the process's
                // life in the dark.
                emit_partition_diag(
                    if locally_sequenced {
                        tracing::Level::ERROR
                    } else {
                        tracing::Level::WARN
                    },
                    &PartitionDiagEvent::new(
                        self.diag_ctx(),
                        if locally_sequenced {
                            "failed to apply an operation this replica sequenced; \
                             fencing the partition and shutting down"
                        } else {
                            "failed to apply replicated partition operation"
                        },
                    )
                    .with_operation(header.operation)
                    .with_op(header.op)
                    .with_error(error.to_string()),
                );
                if locally_sequenced && self.fatal.is_none() {
                    self.fatal = Some(FatalCommit {
                        namespace_raw: self.namespace().inner(),
                        op: header.op,
                        operation: Some(header.operation),
                    });
                }
                return None;
            }
        };
        Some(frozen_for_forward)
    }

    /// Advance a backup's head over the journaled prepare, forward it, submit
    /// it for persistence and ack it.
    async fn forward_sequenced_prepare(
        &self,
        frozen_for_forward: Frozen<4096>,
        header: &PrepareHeader,
        current_op: u64,
        is_backup: bool,
    ) {
        let prepare_to_persist = self
            .persistence
            .as_ref()
            .map(|_| frozen_for_forward.clone());
        let forward_consensus = self.consensus();
        // Backup only: advance sequencer + checksum after journal append.
        // Pre-advance on failing apply would leave consensus claiming op N
        // while the journal has nothing. Retransmit of N would silently drop
        // as is_old_prepare (header.op <= current_sequence). The primary does
        // not re-set here because push_prepare_entry already advanced it. A
        // sibling request pipelined during the apply await would otherwise be
        // rewound to a stale op + parent, projecting a duplicate next.
        if is_backup {
            // Filling a lower slot must not rewind the announced head or parent.
            if header.op >= current_op {
                forward_consensus.sequencer().set_sequence(header.op);
                forward_consensus.set_last_prepare_checksum(header.checksum);
                // A filled hole joins the run that repair journaled above it.
                if header
                    .op
                    .checked_add(1)
                    .is_some_and(|next| self.log.journal().inner.holds_op(next))
                {
                    self.advance_head_over_journaled_run();
                }
            }
            if header.op <= current_op {
                // A parked log can name its head only by op. The body that
                // fills that head gives the view-log proof its header, as a
                // repaired body does.
                forward_consensus.note_repaired_view_header(*header, RepairEvidence::Proven);
            }
            forward_consensus.observe_prepare_timestamp(header.timestamp);
        }
        if let Err(error) = replicate_frozen_prepare(forward_consensus, frozen_for_forward).await {
            let is_transport_error = error.is_transport();
            emit_partition_diag(
                if is_transport_error {
                    tracing::Level::WARN
                } else {
                    tracing::Level::ERROR
                },
                &PartitionDiagEvent::new(
                    self.diag_ctx(),
                    "failed to enqueue prepare for replication",
                )
                .with_operation(header.operation)
                .with_op(header.op)
                .with_error(error.to_string()),
            );
            if !is_transport_error {
                return;
            }
        }

        {
            let consensus = self.consensus();
            emit_namespace_progress_event(
                SimEventKind::NamespaceProgressUpdated,
                &ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                header.op,
                consensus.pipeline_len(),
            );
        }

        if let Some(prepare) = prepare_to_persist
            && !self.submit_prepare_persistence(prepare, header.operation)
        {
            return;
        }
        let _: bool = self.send_prepare_ok(header).await;
    }

    /// Whether the parked log of the adopted view lets a live prepare fill a
    /// hole at or below the head.
    ///
    /// A backup keeps that log parked until the next view change, so a refusal
    /// while it is parked leaves every hole to journal repair. The preflight
    /// matched the view stamp, which only the primary of the view writes. So
    /// the log refuses only a prepare that it names differently, the rule of
    /// the repair ingest.
    fn view_log_admits(&self, header: &PrepareHeader) -> bool {
        let consensus = self.consensus();
        let journal = &self.log.journal().inner;
        let held_at = |op| {
            journal
                .header_by_op(op)
                .map(|held| (held, consensus.view_log_entry_proven(op)))
        };
        consensus
            .with_pending_view_log(|pending| {
                repaired_prepare_evidence(header, consensus.view(), Some(pending), held_at)
            })
            .is_none_or(|evidence| evidence == RepairEvidence::Proven)
    }

    /// Whether `header` chains onto the entry this replica holds one op below
    /// it, resident or retained for repair.
    fn chains_to_journaled_predecessor(&self, header: &PrepareHeader) -> bool {
        if header.op == 1 {
            header.parent == 0
        } else {
            self.log
                .journal()
                .inner
                .repair_header(header.op - 1)
                .is_some_and(|previous| previous.checksum == header.parent)
        }
    }

    fn record_prepare_gap(&self, header: &PrepareHeader, sequence: u64, message: &'static str) {
        self.prepare_gap_drops
            .set(self.prepare_gap_drops.get().saturating_add(1));
        if header.op > sequence.saturating_add(1) {
            self.prepare_gap_skipped_op
                .set(self.prepare_gap_skipped_op.get().max(header.op));
        }
        let now = self.consensus().message_bus().monotonic_micros();
        if now < self.prepare_gap_log_after.get() {
            return;
        }
        self.prepare_gap_log_after
            .set(now.saturating_add(PREPARE_GAP_LOG_INTERVAL_MICROS));
        emit_partition_diag(
            tracing::Level::WARN,
            &PartitionDiagEvent::new(self.diag_ctx(), message)
                .with_operation(header.operation)
                .with_op(header.op)
                .with_sequence(sequence),
        );
    }

    /// Move the head along the contiguous run the journal holds above it.
    ///
    /// DVC advertises the head and elections pick the highest, so a head above
    /// a hole can win a view it cannot walk. A hole stops the head, and the op
    /// that fills it, from repair or from the live stream, moves the head over
    /// every op journaled above it meanwhile. The checksum comes from the
    /// journaled header at the new head, so a lower backfill never rewinds the
    /// parent the next prepare chains onto. No append observes the timestamps
    /// of the passed ops: repair does not, and their live copies arrive below
    /// the head. The head's timestamp therefore joins the floor here.
    pub(super) fn advance_head_over_journaled_run(&self) {
        let consensus = self.consensus();
        let journal = &self.log.journal().inner;
        let Some((head, checksum)) =
            repaired_frontier_update(consensus.sequencer().current_sequence(), |op| {
                journal.header_by_op(op)
            })
        else {
            return;
        };
        consensus.sequencer().set_sequence(head);
        consensus.set_last_prepare_checksum(checksum);
        if let Some(header) = journal.header_by_op(head) {
            consensus.observe_prepare_timestamp(header.timestamp);
        }
    }

    /// Handle a backup's `PrepareOk`: once the prepare has its quorum and no
    /// checkpoint holds the commit, commit what the pipeline can persist.
    pub async fn on_ack(&mut self, message: Message<PrepareOkHeader>, config: &PartitionsConfig) {
        if self.fatal.is_some() {
            return;
        }
        self.resynchronize_consumer_offset_reservations();
        let header = *message.header();
        {
            let consensus = self.consensus();
            if let Err(reason) = ack_preflight(consensus) {
                emit_partition_diag(
                    tracing::Level::WARN,
                    &PartitionDiagEvent::new(
                        ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                        "ignoring ack during preflight",
                    )
                    .with_op(header.op)
                    .with_reason(reason.as_str()),
                );
                return;
            }

            if !consensus.pipeline_holds_entry(header.op, header.prepare_checksum) {
                consensus.handle_late_prepare_ok(&header);
                emit_partition_diag(
                    tracing::Level::DEBUG,
                    &PartitionDiagEvent::new(
                        ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                        "ack target prepare not in pipeline",
                    )
                    .with_op(header.op)
                    .with_prepare_checksum(header.prepare_checksum),
                );
                return;
            }
        }

        if !ack_quorum_reached(self.consensus(), PlaneKind::Partitions, &header) {
            return;
        }
        if self.commit_waits_for_checkpoint() {
            return;
        }

        if self.pending_commit.is_some() {
            self.handle_committed_entries(Vec::new(), config, true)
                .await;
            return;
        }

        let drained = self.select_persistable_commits(config);
        if drained.is_empty() {
            return;
        }

        self.handle_committed_entries(drained, config, true).await;
        {
            let consensus = self.consensus();
            emit_namespace_progress_event(
                SimEventKind::NamespaceProgressUpdated,
                &ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                consensus.commit_min(),
                consensus.pipeline_len(),
            );
        }
    }

    /// Apply the committed prefix this replica can reach, from the pipeline if
    /// the primary populated one and from the journal otherwise.
    ///
    /// The journal half is bounded by [`COMMIT_WALK_OPS_MAX`], for EVERY caller
    /// and not just the tick sweep: `on_commit`, `StartView` adoption, the
    /// post-transfer tail and the post-repair walk all reach this with the same
    /// resident backlog behind them, and all four run on the shard pump. The
    /// pipeline half is left alone, being the primary's own in-flight window,
    /// which the pipeline depth already caps.
    ///
    /// Nothing is lost by stopping early: the run is re-derived from
    /// `commit_min` on the next call, and the sweep's walk predicate stays true
    /// until the group drains, so the next tick resumes exactly here. The one
    /// caller with no next tick is the shutdown drain, and it is covered twice
    /// over: [`Self::flush_committed_messages`] persists the committed prefix
    /// by bytes rather than by walk, and what stays un-applied sits above the
    /// `commit_min` the superblock records, which is what makes the restarted
    /// replica ask its peers for it.
    pub async fn commit_journal(&mut self, config: &PartitionsConfig) {
        self.refresh_proof_walk_memory();
        if self.transition.is_some() || self.io_active.is_retiring() {
            self.notify_io();
            return;
        }

        if self.fatal.is_some()
            || self.materialization_missing
            || self.commit_waits_for_checkpoint()
            || self.consensus.view_log_unproven()
        {
            return;
        }
        self.resynchronize_consumer_offset_reservations();

        if self.pending_commit.is_some() {
            self.handle_committed_entries(Vec::new(), config, false)
                .await;
            return;
        }
        // After the in-flight commit: a proof that breaks truncates the journal.
        if self.view_fenced() {
            if !self.view_proof_deferred() {
                let _: Option<ViewWindowVerdict> = self.prove_view_window().await;
            }
            if self.view_fenced() && self.recovered_commit <= self.consensus.commit_min() {
                return;
            }
        }

        // The primary commits inline via `on_ack` (it drains its own pipeline).
        // Backups never populate the pipeline - they journal replicated prepares
        // in `apply_replicated_operation` - so the pipeline drain is empty for
        // them. Fall back to the journal so backups durably persist committed
        // data. `commit_messages` then flushes only the committed prefix and
        // keeps the uncommitted tail journal-resident, so a later commit of that
        // tail still finds its headers here (no wedge). Pipeline-first keeps a
        // freshly promoted primary (rebuilt pipeline) draining there, avoiding a
        // double-count against `advance_commit_min`.
        // A fenced pipeline holds unproven entries: only the journal walk, capped
        // at the recovered commit point, may take ops.
        let mut drained = if self.view_fenced() {
            Vec::new()
        } else {
            self.select_persistable_commits(config)
        };
        let send_client_replies = !drained.is_empty() && self.consensus.is_primary();
        if drained.is_empty() {
            drained = self.collect_committable_from_journal(COMMIT_WALK_OPS_MAX, config);
        }
        if drained.is_empty() {
            return;
        }

        self.handle_committed_entries(drained, config, send_client_replies)
            .await;
        {
            let consensus = self.consensus();
            emit_namespace_progress_event(
                SimEventKind::NamespaceProgressUpdated,
                &ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                consensus.commit_min(),
                consensus.pipeline_len(),
            );
        }
    }

    pub(super) fn select_persistable_commits(
        &self,
        config: &PartitionsConfig,
    ) -> Vec<PrepareHeader> {
        if self.transition.is_some() || self.io_active.is_retiring() {
            return Vec::new();
        }

        if self.pending_commit.is_some() {
            return Vec::new();
        }
        let Some(first) = consensus::peek_committable_head(self.consensus()) else {
            // A repairing backup has no pipeline, and its journal walk commits
            // only what the WAL accepted. Shutdown keeps repair history out.
            if self.maintenance.shutdown.is_none() {
                self.persist_repaired_prefix();
            }
            return Vec::new();
        };
        self.persist_repaired_prefix();
        // `select_commit` would turn the whole run down, so the primary does not
        // collect it again for each quorum that advances during the flush.
        if self.running_flush_blocks_commit(
            first.op,
            first.operation == Operation::SendMessages,
            config,
        ) {
            return Vec::new();
        }
        let through = self.persistence.as_ref().map_or_else(
            || self.consensus.commit_max(),
            |persistence| self.consensus.commit_max().min(persistence.head()),
        );
        let materialize = self.should_persist_messages(config);
        self.consensus.with_pipeline(|pipeline| {
            let mut selected = Vec::new();
            for op in first.op..=through {
                let Some(entry) = pipeline.entry_by_op(op) else {
                    break;
                };
                if !self.consensus.view_log_entry_proven(entry.header.op)
                    || !self.prepare_body_is_ready(&entry.header, materialize)
                {
                    break;
                }
                if self.no_ack.front().is_some_and(|head| {
                    entry
                        .local_order
                        .is_some_and(|order| order > head.local_order)
                }) {
                    break;
                }
                selected.push(entry.header);
            }
            selected
        })
    }

    /// Under a dispatcher a Replicated commit runs ahead of the WAL writer while
    /// [`PartitionPersistence::can_run_ahead`](crate::persistence::PartitionPersistence::can_run_ahead)
    /// allows it, and its flush takes the written prefix later, see `flushable_through`. Without
    /// one the commit flushes inline, so a due flush waits for the written body.
    fn prepare_body_is_ready(&self, header: &PrepareHeader, materialize: bool) -> bool {
        let dispatched = self.has_io_dispatcher();
        header.operation != Operation::SendMessages
            || (!self.durability().is_persisted() && !materialize && !dispatched)
            || self
                .persistence
                .as_ref()
                .filter(|persistence| persistence.segment_checkpoint().is_some())
                .is_none_or(|persistence| {
                    if self.durability().is_persisted() {
                        persistence.is_durable(header)
                    } else {
                        persistence.is_written(header)
                            || (dispatched && persistence.can_run_ahead())
                    }
                })
    }

    /// Committable entries (ops `commit_min+1 ..= commit_max`) read from the
    /// journal, for a backup whose pipeline is empty. Stops at the first missing
    /// op: a replication gap must not be skipped, or `advance_commit_min`'s
    /// sequential contract breaks.
    ///
    /// Reads resident headers only. The commit walk caps flushing at its last
    /// drained op, keeping later headers resident for the next bounded walk.
    pub(super) fn collect_committable_from_journal(
        &self,
        max_ops: usize,
        config: &PartitionsConfig,
    ) -> Vec<PrepareHeader> {
        if self.transition.is_some() || self.io_active.is_retiring() {
            return Vec::new();
        }

        let from_op = self.consensus.commit_min() + 1;
        if self.view_fenced() && self.recovered_commit < from_op {
            return Vec::new();
        }
        // `select_commit` would turn the whole run down, so a follower does not
        // collect it again for each prepare that arrives during the flush.
        if self.materialization.is_some()
            && let Some(first) = self.log.journal().inner.header_by_op(from_op)
            && self.running_flush_blocks_commit(
                from_op,
                first.operation == Operation::SendMessages,
                config,
            )
        {
            return Vec::new();
        }
        // Stop below the pipeline head. The drain above holds rather than pops
        // when the head is not the op owed next; walking that op out of the
        // journal instead advances `commit_min` past a still-resident entry, and
        // `on_ack` then finds the drain empty on every later ack -- no reply is
        // ever shipped and each stranded entry leaves its awaiter parked.
        //
        // Only a head at or above `from_op` lowers the ceiling: an absent head is
        // a backup's empty pipeline, and a lower head is already stranded and must
        // not freeze the walk on top of that.
        let commit_max = self.persistence.as_ref().map_or_else(
            || self.consensus.commit_max(),
            |persistence| self.consensus.commit_max().min(persistence.head()),
        );
        let commit_max = self
            .consensus
            .pipeline_head_header()
            .filter(|head| head.op >= from_op)
            .map_or(commit_max, |head| commit_max.min(head.op - 1));
        let commit_max = if self.view_fenced() {
            commit_max.min(self.recovered_commit)
        } else {
            commit_max
        };
        let materialize = self.should_persist_messages(config);
        self.log
            .journal()
            .inner
            .committed_headers_from(from_op, commit_max, max_ops)
            .into_iter()
            .take_while(|header| {
                self.consensus.view_log_entry_proven(header.op)
                    && self.prepare_body_is_ready(header, materialize)
            })
            .collect()
    }

    pub(super) async fn apply_replicated_operation(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> Result<Frozen<4096>, IggyError> {
        let header = *message.header();
        let replica_id = self.consensus.replica();
        let namespace_raw = self.consensus.group();

        match ReplicatedOperation::try_from(&message) {
            Ok(ReplicatedOperation::Append) => {
                let frozen = message.into_frozen();
                self.journal_append(frozen.clone()).await?;
                Ok(frozen)
            }
            Ok(ReplicatedOperation::Send) => {
                let frozen = self.append_send_messages_to_journal(message).await?;
                debug!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    replica = replica_id,
                    op = header.op,
                    namespace_raw,
                    operation = ?header.operation,
                    "replicated send_messages appended to partition journal"
                );
                Ok(frozen)
            }
            Ok(ReplicatedOperation::Offset(pending)) => {
                self.apply_replicated_offset_change(message, &header, pending)
                    .await
            }
            Err(error) => {
                warn!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    replica = replica_id,
                    namespace_raw,
                    op = header.op,
                    operation = ?header.operation,
                    %error,
                    "invalid replicated partition operation"
                );
                Err(error)
            }
        }
    }

    /// Journal a replicated consumer offset store or delete and stage it under the partition write lock.
    async fn apply_replicated_offset_change(
        &mut self,
        message: Message<PrepareHeader>,
        header: &PrepareHeader,
        pending: PendingConsumerOffsetCommit,
    ) -> Result<Frozen<4096>, IggyError> {
        let PendingConsumerOffsetCommit {
            kind,
            consumer_id,
            mutation,
            auto_commit,
            owner_generation,
        } = pending;
        let write_lock = self.write_lock.clone();
        let _guard = write_lock.lock().await;

        // Journal the prepare before staging so
        // `VsrAction::RetransmitPrepares` can read this op back
        // on a view change. Without the journal entry, the
        // `header_by_op` lookup in `on_replicate` would miss,
        // the gap check would drop the retransmit, and the
        // primary's pipeline would wedge indefinitely. Skip
        // the `journal.info` accounting: it counts SendMessages
        // batches for segment-commit thresholds, which do not
        // apply to offset ops.
        let frozen = message.into_frozen();
        self.journal_append(frozen.clone()).await?;

        let offset = match mutation {
            PendingConsumerOffsetMutation::Upsert(offset) => {
                self.stage_consumer_offset_upsert(
                    header.op,
                    kind,
                    consumer_id,
                    offset,
                    auto_commit,
                );
                Some(offset)
            }
            PendingConsumerOffsetMutation::Delete => {
                self.stage_consumer_offset_delete(header.op, kind, consumer_id);
                None
            }
        };
        if let Some(staged) = self.pending_consumer_offset_commits.get_mut(&header.op) {
            staged.owner_generation = owner_generation;
        }

        debug!(
            target: "iggy.partitions.diag",
            plane = "partitions",
            replica = self.consensus.replica(),
            op = header.op,
            namespace_raw = self.consensus.group(),
            operation = ?header.operation,
            consumer_kind = ?kind,
            consumer_id,
            offset = ?offset,
            "replicated consumer offset journaled and staged"
        );
        Ok(frozen)
    }

    /// Journal one prepare and record the mutation.
    ///
    /// Every partition-plane append goes through here. The DVC suffix snapshot is
    /// tagged by the head and the commit point, and a repair filling a body under
    /// a `StartView` this replica already adopted moves neither: the head is the
    /// announced one and the op is not committed yet. An append that skipped the
    /// counter would leave the header-only snapshot reading as current, and the
    /// merge takes a header no sender can serve as proof that sender never
    /// journaled the op.
    pub(super) async fn journal_append(&self, entry: Frozen<4096>) -> Result<(), IggyError> {
        let appended = self.log.journal().inner.append(entry.clone()).await;
        self.consensus.note_journal_mutation();
        if appended.is_ok() {
            self.note_journaled_batch(&entry);
            self.stamp_checkpoint_op();
        }
        appended.map_err(|_| IggyError::CannotAppendMessage)
    }

    async fn append_send_messages_to_journal(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> Result<Frozen<4096>, IggyError> {
        let write_lock = self.write_lock.clone();
        let _guard = write_lock.lock().await;
        self.stamp_and_append_messages(message)
            .await
            .map(|journaled| journaled.prepare)
    }

    pub(super) async fn append_received_send_messages_to_journal(
        &mut self,
        message: Message<PrepareHeader>,
    ) -> Result<Frozen<4096>, IggyError> {
        let write_lock = self.write_lock.clone();
        let _guard = write_lock.lock().await;
        let header = *message.header();
        if header.operation != Operation::SendMessages {
            return Err(IggyError::CannotAppendMessage);
        }
        let received = self.decode_received_batch(&message)?;
        let validated = received.header;
        if validated.message_count == 0 {
            return Err(IggyError::InvalidCommand);
        }
        let expected_offset = if self.offset_space.append_live {
            self.dirty_offset
                .load(Ordering::Relaxed)
                .checked_add(1)
                .ok_or(IggyError::CannotAppendMessage)?
        } else {
            0
        };
        // A linked batch keeps the stamps of the cluster that wrote it, so
        // its timestamp is not the prepare's, and the primary may have let
        // it continue the log above the next offset.
        let continues_log = if let Some(start) = received.linked {
            Self::linked_batch_continues_log(start, validated.base_offset, expected_offset)
        } else {
            if validated.base_timestamp != header.timestamp {
                return Err(IggyError::CannotAppendMessage);
            }
            validated.base_offset == expected_offset
                // The view this backup adopted dropped committed messages that
                // the primary had stamped, and it never mints their offsets
                // again. A backup without a live append counter or a journal
                // takes the primary's stamping, as repair does.
                || (self.consensus.adopted_below_known_commit()
                    && !self.offset_space.append_live
                    && self.log.journal().inner.last_op().is_none()
                    && validated.base_offset > expected_offset)
        };
        if continues_log {
            return self
                .append_stamped_messages(message, validated)
                .await
                .map(|journaled| journaled.prepare);
        }
        // Repair can journal ops above a hole and lift the dirty offset past
        // it, so the live prepare that fills the hole starts below that offset.
        // Chained to the entry below it, it carries the offsets the primary
        // stamped, which repair would journal for this op as well.
        let fills_hole = validated.base_offset < expected_offset
            && self
                .log
                .journal()
                .inner
                .last_op()
                .is_some_and(|last| last > header.op)
            && self.chains_to_journaled_predecessor(&header);
        if !fills_hole {
            return Err(IggyError::CannotAppendMessage);
        }
        self.append_canonical_send_messages(message, validated)
            .await
    }

    pub(super) async fn append_stamped_messages(
        &mut self,
        message: Message<PrepareHeader>,
        batch: BatchHeader,
    ) -> Result<JournaledMessages, IggyError> {
        let batch_messages_count = batch.message_count;
        if batch_messages_count == 0 {
            return Err(IggyError::CannotAppendMessage);
        }

        // What the segment holds of the batch: all of it, or the placed batch
        // that stands in for it.
        let batch_messages_size = prepare_body_length(&message);
        let last_dirty_offset = batch
            .base_offset
            .checked_add(u64::from(batch_messages_count) - 1)
            .ok_or(IggyError::CannotAppendMessage)?;

        // Admission must have covered this exact mint frontier before sequencing.
        if !self.offset_range_is_reserved(last_dirty_offset) {
            return Err(IggyError::CannotAppendMessage);
        }

        let segment_index = self.log.segments().len() - 1;
        let current_position = self.log.segments()[segment_index].current_position;
        let next_position = current_position
            .checked_add(batch_messages_size)
            .ok_or(IggyError::CannotAppendMessage)?;

        let mut journal_info = self.log.journal().info;
        journal_info.messages_count = journal_info
            .messages_count
            .checked_add(batch_messages_count)
            .ok_or(IggyError::CannotAppendMessage)?;
        journal_info.size = IggyByteSize::from(
            journal_info
                .size
                .as_bytes_u64()
                .checked_add(batch_messages_size)
                .ok_or(IggyError::CannotAppendMessage)?,
        );
        journal_info.current_offset = last_dirty_offset;
        if journal_info.first_timestamp == 0 {
            journal_info.first_timestamp = batch.base_timestamp;
        }
        journal_info.end_timestamp = batch.base_timestamp;
        journal_info.max_timestamp = journal_info.max_timestamp.max(batch.base_timestamp);

        let frozen = message.into_frozen();
        self.journal_append(frozen.clone()).await?;

        self.note_append_live();
        self.dirty_offset
            .store(last_dirty_offset, Ordering::Relaxed);
        self.log.segments_mut()[segment_index].current_position = next_position;
        self.log.journal_mut().info = journal_info;

        Ok(JournaledMessages {
            result: AppendResult::new(batch.base_offset, last_dirty_offset, batch_messages_count),
            prepare: frozen,
        })
    }
}
