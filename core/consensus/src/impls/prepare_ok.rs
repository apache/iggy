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

use super::{LoopbackNotifier, PipelineEntry, PrepareOkOutcome, VsrConsensus};

use crate::{
    AckLogEvent, Consensus, IgnoreReason, Pipeline, PlaneKind, ReplicaLogContext, SimEventKind,
    emit_sim_event,
};
use iggy_binary_protocol::{Command, GenericHeader, PrepareOkHeader};
use message_bus::{MessageBus, SendError};
use server_common::iobuf::Frozen;
use server_common::{MESSAGE_ALIGN, Message};

impl<B: MessageBus, P: Pipeline<Entry = PipelineEntry>> VsrConsensus<B, P> {
    /// Handle a `PrepareOk` message from a replica.
    ///
    /// Returns rich ack-progress information for structured logging.
    /// Caller (`on_ack`) should validate `is_primary` and status before calling.
    ///
    /// # Panics
    /// - If `header.command` is not `Command::PrepareOk`.
    /// - If `header.replica >= self.replica_count.get()`.
    pub fn handle_prepare_ok(
        &self,
        plane: PlaneKind,
        header: &PrepareOkHeader,
    ) -> PrepareOkOutcome {
        assert_eq!(header.command, Command::PrepareOk);
        assert!(
            header.replica < self.replica_count.get(),
            "handle_prepare_ok: invalid replica {}",
            header.replica
        );

        // Ignore if from older view
        if header.view < self.view() {
            return PrepareOkOutcome::Ignored {
                reason: IgnoreReason::OlderView,
            };
        }

        // Ignore if from newer view
        if header.view > self.view() {
            return PrepareOkOutcome::Ignored {
                reason: IgnoreReason::NewerView,
            };
        }

        // Ignore if syncing
        if self.is_transferring() {
            return PrepareOkOutcome::Ignored {
                reason: IgnoreReason::StateTransfer,
            };
        }

        // Find the prepare in our pipeline
        let mut pipeline = self.pipeline.borrow_mut();

        let Some(entry) = pipeline.entry_by_op_mut(header.op) else {
            // Not in pipeline - could be old/duplicate or already committed
            return PrepareOkOutcome::Ignored {
                reason: IgnoreReason::UnknownPrepare,
            };
        };

        // Verify checksum matches
        if entry.header.checksum != header.prepare_checksum {
            return PrepareOkOutcome::Ignored {
                reason: IgnoreReason::ChecksumMismatch,
            };
        }

        // Check for duplicate ack
        if entry.has_ack(header.replica) {
            return PrepareOkOutcome::Ignored {
                reason: IgnoreReason::DuplicateAck,
            };
        }

        // Record the ack from this replica
        let ack_count = entry.add_ack(header.replica);
        let quorum = self.quorum_replication();
        let quorum_reached = ack_count >= quorum && !entry.ok_quorum_received;

        // Check if we've reached quorum
        if quorum_reached {
            entry.ok_quorum_received = true;
        }

        drop(pipeline);
        self.note_backup_ack(header.replica, header.op);

        emit_sim_event(
            SimEventKind::PrepareAcked,
            &AckLogEvent {
                replica: ReplicaLogContext::from_consensus(self, plane),
                op: header.op,
                prepare_checksum: header.prepare_checksum,
                ack_from_replica: header.replica,
                ack_count,
                quorum,
                quorum_reached,
            },
        );

        PrepareOkOutcome::Accepted {
            ack_count,
            quorum_reached,
        }
    }

    /// Handle a `PrepareOk` for an op this primary already committed.
    ///
    /// It counts toward no quorum, but it shows the backup holds the op, so a
    /// `Commit` withheld from it until then goes out on the next tick. The
    /// caller ran `ack_preflight`; the pipeline no longer holds the op.
    pub fn handle_late_prepare_ok(&self, header: &PrepareOkHeader) {
        if header.view == self.view()
            && header.op <= self.commit_min.get()
            && !self.is_transferring()
        {
            self.note_backup_ack(header.replica, header.op);
        }
    }

    /// Record that `replica` holds `op`, and wake the next tick if that makes
    /// it owed a `Commit`.
    pub(crate) fn note_backup_ack(&self, replica: u8, op: u64) {
        if replica == self.replica.get() {
            return;
        }
        let mut announcements = self.commit_announcements.borrow_mut();
        announcements.record_ack(replica, op, self.commit_min.get(), || {
            self.message_bus.monotonic_micros()
        });
        if announcements.owes(replica) {
            self.eager_commit.set(true);
        }
    }

    /// Enqueue a self-ack for the next owner service round.
    ///
    /// The queue holds one self-ack per pipeline slot. A primary that held its
    /// acks, as for its first superblock write, can release them after its
    /// backups committed the ops, more at once than the queue holds. `on_ack`
    /// ignores a self-ack whose prepare left the pipeline, so a full queue
    /// drops those.
    pub(crate) fn push_loopback(&self, message: Message<GenericHeader>) {
        let notify = {
            let mut queue = self.loopback_queue.borrow_mut();
            if queue.len() >= self.prepare_queue_max {
                queue.retain(|queued| self.pipeline_needs_self_ack(queued));
                if !self.pipeline_needs_self_ack(&message) {
                    return;
                }
            }
            assert!(
                queue.len() < self.prepare_queue_max,
                "loopback queue overflow: {} items",
                queue.len()
            );
            let was_empty = queue.is_empty();
            queue.push_back(message);
            was_empty
        };
        if notify {
            let notifier = self.loopback_notifier.borrow().clone();
            if let Some(notifier) = notifier {
                notifier.notify();
            }
        }
    }

    /// Whether the undrained loopback already carries this replica's `PrepareOk` for `op`.
    pub(super) fn loopback_holds_prepare_ok(&self, op: u64) -> bool {
        self.loopback_queue
            .borrow()
            .iter()
            .filter_map(Self::queued_prepare_ok)
            .any(|header| header.op == op)
    }

    /// Whether `on_ack` would still count `message`: the pipeline holds its prepare.
    fn pipeline_needs_self_ack(&self, message: &Message<GenericHeader>) -> bool {
        Self::queued_prepare_ok(message)
            .is_none_or(|header| self.pipeline_holds_entry(header.op, header.prepare_checksum))
    }

    pub(super) fn queued_prepare_ok(message: &Message<GenericHeader>) -> Option<&PrepareOkHeader> {
        if message.header().command != Command::PrepareOk {
            return None;
        }
        bytemuck::checked::try_from_bytes::<PrepareOkHeader>(
            &message.as_slice()[..size_of::<PrepareOkHeader>()],
        )
        .ok()
    }

    /// Drain all pending loopback messages into `buf`, leaving the queue empty.
    ///
    /// The caller must dispatch each drained message to the appropriate handler.
    pub fn drain_loopback_into(&self, buf: &mut Vec<Message<GenericHeader>>) {
        buf.extend(self.loopback_queue.borrow_mut().drain(..));
    }

    /// Registers existing work as well as future empty-to-nonempty edges.
    pub fn set_loopback_notifier(&self, notifier: Option<LoopbackNotifier>) {
        self.loopback_notifier.borrow_mut().clone_from(&notifier);
        if self.has_loopback()
            && let Some(notifier) = notifier
        {
            notifier.notify();
        }
    }

    /// Whether self-addressed messages wait in the loopback queue for the
    /// owner to drain.
    #[must_use]
    pub fn has_loopback(&self) -> bool {
        !self.loopback_queue.borrow().is_empty()
    }

    /// Send a message to `target`, routing self-addressed messages through the loopback queue.
    pub(crate) async fn send_or_loopback(&self, target: u8, message: Message<GenericHeader>) -> bool
    where
        B: MessageBus,
    {
        if target == self.replica.get() {
            self.push_loopback(message);
            return true;
        }
        match self.send_to_member(target, message.into_frozen()).await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(
                    target: "consensus::impls",
                    replica = self.replica.get(),
                    target,
                    "send_or_loopback failed: {error}"
                );
                false
            }
        }
    }

    /// Send to the node behind `member`. Every frame a group addresses to one
    /// of its own replicas goes through here, never straight to the bus.
    ///
    /// # Errors
    /// The bus error, or `ReplicaNotConnected` when `member` is outside the group.
    pub async fn send_to_member(
        &self,
        member: u8,
        message: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        let Some(node) = self.members.get().node(member) else {
            return Err(SendError::ReplicaNotConnected(member));
        };
        self.send_to_node(node, message).await
    }

    /// Send to `node`, a member of this group or a node that serves the history
    /// of a newer configuration than the one that this replica holds.
    ///
    /// # Errors
    /// The bus error.
    pub async fn send_to_node(
        &self,
        node: u8,
        message: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        let sent = self.message_bus.send_to_replica(node, message).await;
        if let Some(member) = self.members.get().member(node) {
            self.record_member_send(member, &sent);
        }
        sent
    }

    /// Record whether a frame sent to `member` reached a connected link. The
    /// shard calls it for each group of a Commit batch.
    pub fn record_member_send(&self, member: u8, sent: &Result<(), SendError>) {
        let unreachable = match sent {
            Ok(()) => Some(false),
            Err(SendError::ReplicaNotConnected(_) | SendError::ConnectionClosed) => Some(true),
            Err(_) => None,
        };
        if let Some(unreachable) = unreachable
            && let Some(bit) = 1_u32.checked_shl(u32::from(member))
        {
            if unreachable
                && let Some(progress) = self
                    .commit_announcements
                    .borrow_mut()
                    .replicas
                    .get_mut(usize::from(member))
            {
                progress.record_service_reply(self.now_ticks(), false);
            }
            let mask = self.member_unreachable.get();
            self.member_unreachable
                .set(if unreachable { mask | bit } else { mask & !bit });
        }
    }

    /// The transport to the other replicas and to clients.
    #[must_use]
    pub const fn message_bus(&self) -> &B {
        &self.message_bus
    }
}
