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
    Disposition, IggyPartition, NoAckPhase, PROMOTION_DENIALS_MAX, PendingNoAck,
    committed_reply_body, segment_holding,
};
use crate::journal::MessageLookup;
use consensus::{
    Consensus, LocalRequestOrder, PartitionDiagEvent, Pipeline, PlaneKind, ReplicaLogContext,
    RequestLogEvent, Sequencer, SimEventKind, build_reply_from_request, emit_partition_diag,
    emit_sim_event,
};
use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch};
use iggy_binary_protocol::requests::partitions::{
    InstallConsumerGroupOwnerRequest, RetireConsumerGroupOwnersRequest,
    TransitionPartitionHistoryRequest,
};
use iggy_binary_protocol::requests::system::RetireSessionsRequest;
use iggy_binary_protocol::{AckLevel, Operation, ReplyHeader, RoutedRequestHeader, WireDecode};
use iggy_common::{ConsumerKind, IggyError};
use journal::superblock::SuperblockStore;
use message_bus::{MessageBus, is_auto_commit_client};
use server_common::Message;
use server_common::send_messages::{ChecksumMode, convert_request_message};
use server_common::sharding::IggyNamespace;

use tracing::warn;

/// Who hands a request to the partition. A send is taken only from the
/// source the partition's log comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestSource {
    /// A client of this cluster.
    Client,
    /// The node's upload path, with a placed batch.
    Placed,
    /// The node's link to another cluster, with a batch of that cluster.
    Linked,
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Starting `(segment index, byte position)` for a disk poll, resolved
    /// via each segment's sparse index cache. An index miss starts at the
    /// segment's first byte (the walk filters precisely).
    pub(super) fn disk_poll_start(&self, query: &MessageLookup) -> (usize, u64, Option<u64>) {
        let segments = self.log.segments();
        match query {
            MessageLookup::Offset { offset, .. } => {
                let segment_index = segment_holding(segments, *offset);
                let entry = self
                    .log
                    .segment_indexes(segment_index)
                    .and_then(|cache| cache.offset_lower_bound(*offset));
                let position = entry.map_or(0, |index| index.position);
                let entry_offset = entry.map(|index| index.offset).or_else(|| {
                    segments
                        .get(segment_index)
                        .map(|segment| segment.start_offset)
                });
                (segment_index, position, entry_offset)
            }
            MessageLookup::Timestamp { timestamp, .. } => {
                // Resolve the starting SEGMENT from segment metadata, not from
                // the per-segment index caches: sealed segments drop their
                // cache at rotation, and a cache miss must not read as "the
                // timestamp is not in this segment" (skipping a sealed segment
                // loses its messages). Timestamps are monotone across
                // segments, so the first segment whose max timestamp reaches
                // the query is the correct start; the walk filters precisely,
                // so an early start is safe.
                let segment_index = segments
                    .iter()
                    .position(|segment| segment.max_timestamp >= *timestamp)
                    .unwrap_or_else(|| segments.len().saturating_sub(1));
                let position = self
                    .log
                    .segment_indexes(segment_index)
                    .and_then(|cache| cache.timestamp_lower_bound(*timestamp))
                    .map_or(0, |index| index.position);
                (segment_index, position, None)
            }
        }
    }

    /// Project a client request into a prepare.
    ///
    /// A replay of a committed `(client, request)` is absorbed by this group's
    /// dedup slice; anything above the watermark projects into a prepare.
    /// Session lifecycle + eviction live on the metadata plane.
    ///
    /// `reply` is the in-process channel a `PartitionSubmit` carried in. When
    /// present the committed reply fires on it instead of going to the bus:
    /// the connection-owning shard writes it to the socket it holds, because
    /// `header.client` is the VSR consensus id and carries no home-shard
    /// routing. `None` keeps the bus path (auto-commit ops, tests).
    ///
    /// # Panics
    /// Panics if called when this partition's consensus instance is not the
    /// primary, is not in normal status, or is currently syncing.
    #[allow(clippy::future_not_send)]
    pub async fn on_request(
        &mut self,
        message: Message<RoutedRequestHeader>,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        self.admit_request(message, reply, RequestSource::Client)
            .await;
        self.release_send_space();
    }

    /// [`Self::on_request`] for the `SendMessages` request of a client whose
    /// batch this node stored in the object store: the request carries the
    /// client's header and a placed batch in place of its messages.
    ///
    /// Only the node's own upload path may call it. A request from a client
    /// goes through [`Self::on_request`], which takes no placed batch.
    ///
    /// # Panics
    /// As [`Self::on_request`].
    #[allow(clippy::future_not_send)]
    pub async fn on_placed_request(
        &mut self,
        message: Message<RoutedRequestHeader>,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        self.admit_request(message, reply, RequestSource::Placed)
            .await;
        self.release_send_space();
    }

    /// [`Self::on_request`] for a linked request that
    /// [`Self::on_linked_request`] checked against the end of the log.
    #[allow(clippy::future_not_send)]
    pub(crate) async fn admit_linked_request(
        &mut self,
        message: Message<RoutedRequestHeader>,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        self.admit_request(message, reply, RequestSource::Linked)
            .await;
        self.release_send_space();
    }

    /// Whether this replica answers every client request as not accepted for
    /// now: it is not a primary in normal status, or it is on its way out.
    pub(crate) fn refuses_requests(&self) -> bool {
        let consensus = self.consensus();
        self.fatal.is_some()
            || self.maintenance.shutdown.is_some()
            || self.io_active.is_retiring()
            || self.transition.is_some()
            || self.materialization_missing
            || consensus.is_follower()
            || !consensus.is_normal()
            || consensus.is_transferring()
    }

    /// Whether a send may go to the object store for this partition now: the
    /// partition keeps the long-term log, and this replica would not refuse
    /// the request that commits where they sit, which it does while its geo
    /// topic's object is unread or while it holds a whole batch above the
    /// floor of the manifest it last stored, see
    /// [`Self::holds_whole_batches_above_the_stored_floor`]. The node's
    /// upload path asks before
    /// it stores a send's messages, and again before it hands the request
    /// over.
    ///
    /// It does not ask whether the partition places its next send: a send
    /// that was uploading when the partition stopped placing still commits
    /// as placed.
    #[must_use]
    pub fn takes_placed_sends(&self) -> bool {
        self.keeps_long_term_log()
            && !self.refuses_requests()
            && self.takes_messages_of_its_topic()
            && !self.holds_whole_batches_above_the_stored_floor()
    }

    /// Whether a send would go to the object store for this partition but
    /// for the whole batches it holds above the floor of its stored
    /// manifest, which the rewrite and the next store publish. The node's
    /// upload path holds such a send instead of refusing it.
    #[must_use]
    pub fn waits_for_whole_tail_publish(&self) -> bool {
        self.keeps_long_term_log()
            && !self.refuses_requests()
            && self.takes_messages_of_its_topic()
            && self.holds_whole_batches_above_the_stored_floor()
    }

    /// Whether this replica proves the placed batches its partition
    /// committed: it keeps the long-term log, which may hold placed batches
    /// in any mode, and it is a primary in normal status that is not on its
    /// way out.
    #[must_use]
    pub fn proves_placed_batches(&self) -> bool {
        self.keeps_long_term_log() && !self.refuses_requests()
    }

    /// The proof rows of the placed batches this replica committed, `None`
    /// before it committed one.
    #[must_use]
    pub fn fresh_proofs(&self) -> Option<&crate::FreshProofs> {
        self.fresh_proofs.as_deref()
    }

    /// Whether proof rows wait for this replica's shard since the last call.
    /// Only a replica that [proves](Self::proves_placed_batches) them has
    /// any to give.
    pub fn take_proofs_wanted(&self) -> bool {
        let Some(proofs) = self.fresh_proofs.as_deref() else {
            return false;
        };
        if !self.proves_placed_batches() {
            proofs.unwant();
            return false;
        }
        proofs.take_wanted(self.consensus.view())
    }

    /// The `proven_below` of an object that a writer seals now, which holds
    /// every row below `unstored_from` in a stored object. See
    /// [`crate::FreshProofs::proven_below`].
    #[must_use]
    pub fn proven_below(&self, unstored_from: u64) -> u64 {
        let long_term_floor = self.long_term_floor();
        self.fresh_proofs.as_deref().map_or_else(
            || long_term_floor.map_or(0, |floor| floor.saturating_add(1)),
            |proofs| proofs.proven_below(unstored_from, long_term_floor),
        )
    }

    /// Drop the proof rows that the long-term log now holds.
    pub(crate) fn prune_proof_rows(&mut self) {
        let long_term_floor = self.long_term_floor();
        if let Some(proofs) = self.fresh_proofs.as_deref_mut() {
            proofs.prune(long_term_floor);
        }
    }

    /// Whether [`Self::on_placed_request`] has room for one more request. A
    /// request handed over without room is answered as not accepted.
    #[must_use]
    pub fn has_request_room(&self) -> bool {
        self.consensus()
            .with_pipeline(|pipeline| !pipeline.request_queue_full())
    }

    /// Whether `message` is a request [`Self::on_placed_request`] takes: a
    /// `SendMessages` whose body is one placed batch for this partition.
    pub(super) fn is_placed_request(&self, message: &Message<RoutedRequestHeader>) -> bool {
        let header = message.header();
        header.operation == Operation::SendMessages
            && header.size as usize == size_of::<RoutedRequestHeader>() + PLACED_BATCH_SIZE
            && message
                .as_slice()
                .get(size_of::<RoutedRequestHeader>()..header.size as usize)
                .and_then(|body| PlacedBatch::decode(body).ok())
                .is_some_and(|placed| {
                    placed.header.message_count > 0
                        && placed.header.partition_id == self.namespace().partition_id() as u64
                })
    }

    #[allow(clippy::future_not_send, clippy::too_many_lines)]
    async fn admit_request(
        &mut self,
        message: Message<RoutedRequestHeader>,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
        source: RequestSource,
    ) {
        // Taken by whichever arm answers: the deny paths, the NoAck fast path,
        // or the pipeline entry that fires it at commit. Exactly one runs.
        let mut reply = reply;
        self.resynchronize_consumer_offset_reservations();
        let namespace = IggyNamespace::from_raw(message.header().group);
        let client_id = message.header().client;
        let request = message.header().request;

        let disposition = {
            let consensus = self.consensus();
            emit_sim_event(
                SimEventKind::ClientRequestReceived,
                &RequestLogEvent {
                    replica: ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                    client_id,
                    request_id: request,
                    operation: message.header().operation,
                },
            );

            let (placed, linked) = (
                source == RequestSource::Placed,
                source == RequestSource::Linked,
            );
            let message = if placed || linked {
                message
            } else if message.header().operation == Operation::SendMessages {
                // Skip the batch-checksum pass: on the partition ingest path
                // nothing reads it before `stamp_prepare_for_persistence`
                // recomputes it over the stamped header. An already-canonical
                // batch (the plane's pre-encrypt convert output) returns early
                // inside the convert, so Skip only affects the wire-form
                // admission, whose output goes straight to project/stamp.
                match convert_request_message(namespace, message, ChecksumMode::Skip) {
                    Ok(message) => message,
                    Err(error) => {
                        emit_partition_diag(
                            tracing::Level::WARN,
                            &PartitionDiagEvent::new(
                                ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                                "failed to convert send_messages request",
                            )
                            .with_operation(Operation::SendMessages)
                            .with_error(error.to_string()),
                        );
                        return;
                    }
                }
            } else {
                message
            };

            // Recovered commits need receipt restoration; live pipeline entries
            // already carry the pending identity and immutable capacity.
            let committed_history_pending = consensus.commit_min() < consensus.commit_max()
                && consensus.with_pipeline(|pipeline| {
                    pipeline.entry_by_op(consensus.commit_min() + 1).is_none()
                        || pipeline.entry_by_op(consensus.commit_max()).is_none()
                });
            // State-dependent admission belongs to the primary. A backup can
            // lag the committed offset table or message frontier and would
            // otherwise turn a routing artifact into a terminal 404 or 400.
            // Reject it first with a response that proves the request was
            // never admitted, so the caller may safely retry elsewhere. A
            // normal backup names the cause, so the caller goes to the
            // primary at once instead of backing off.
            if consensus.is_normal_backup() {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::NotPrimary.as_code(),
                    "not-primary reply send failed",
                    reply.take(),
                )
                .await;
                return;
            }
            // A partition takes what its segments may hold. Placed batches
            // come from the node's upload path only, and only a partition
            // that keeps the long-term log holds them, in any mode: a send
            // uploaded before the partition stopped placing still commits.
            // One that follows another cluster's log holds what the origin's
            // manifests list and nothing else. One that a link feeds takes
            // the batches of the link, and no other partition takes those.
            let sends = message.header().operation == Operation::SendMessages;
            let refusal = if placed
                && !(sends && self.keeps_long_term_log() && self.is_placed_request(&message))
            {
                Some("send does not carry what the partition's segments hold")
            } else if self.peer_log.is_some() && sends {
                Some("send to a partition that follows another cluster's log")
            } else if sends && linked != self.linked {
                Some("send does not come from where the partition's log does")
            } else {
                None
            };
            if let Some(refusal) = refusal {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::FeatureUnavailable.as_code(),
                    refusal,
                    reply.take(),
                )
                .await;
                return;
            }
            if let Some(refusal) = self.handover_refusal(&message) {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    refusal,
                    reply.take(),
                )
                .await;
                return;
            }
            // Behind a whole batch no stored manifest lists yet, a placed one
            // would be lost with it in an origin recovery. The rewrite
            // publishes the whole batch, and the producer sends again.
            if placed && self.holds_whole_batches_above_the_stored_floor() {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "placed send behind an unpublished whole batch reply send failed",
                    reply.take(),
                )
                .await;
                return;
            }
            if self.refuses_requests() || committed_history_pending {
                emit_partition_diag(
                    tracing::Level::WARN,
                    &PartitionDiagEvent::new(
                        ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                        if committed_history_pending {
                            "rejecting client request while committed history is pending"
                        } else {
                            "rejecting client request on unavailable partition replica"
                        },
                    )
                    .with_operation(message.header().operation),
                );
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "non-primary transient reply send failed",
                    reply.take(),
                )
                .await;
                return;
            }

            let frame_bytes = Self::prepared_request_size(&message);
            // A caller context from a node ahead of the dispatching one can name
            // an incarnation this replica has not materialized yet, so only a
            // dispatch that applied the caller's metadata may refuse its history.
            if message.header().minimum_metadata_op > message.header().metadata_watermark {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "request requires newer metadata",
                    reply.take(),
                )
                .await;
                return;
            }
            if !self.request_history_available(message.header()) {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::HistoryUnavailable.as_code(),
                    "request history is no longer available",
                    reply.take(),
                )
                .await;
                return;
            }
            if message.header().operation == Operation::RetireConsumerGroupOwners {
                let Some(catalog) = RetireConsumerGroupOwnersRequest::decode_from(message.body())
                    .ok()
                    .filter(|catalog| {
                        catalog.incarnation == self.created_revision()
                            && catalog.metadata_op <= message.header().metadata_watermark
                            && !self.history_deleted()
                    })
                else {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::InvalidCommand.as_code(),
                        "invalid owner retirement catalog",
                        reply.take(),
                    )
                    .await;
                    return;
                };
                // An install admitted ahead of the catalog commits first and can
                // assign a retired row again, which the catalog apply refuses.
                if self.retirement_waits(|group_id| catalog.retires(group_id))
                    || self
                        .pending_owner_install
                        .get()
                        .is_some_and(|pending| catalog.retires(pending.group_id))
                    || consensus.commit_min() < self.owner_install_barrier
                {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::TransientNotAccepted.as_code(),
                        "owner retirement awaits offset cleanup or an owner install",
                        reply.take(),
                    )
                    .await;
                    return;
                }
            }
            if message.header().operation == Operation::TransitionPartitionHistory {
                let transition =
                    match TransitionPartitionHistoryRequest::decode_from(message.body()) {
                        Ok(transition)
                            if transition.incarnation == self.created_revision()
                                && !self.history_deleted() =>
                        {
                            transition
                        }
                        _ => {
                            Self::send_partition_deny_or_log(
                                consensus,
                                message.header(),
                                IggyError::HistoryUnavailable.as_code(),
                                "invalid history transition",
                                reply.take(),
                            )
                            .await;
                            return;
                        }
                    };
                if self
                    .pending_history_transition
                    .get()
                    .is_some_and(|pending| pending != transition)
                {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::TransientNotAccepted.as_code(),
                        "conflicting history transition",
                        reply.take(),
                    )
                    .await;
                    return;
                }
                self.pending_history_transition.set(Some(transition));
                if !consensus.pipeline_is_empty()
                    || consensus.request_queue_len() != 0
                    || consensus.commit_min() != consensus.sequencer().current_sequence()
                {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::TransientNotAccepted.as_code(),
                        "history transition awaits admitted operations",
                        reply.take(),
                    )
                    .await;
                    return;
                }
                self.pending_owner_install.set(None);
            } else if self.pending_history_transition.get().is_some() {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "partition is draining for history transition",
                    reply.take(),
                )
                .await;
                return;
            }
            // Latched only once the request is queued or pipelined, so a refusal
            // below never leaves an install the partition will not apply.
            let owner_install =
                if message.header().operation == Operation::InstallConsumerGroupOwner {
                    let installation =
                        match InstallConsumerGroupOwnerRequest::decode_from(message.body()) {
                            Ok(installation)
                                if installation.incarnation == self.created_revision()
                                    && !self.history_deleted() =>
                            {
                                installation
                            }
                            _ => {
                                Self::send_partition_deny_or_log(
                                    consensus,
                                    message.header(),
                                    IggyError::InvalidCommand.as_code(),
                                    "invalid ownership installation",
                                    reply.take(),
                                )
                                .await;
                                return;
                            }
                        };
                    let retired = self
                        .owner_retirement
                        .as_ref()
                        .is_some_and(|catalog| catalog.retires(installation.group_id));
                    let reserved_rows = consensus
                        .sequencer()
                        .current_sequence()
                        .saturating_sub(consensus.commit_min())
                        .saturating_add(consensus.request_queue_len() as u64);
                    if installation.group_id > u64::from(u32::MAX) || retired {
                        Self::send_partition_deny_or_log(
                            consensus,
                            message.header(),
                            IggyError::HistoryUnavailable.as_code(),
                            "consumer group is retired or unavailable",
                            reply.take(),
                        )
                        .await;
                        return;
                    }
                    if !self
                        .consumer_group_owners
                        .contains_key(&installation.group_id)
                        && (self.consumer_group_owners.len() as u64).saturating_add(reserved_rows)
                            >= u64::from(crate::state_transfer::CONSUMER_OFFSETS_ENTRIES_MAX)
                    {
                        Self::send_partition_deny_or_log(
                            consensus,
                            message.header(),
                            IggyError::TransientNotAccepted.as_code(),
                            "consumer group owner capacity is reserved",
                            reply.take(),
                        )
                        .await;
                        return;
                    }
                    if let Some(pending) = self.pending_owner_install.get() {
                        // A second copy of the pending install would only add a
                        // prepare, and a different one must wait until the pending
                        // one publishes.
                        let reason = if pending == installation {
                            "ownership installation is already pending"
                        } else {
                            "superseded ownership installation"
                        };
                        Self::send_partition_deny_or_log(
                            consensus,
                            message.header(),
                            IggyError::TransientNotAccepted.as_code(),
                            reason,
                            reply.take(),
                        )
                        .await;
                        return;
                    }
                    if self.conflicts_with_installed_owner(&installation) {
                        Self::send_partition_deny_or_log(
                            consensus,
                            message.header(),
                            IggyError::InvalidCommand.as_code(),
                            "conflicting ownership installation",
                            reply.take(),
                        )
                        .await;
                        return;
                    }
                    if self.consumer_group_owner_admitted(&installation) {
                        Self::send_partition_deny_or_log(
                            consensus,
                            message.header(),
                            IggyError::TransientNotAccepted.as_code(),
                            "ownership installation is already applied or superseded",
                            reply.take(),
                        )
                        .await;
                        return;
                    }
                    Some(installation)
                } else {
                    None
                };
            if message.header().operation == Operation::StateMachineCommand
                && let Some((error, reason)) =
                    self.command_refusal(message.header(), message.body())
            {
                // The others are transient. This one is a caller's bug, and a
                // server-originated command has no client to report it to.
                if matches!(error, IggyError::InvalidCommand) {
                    warn!(
                        target: "partitions::iggy_partition",
                        namespace_raw = message.header().group,
                        client = message.header().client,
                        reason,
                        "refusing a state-machine command"
                    );
                }
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    error.as_code(),
                    reason,
                    reply.take(),
                )
                .await;
                return;
            }
            // Checked before dedup: a finalized session's cached receipt must
            // not be served either until the debt is paid.
            if !is_auto_commit_client(client_id) && self.owes_session_retirement() {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "partition owes session retirement",
                    reply.take(),
                )
                .await;
                return;
            }
            if !is_auto_commit_client(client_id)
                && message.header().metadata_watermark < self.required_metadata_frontier
            {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "partition requires newer metadata",
                    reply.take(),
                )
                .await;
                return;
            }
            if self.persistence.is_some()
                && frame_bytes > journal::partition_journal::PREPARE_BYTES_MAX
            {
                let error = IggyError::InvalidMessagesSize(
                    u32::try_from(frame_bytes).unwrap_or(u32::MAX),
                    u32::try_from(journal::partition_journal::PREPARE_BYTES_MAX)
                        .expect("prepare limit fits wire size"),
                );
                warn!(target: "partitions::iggy_partition", %error, namespace_raw = self.namespace().inner(), "persisted topic rejected oversized prepare");
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    error.as_code(),
                    "oversized prepare rejection failed",
                    reply.take(),
                )
                .await;
                return;
            }

            // Retirement and the retiring identity must never occupy the same
            // pipeline. Otherwise a later commit could recreate its receipt.
            let retirement_conflict = if message.header().operation == Operation::RetireSession {
                let Ok(retirement) = RetireSessionsRequest::decode_from(message.body()) else {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::InvalidCommand.as_code(),
                        "invalid retirement reply failed",
                        reply.take(),
                    )
                    .await;
                    return;
                };
                retirement.identities.iter().any(|identity| {
                    consensus.pending_request(identity.client_id).is_some()
                        || self.pending_session_retirement(identity.client_id, identity.session)
                })
            } else {
                !is_auto_commit_client(client_id)
                    && self.pending_session_retirement(client_id, message.header().session)
            };
            if retirement_conflict {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "session retirement admission reply failed",
                    reply.take(),
                )
                .await;
                return;
            }

            // Parse once for both the delete-existence check and AckLevel dispatch.
            let consumer_offset = match message.header().operation {
                Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset => {
                    match Self::parse_consumer_offset_request(message.header().operation, &message)
                    {
                        Ok(parsed) => Some(parsed),
                        Err(error) => {
                            emit_partition_diag(
                                tracing::Level::WARN,
                                &PartitionDiagEvent::new(
                                    ReplicaLogContext::from_consensus(
                                        consensus,
                                        PlaneKind::Partitions,
                                    ),
                                    "failed to parse consumer offset request",
                                )
                                .with_operation(message.header().operation)
                                .with_error(error.to_string()),
                            );
                            return;
                        }
                    }
                }
                _ => None,
            };

            // Dedup BEFORE the admission checks below: a replay of an
            // already-committed delete must answer the success its original
            // earned, not the typed 404 the existence check would raise now
            // that the offset is gone.
            //
            // One unresolved mutation per session/group protects the original
            // receipt until the caller resolves it. An exact pending retry is
            // still uncertain; a different request waits for that original
            // instead of displacing its receipt.
            //
            // HTTP handlers and pipelining SDKs can deliver a client's ids out of order:
            // a write refused transiently here is replayed after its
            // successors committed. The slice therefore keeps a committed-id
            // window under the watermark (`consensus::COMMITTED_WINDOW_BITS`)
            // and admits an unmarked id inside it instead of absorbing it.
            if !is_auto_commit_client(client_id) {
                if let Some((pending_session, pending_request, pending_operation)) =
                    consensus.pending_request(client_id)
                {
                    let error = if pending_request != request {
                        IggyError::TransientNotAccepted
                    } else if pending_session != message.header().session
                        || pending_operation != message.header().operation
                    {
                        IggyError::InvalidCommand
                    } else {
                        IggyError::TransientNotCommitted
                    };
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        error.as_code(),
                        "in-flight dedup transient reply send failed",
                        reply.take(),
                    )
                    .await;
                    return;
                }
                match self.dedup.check_partition_request(
                    client_id,
                    message.header().user_id,
                    message.header().session,
                    request,
                    message.header().operation,
                ) {
                    consensus::client_table::RequestStatus::New => {}
                    consensus::client_table::RequestStatus::Duplicate(cached) => {
                        if cached.header().partition_incarnation != self.created_revision() {
                            Self::send_partition_deny_or_log(
                                consensus,
                                message.header(),
                                IggyError::HistoryUnavailable.as_code(),
                                "retained receipt belongs to destroyed history",
                                reply.take(),
                            )
                            .await;
                            return;
                        }
                        Self::deliver_reply_or_log(
                            &self.consensus,
                            message.header(),
                            cached,
                            reply.take(),
                            "duplicate reply send failed",
                        )
                        .await;
                        return;
                    }
                    status => {
                        let error = match status {
                            consensus::client_table::RequestStatus::AlreadyApplied { .. } => {
                                emit_partition_diag(
                                    tracing::Level::DEBUG,
                                    &PartitionDiagEvent::new(
                                        ReplicaLogContext::from_consensus(
                                            consensus,
                                            PlaneKind::Partitions,
                                        ),
                                        "rejecting client request aged out of the dedup window",
                                    )
                                    .with_operation(message.header().operation)
                                    .with_client(client_id)
                                    .with_request(request),
                                );
                                IggyError::RequestTooOld
                            }
                            consensus::client_table::RequestStatus::OperationMismatch {
                                ..
                            } => IggyError::InvalidCommand,
                            _ => IggyError::Unauthenticated,
                        };
                        Self::send_partition_deny_or_log(
                            consensus,
                            message.header(),
                            error.as_code(),
                            "dedup rejection reply failed",
                            reply.take(),
                        )
                        .await;
                        return;
                    }
                }
                if !consensus.has_retry_capacity(&self.dedup, client_id) {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::TransientNotAccepted.as_code(),
                        "retry protection capacity reached",
                        reply.take(),
                    )
                    .await;
                    return;
                }
            }

            // Only messages grow the disk without bound. Offsets, segment
            // deletion and every other operation stay admitted, so a consumer
            // and retention can still make room. Below the dedup lookup: a
            // retry is owed the outcome of its original, which this refusal
            // would replace with a claim that nothing was admitted.
            if message.header().operation == Operation::SendMessages
                && !self.reserve_send_space(&message)
            {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "data disk is below its free-space reserve",
                    reply.take(),
                )
                .await;
                return;
            }
            // Other clusters adopt a geo topic from its object in the store,
            // so a geo topic's partition takes no messages before its primary
            // read the object back. Below the dedup lookup for the reason
            // the reserve is.
            if message.header().operation == Operation::SendMessages
                && !self.takes_messages_of_its_topic()
            {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "the primary has not read the object of the geo topic yet",
                    reply.take(),
                )
                .await;
                return;
            }
            // A group's offsets wait for its installation, or they would land
            // behind the install under the old owner token. The latch names only
            // the last install, so after a view change every group waits for the
            // barrier.
            if let Some((ConsumerKind::ConsumerGroup, consumer_id, _, _)) = consumer_offset
                && (self
                    .pending_owner_install
                    .get()
                    .is_some_and(|pending| pending.group_id == u64::from(consumer_id))
                    || consensus.commit_min() < self.owner_install_barrier)
            {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "consumer group is draining for ownership installation",
                    reply.take(),
                )
                .await;
                return;
            }
            // A group offset write without a position carries owner 0. It
            // takes the installed generation before the owner match, so
            // promotion, the prepare and apply all see the bound owner.
            let message = match consumer_offset {
                Some((ConsumerKind::ConsumerGroup, consumer_id, _, _))
                    if message.header().owner_generation == 0
                        && !is_auto_commit_client(client_id) =>
                {
                    match self.captured_offset_owner(u64::from(consumer_id), message.header()) {
                        Some(generation) => message.transmute_header(
                            |mut header, captured: &mut RoutedRequestHeader| {
                                header.owner_generation = generation;
                                *captured = header;
                            },
                        ),
                        None => message,
                    }
                }
                _ => message,
            };
            if let Some((kind, consumer_id, _, _)) = consumer_offset
                && !self.matches_consumer_owner(
                    kind,
                    consumer_id,
                    message.header().client,
                    message.header().session,
                    message.header().owner_generation,
                    message.header().operation,
                )
            {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::ConsumerGroupPartitionNotOwned(
                        message.header().client,
                        u32::try_from(namespace.partition_id()).unwrap_or(u32::MAX),
                    )
                    .as_code(),
                    "consumer offset owner is not installed",
                    reply.take(),
                )
                .await;
                return;
            }
            if self
                .persistence
                .as_ref()
                .is_some_and(|persistence| !persistence.has_capacity(frame_bytes))
            {
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    IggyError::TransientNotAccepted.as_code(),
                    "partition WAL backpressure reply failed",
                    reply.take(),
                )
                .await;
                return;
            }

            let offset_blocked = consumer_offset.is_some_and(|(kind, id, offset, _)| {
                self.consumer_offset_is_blocked(kind, id, offset, true)
            });
            if matches!(message.header().operation, Operation::DeleteConsumerOffset)
                && !offset_blocked
                && let Some((kind, consumer_id, _, _)) = consumer_offset
                && let Err(error) = self.ensure_consumer_offset_exists(kind, consumer_id)
            {
                emit_partition_diag(
                    tracing::Level::WARN,
                    &PartitionDiagEvent::new(
                        ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                        "rejecting delete_consumer_offset for missing offset",
                    )
                    .with_operation(message.header().operation)
                    .with_error(error.to_string()),
                );
                // Deny on the primary before the op enters the pipeline: nothing
                // replicates, so backups never see the rejected delete, and the
                // client gets a typed failure instead of waiting out its reply
                // timeout. The code rides `ReplyHeader.status` (not the result
                // body): the HTTP listener's `classify_partition_reply` reads the
                // status field to render the typed 404.
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    error.as_code(),
                    "delete_consumer_offset deny reply send failed",
                    reply.take(),
                )
                .await;
                return;
            }

            // Reject an out-of-range consumer-offset store at admission,
            // mirroring the legacy `validate_partition_offset`: an empty
            // partition accepts no offset, and a stored offset may not run ahead
            // of the committed offset. Done here so the doomed op is never
            // replicated. Like the delete-offset deny above, the typed
            // `InvalidOffset` rides `ReplyHeader.status` (op=0, empty body): the
            // status-only `classify_partition_reply` would misread a result-body
            // code on this committed-shaped frame (op=commit_max) as success.
            if matches!(message.header().operation, Operation::StoreConsumerOffset)
                && !offset_blocked
                && let Some((kind, _, Some(requested_offset), _)) = consumer_offset
                && let Some(error) = self.store_offset_range_error(kind, requested_offset)
            {
                emit_partition_diag(
                    tracing::Level::WARN,
                    &PartitionDiagEvent::new(
                        ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                        "rejecting store_consumer_offset for out-of-range offset",
                    )
                    .with_operation(message.header().operation)
                    .with_error(error.to_string()),
                );
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    error.as_code(),
                    "store_consumer_offset deny reply send failed",
                    reply.take(),
                )
                .await;
                return;
            }

            // The node-local fast path is safe only for a single-replica
            // partition. Every mutation in a replicated partition enters VSR
            // regardless of the acknowledgement byte.
            if let Some((kind, consumer_id, offset, AckLevel::NoAck)) = consumer_offset
                && consensus.replica_count() == 1
                && matches!(
                    message.header().operation,
                    Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset,
                )
            {
                Disposition::NoAck {
                    request_header: Box::new(*message.header()),
                    kind,
                    consumer_id,
                    offset,
                }
            } else {
                let order = match self.next_local_request_order() {
                    Ok(order) => order,
                    Err(error) => {
                        Self::send_partition_deny_or_log(
                            consensus,
                            message.header(),
                            error.as_code(),
                            "local request order exhausted reply failed",
                            reply.take(),
                        )
                        .await;
                        return;
                    }
                };
                // Two-queue: prepare slot -> project+replicate; prepare full +
                // request room -> buffer; both full -> drop+warn (client retries
                // via read-timeout).
                let queued = self.local_request_must_queue() || offset_blocked;
                // A linked batch was checked against the end of the log. A
                // wait in the queue would let that end move under it, and the
                // caller hands the batch over again in any case.
                if linked && (queued || !self.linked_request_continues_log(&message)) {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::TransientNotAccepted.as_code(),
                        "linked batch cannot be proposed now",
                        reply.take(),
                    )
                    .await;
                    return;
                }
                let reservation = if queued {
                    crate::PartitionIoVerdict::Pending
                } else {
                    self.admit_reserved_send(&message).await
                };
                if reservation == crate::PartitionIoVerdict::Pending {
                    let entry = consensus::RequestEntry::with_sender(message, reply.take());
                    let push_result = self.queue_local_request(entry, order);
                    if let Err(mut refused) = push_result {
                        emit_partition_diag(
                            tracing::Level::WARN,
                            &PartitionDiagEvent::new(
                                ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                                "on_request: prepare and request queues both full, dropping",
                            ),
                        );
                        // The request provably never entered either queue, so a
                        // waiter can be told so instead of waiting out its
                        // timeout.
                        let waiter = refused.take_reply_sender();
                        Self::send_partition_deny_or_log(
                            consensus,
                            refused.message.header(),
                            IggyError::TransientNotAccepted.as_code(),
                            "queues-full transient reply send failed",
                            waiter,
                        )
                        .await;
                    } else if owner_install.is_some() {
                        self.pending_owner_install.set(owner_install);
                    }
                    return;
                }

                if reservation == crate::PartitionIoVerdict::Failed {
                    self.deny_unreserved_send(message.header(), reply.take())
                        .await;
                    return;
                }
                // The producers of a linked batch were admitted by the
                // cluster that wrote it. Their sequences are recorded at
                // commit and judged nowhere else.
                if !linked && !self.admit_producer_batch(&message, &mut reply).await {
                    return;
                }
                if let Some((kind, consumer_id, Some(_), _)) = consumer_offset
                    && !self
                        .admit_consumer_offset_key(message.header(), kind, consumer_id, &mut reply)
                        .await
                {
                    return;
                }

                if owner_install.is_some() {
                    self.pending_owner_install.set(owner_install);
                }
                let prepare = self.pipeline_local_request(message, reply.take(), Some(order));
                Disposition::Replicate(prepare)
            }
        };

        match disposition {
            Disposition::Replicate(prepare) => self.on_replicate(prepare).await,
            Disposition::NoAck {
                request_header,
                kind,
                consumer_id,
                offset,
            } => {
                self.apply_consumer_offset_no_ack(
                    request_header,
                    kind,
                    consumer_id,
                    offset,
                    reply.take(),
                )
                .await;
            }
        }
    }

    /// Promote requests in local admission order after their predecessors settle.
    /// A reservation wait retains the original queue head and its reply sender.
    #[allow(clippy::future_not_send, clippy::too_many_lines)]
    pub async fn drain_request_queue_into_prepares(&mut self, slots_freed: usize) {
        if self.refuses_prepares() {
            self.notify_io();
            return;
        }

        if self.handover_drain.is_some() || self.open_cut().is_some() {
            self.deny_queued_requests("partition handover").await;
            return;
        }
        self.resynchronize_consumer_offset_reservations();
        let mut promoted = 0;
        let mut consecutive_denials = 0usize;
        while promoted < slots_freed && !self.consensus.pipeline_is_full() {
            if !self.consensus.is_primary()
                || !self.consensus.is_normal()
                || self.consensus.is_transferring()
                || self.fatal.is_some()
            {
                break;
            }
            let head = self.consensus.with_pipeline(|pipeline| {
                pipeline.request_head().map(|request| {
                    (
                        *request.message.header(),
                        request.local_order,
                        self.request_mint_ceiling(&request.message),
                        self.queued_request_is_blocked(&request.message, request.local_order),
                    )
                })
            });
            let Some((header, order, ceiling, blocked)) = head else {
                break;
            };
            if blocked {
                break;
            }
            let reservation_ready = if let Some(ceiling) = ceiling {
                self.reserve_offsets_through_retryable(ceiling).await
            } else {
                crate::PartitionIoVerdict::Ready
            };
            if reservation_ready == crate::PartitionIoVerdict::Pending {
                break;
            }
            let unchanged = self.consensus.with_pipeline(|pipeline| {
                pipeline.request_head().is_some_and(|request| {
                    request.local_order == order
                        && bytemuck::bytes_of(request.message.header())
                            == bytemuck::bytes_of(&header)
                })
            });
            if !unchanged {
                break;
            }
            let Some(mut request) = self.consensus.pop_queued_request() else {
                break;
            };
            // A refusal below drops the queued install, so its latch goes with
            // it; promotion re-arms the latch.
            let queued_install = self.release_queued_install(&request);
            let context = request.take_auto_commit();
            if context.as_ref().is_some_and(|context| {
                !self
                    .consumer_offset_capacity_for(context.reservation.kind())
                    .owns(&context.reservation)
            }) {
                if Self::record_promotion_denial(&mut consecutive_denials) {
                    break;
                }
                continue;
            }

            // Taken before the preflight so a refusal answers the parked waiter
            // instead of waking it with `Canceled`.
            let mut reply_sender = request.take_reply_sender();
            if !self.request_history_available(&header) {
                if self
                    .deny_queued_request(
                        &header,
                        IggyError::HistoryUnavailable.as_code(),
                        "queued request belongs to destroyed history",
                        reply_sender.take(),
                        &mut consecutive_denials,
                    )
                    .await
                {
                    break;
                }
                continue;
            }
            let offset_request = matches!(
                header.operation,
                Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
            )
            .then(|| Self::parse_consumer_offset_request(header.operation, &request.message));
            if let Some(Ok((kind, consumer_id, _, _))) = offset_request
                && !self.matches_consumer_owner(
                    kind,
                    consumer_id,
                    header.client,
                    header.session,
                    header.owner_generation,
                    header.operation,
                )
            {
                if self
                    .deny_queued_request(
                        &header,
                        IggyError::ConsumerGroupPartitionNotOwned(
                            header.client,
                            u32::try_from(self.namespace().partition_id()).unwrap_or(u32::MAX),
                        )
                        .as_code(),
                        "queued offset owner is no longer installed",
                        reply_sender.take(),
                        &mut consecutive_denials,
                    )
                    .await
                {
                    break;
                }
                continue;
            }
            if !is_auto_commit_client(header.client)
                && header.metadata_watermark < self.required_metadata_frontier
            {
                if self
                    .deny_queued_request(
                        &header,
                        IggyError::TransientNotAccepted.as_code(),
                        "queued request metadata frontier is behind retirement",
                        reply_sender.take(),
                        &mut consecutive_denials,
                    )
                    .await
                {
                    break;
                }
                continue;
            }
            if reservation_ready == crate::PartitionIoVerdict::Failed {
                self.deny_unreserved_send(&header, reply_sender.take())
                    .await;
                break;
            }
            if self.persistence.as_ref().is_some_and(|persistence| {
                !persistence.has_capacity(Self::prepared_request_size(&request.message))
            }) {
                if self
                    .deny_queued_request(
                        &header,
                        IggyError::TransientNotAccepted.as_code(),
                        "queued request exceeds partition WAL capacity",
                        reply_sender.take(),
                        &mut consecutive_denials,
                    )
                    .await
                {
                    break;
                }
                continue;
            }
            if let Some(parsed) = offset_request {
                let (kind, consumer_id, offset, _) = match parsed {
                    Ok(parsed) => parsed,
                    Err(error) => {
                        if self
                            .deny_queued_request(
                                &header,
                                error.as_code(),
                                "queued consumer offset parse reply failed",
                                reply_sender.take(),
                                &mut consecutive_denials,
                            )
                            .await
                        {
                            break;
                        }
                        continue;
                    }
                };
                if is_auto_commit_client(header.client)
                    && let Some(offset) = offset
                    && self
                        .durable_consumer_offsets
                        .covers(kind, consumer_id, offset)
                {
                    if let Some(sender) = reply_sender.take() {
                        let reply = build_reply_from_request(
                            &self.consensus,
                            &header,
                            committed_reply_body(header.operation),
                        )
                        .transmute_header(
                            |mut reply, output: &mut ReplyHeader| {
                                reply.reserved[0] = ReplyHeader::COMMITTED_RESULT;
                                reply.partition_incarnation = header.partition_incarnation;
                                *output = reply;
                            },
                        );
                        let _ = sender.send(reply);
                    }
                    continue;
                }
                let validation = offset.map_or_else(
                    || self.ensure_consumer_offset_exists(kind, consumer_id),
                    |offset| {
                        self.store_offset_range_error(kind, offset)
                            .map_or(Ok(()), Err)
                    },
                );
                if let Err(error) = validation {
                    if self
                        .deny_queued_request(
                            &header,
                            error.as_code(),
                            "queued consumer offset validation reply failed",
                            reply_sender.take(),
                            &mut consecutive_denials,
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                }
                if offset.is_some()
                    && !self
                        .admit_consumer_offset_key(&header, kind, consumer_id, &mut reply_sender)
                        .await
                {
                    if Self::record_promotion_denial(&mut consecutive_denials) {
                        break;
                    }
                    continue;
                }
            }
            if !self
                .admit_producer_batch(&request.message, &mut reply_sender)
                .await
            {
                if Self::record_promotion_denial(&mut consecutive_denials) {
                    break;
                }
                continue;
            }
            // The disk can fall short while a send waits in the queue. It
            // holds no op yet, so its client can safely retry it.
            if header.operation == Operation::SendMessages
                && !self.reserve_send_space(&request.message)
            {
                if self
                    .deny_queued_request(
                        &header,
                        IggyError::TransientNotAccepted.as_code(),
                        "data disk fell below its free-space reserve",
                        reply_sender.take(),
                        &mut consecutive_denials,
                    )
                    .await
                {
                    break;
                }
                continue;
            }
            consecutive_denials = 0;
            if queued_install.is_some() {
                self.pending_owner_install.set(queued_install);
            }
            let prepare = self.pipeline_local_request(request.message, reply_sender, order);
            promoted += 1;
            self.on_replicate(prepare).await;
            self.release_send_space();
            drop(context);
        }
        self.drain_no_ack().await;
    }

    #[must_use]
    pub fn queued_requests_ready(&self) -> bool {
        self.no_ack_ready()
            || (self.fatal.is_none()
                && self.consensus.is_primary()
                && self.consensus.is_normal()
                && !self.consensus.is_transferring()
                && !self.consensus.pipeline_is_full()
                && self.consensus.with_pipeline(|pipeline| {
                    pipeline.request_head().is_some_and(|request| {
                        !self.queued_request_is_blocked(&request.message, request.local_order)
                    })
                }))
    }

    fn queued_request_is_blocked(
        &self,
        message: &Message<RoutedRequestHeader>,
        order: Option<LocalRequestOrder>,
    ) -> bool {
        self.no_ack
            .front()
            .is_some_and(|head| order.is_some_and(|order| order > head.local_order))
            || (matches!(
                message.header().operation,
                Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
            ) && Self::parse_consumer_offset_request(message.header().operation, message)
                .is_ok_and(|(kind, id, offset, _)| {
                    self.consumer_offset_is_blocked(kind, id, offset, false)
                }))
    }

    pub(super) fn no_ack_ready(&self) -> bool {
        self.no_ack.front().is_some_and(|head| match head.phase {
            NoAckPhase::Validate => {
                self.no_ack_refusal(head).is_some()
                    || (self.pending_commit.is_none()
                        && (self.maintenance.shutdown.is_some()
                            || !self.consensus.with_pipeline(|pipeline| {
                                pipeline.has_request_before(head.local_order)
                            })))
            }
            NoAckPhase::OffsetReady(_) | NoAckPhase::Directory | NoAckPhase::Reply(_) => true,
            NoAckPhase::OffsetSubmitted(_) | NoAckPhase::DirectorySubmitted => false,
        })
    }

    pub(super) fn no_ack_refusal(&self, head: &PendingNoAck) -> Option<IggyError> {
        (self.fatal.is_some()
            || !self.consensus.is_primary()
            || !self.consensus.is_normal()
            || self.consensus.is_transferring()
            || !self
                .consumer_offset_capacity_for(head.pending.kind)
                .owns(&head.reservation))
        .then_some(IggyError::TransientNotAccepted)
    }

    /// Nothing promotes a queued request during shutdown or a primary transfer,
    /// so answer every one now. None holds an op yet, so its client can safely
    /// retry it.
    pub(super) async fn deny_queued_requests(&self, send_fail_label: &'static str) {
        while let Some(mut request) = self.consensus.pop_queued_request() {
            self.release_queued_install(&request);
            let waiter = request.take_reply_sender();
            Self::send_partition_deny_or_log(
                &self.consensus,
                request.message.header(),
                IggyError::TransientNotAccepted.as_code(),
                send_fail_label,
                waiter,
            )
            .await;
        }
    }

    /// A queued install leaves the queue with its latch. A refused install never
    /// publishes, so its latch would refuse every later copy as already pending.
    fn release_queued_install(
        &self,
        request: &consensus::RequestEntry,
    ) -> Option<InstallConsumerGroupOwnerRequest> {
        let install = (request.message.header().operation == Operation::InstallConsumerGroupOwner)
            .then(|| InstallConsumerGroupOwnerRequest::decode_from(request.message.body()).ok())
            .flatten();
        if install.is_some() && install == self.pending_owner_install.get() {
            self.pending_owner_install.set(None);
        }
        install
    }

    /// Resume a bounded promotion turn without waiting for another commit.
    pub async fn resume_queued_requests(&mut self) {
        if self.queued_requests_ready() {
            self.drain_request_queue_into_prepares(1).await;
        }
    }

    /// Bytes of the prepare that `project` builds. An offset prepare is sized
    /// from `header.size`, because an auto-commit buffer already reserves the
    /// owner trailer past it.
    pub(super) fn prepared_request_size(message: &Message<RoutedRequestHeader>) -> usize {
        if matches!(
            message.header().operation,
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
        ) {
            message.header().size as usize
                + iggy_binary_protocol::requests::consumer_offsets::PREPARED_OWNER_GENERATION_SIZE
        } else {
            message.as_slice().len()
        }
    }

    async fn deny_queued_request(
        &self,
        header: &RoutedRequestHeader,
        status: u32,
        send_fail_label: &'static str,
        waiter: Option<consensus::Sender<Message<ReplyHeader>>>,
        consecutive_denials: &mut usize,
    ) -> bool {
        Self::send_partition_deny_or_log(self.consensus(), header, status, send_fail_label, waiter)
            .await;
        Self::record_promotion_denial(consecutive_denials)
    }

    const fn record_promotion_denial(consecutive_denials: &mut usize) -> bool {
        *consecutive_denials += 1;
        *consecutive_denials >= PROMOTION_DENIALS_MAX
    }
}
