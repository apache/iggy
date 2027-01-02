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

use super::replication::PrepareSource;
use super::{
    Disposition, IggyPartition, NoAckPhase, PROMOTION_DENIALS_MAX, PendingNoAck,
    commits::link_store_revision, committed_reply_body, segment_holding,
};
use crate::journal::MessageLookup;
use crate::migration_import::IMPORTED_OFFSET_GENERATION;
use crate::producer_state::ProducerAdmission;
use consensus::client_table::{RequestStatus, is_partition_receipt_operation};
use consensus::{
    Consensus, LocalRequestOrder, PartitionDiagEvent, Pipeline, PlaneKind, ReplicaLogContext,
    RequestLogEvent, Sequencer, SimEventKind, build_deny_reply_from_request,
    build_reply_from_request, emit_partition_diag, emit_sim_event,
};
use iggy_binary_protocol::batch::BatchHeader;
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
use server_common::send_messages::{ChecksumMode, convert_request_message, validated_request_size};
use server_common::sharding::IggyNamespace;

use std::ops::ControlFlow;
use tracing::warn;

/// Who hands a request to the partition. A send is taken only from the
/// source the partition's log comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestSource {
    ReceiptOnly,
    /// A client of this cluster.
    Client,
    /// The node's upload path, with a placed batch.
    Placed,
    /// The node's link to another cluster, with a batch of that cluster.
    Linked,
}

/// A consumer offset request as `parse_consumer_offset_request` reads it:
/// the consumer kind and id, the offset of a store, and the ack level.
type ParsedOffsetRequest = (ConsumerKind, u32, Option<u64>, AckLevel);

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
                if let [previous, next, ..] = &segments[segment_index..]
                    && *offset > previous.end_offset
                    && next.starts_after_gap
                {
                    // The marked gap contains no messages. Its predecessor may be offline.
                    return (segment_index + 1, 0, None);
                }
                let entry = self
                    .log
                    .segment_indexes(segment_index)
                    .and_then(|cache| cache.offset_lower_bound(*offset));
                let position = entry.map_or(0, |index| index.position);
                (segment_index, position, entry.map(|index| index.offset))
            }
            MessageLookup::Timestamp {
                timestamp,
                first_offset,
                ..
            } => {
                // Resolve the starting SEGMENT from segment metadata, not from
                // the per-segment index caches: sealed segments drop their
                // cache at rotation, and a cache miss must not read as "the
                // timestamp is not in this segment" (skipping a sealed segment
                // loses its messages). Timestamps are monotone across
                // segments, so the first segment whose max timestamp reaches
                // the query is the correct start; the walk filters precisely,
                // so an early start is safe. A segment that ends below
                // `first_offset` holds nothing the poll may read, and starting
                // in it would spend the walked segments on it.
                let segment_index = segments
                    .iter()
                    .position(|segment| {
                        segment.end_offset >= *first_offset && segment.max_timestamp >= *timestamp
                    })
                    .unwrap_or_else(|| segments.len().saturating_sub(1));
                let position = self
                    .log
                    .segment_indexes(segment_index)
                    .and_then(|cache| cache.timestamp_poll_start(*timestamp))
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
    pub async fn on_request(
        &mut self,
        message: Message<RoutedRequestHeader>,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) {
        self.admit_request(message, reply, RequestSource::Client)
            .await;
        self.release_send_space();
    }

    /// Resolve a retry during an export without admitting a new write.
    pub async fn migration_receipt(
        &self,
        message: Message<RoutedRequestHeader>,
    ) -> Option<Message<ReplyHeader>> {
        if !is_partition_receipt_operation(message.header().operation)
            || is_auto_commit_client(message.header().client)
        {
            return None;
        }
        let (sender, receiver) = consensus::oneshot_channel();
        drop(
            self.request_disposition(message, &mut Some(sender), RequestSource::ReceiptOnly)
                .await,
        );
        receiver.await.ok()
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
            || consensus.needs_superblock_persist()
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
    /// A group with an [open cut](Self::open_cut), or one draining for one,
    /// takes none: the object of a send staged before the cut would keep a
    /// claim on offsets of the partition under a view the cut moved past.
    /// Neither does a group that drains for a history transition or whose
    /// history is deleted, as admission refuses every send of those.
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
            && self.handover_drain.is_none()
            && !self.has_open_cut()
            && !self.awaiting_epoch_confirmation()
            && self.keeps_its_history()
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
            && self.handover_drain.is_none()
            && !self.has_open_cut()
            && !self.awaiting_epoch_confirmation()
            && self.keeps_its_history()
    }

    /// Whether the partition answers a copy of a send from its receipt
    /// though it takes no send of the node's upload path: it drains for a
    /// handover, holds an open cut, or awaits confirmation of its target epoch
    /// without an open cut, and admission looks for copies before it refuses a
    /// request for any of them.
    #[must_use]
    pub fn answers_copies_while_coordinating(&self) -> bool {
        (self.handover_drain.is_some() || self.has_open_cut() || self.awaiting_epoch_confirmation())
            && self.keeps_long_term_log()
            && !self.refuses_requests()
            && self.takes_messages_of_its_topic()
            && self.keeps_its_history()
    }

    /// The refusal that admission gives `header`, a send that the node's
    /// upload path takes, for the metadata it needs or the history it names.
    /// The upload path asks before it stores the messages, so no object
    /// holds a batch that the partition refuses for that. `None` while this
    /// replica refuses every request, as admission checks that first, and
    /// [`Self::takes_placed_sends`] says so.
    #[must_use]
    pub fn history_refusal(&self, header: &RoutedRequestHeader) -> Option<IggyError> {
        if self.refuses_requests() {
            return None;
        }
        self.unready_history(header).map(|(error, _)| error)
    }

    /// Whether the history of this incarnation goes on: no transition of it
    /// is latched or committed.
    const fn keeps_its_history(&self) -> bool {
        self.pending_history_transition.get().is_none() && !self.history_deleted()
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

    /// The answer to a send that this partition holds already, committed or
    /// not, so that the node's upload path stores its messages only once.
    /// Also the refusal of a send whose client has another request in flight
    /// here, or whose request number names a receipt of another operation,
    /// which the partition refuses before it looks for a copy: staged, it
    /// would count in the offsets that the objects sealed until then claim.
    /// `message` is in the admitted form, with its messages, and `batch` the
    /// header of its batch, which the upload path decoded already.
    ///
    /// `None` for a send that is new here, and while the partition would
    /// refuse the request before it looks for an earlier copy.
    #[must_use]
    pub fn answer_to_copy(
        &self,
        message: &Message<RoutedRequestHeader>,
        batch: &BatchHeader,
    ) -> Option<Message<ReplyHeader>> {
        let header = message.header();
        let status = if is_auto_commit_client(header.client) {
            RequestStatus::New
        } else {
            self.dedup.check_partition_request(
                header.client,
                header.user_id,
                header.session,
                header.request,
                header.operation,
            )
        };
        let answer = match status {
            RequestStatus::New => self.answer_to_uncommitted_copy(message, batch),
            RequestStatus::Duplicate(cached) => (cached.header().partition_incarnation
                == self.created_revision())
            .then(|| cached.into_message()),
            RequestStatus::AlreadyApplied { .. } => {
                Some(self.denial_of(header, &IggyError::RequestTooOld))
            }
            // The receipt under this request number is of another operation,
            // which admission refuses before the producer check could answer
            // the batch as a committed copy.
            RequestStatus::OperationMismatch { .. } => {
                Some(self.denial_of(header, &IggyError::InvalidCommand))
            }
            RequestStatus::NoSession
            | RequestStatus::Fenced { .. }
            | RequestStatus::EpochAhead { .. } => None,
        }?;
        self.looks_for_copies_of(message).then_some(answer)
    }

    /// The answer that the partition gives a send that it has yet to take
    /// when [`Self::forecast_send`] tells `admission` for it: the refusal of
    /// its admission or of the producer check at its promotion, or the
    /// committed copy. `None` for a batch that the partition appends.
    #[must_use]
    pub fn answer_to_producer_check(
        &self,
        header: &RoutedRequestHeader,
        admission: Result<ProducerAdmission, IggyError>,
    ) -> Option<Message<ReplyHeader>> {
        let error = match admission {
            Ok(ProducerAdmission::Duplicate { base_offset }) => {
                return Some(self.producer_duplicate_reply(header, base_offset));
            }
            Ok(admission) => admission.refusal()?,
            Err(error) => error,
        };
        Some(self.denial_of(header, &error))
    }

    /// The answer to a send without a receipt here, when a request of its
    /// client is in flight or its batch came with another request.
    fn answer_to_uncommitted_copy(
        &self,
        message: &Message<RoutedRequestHeader>,
        batch: &BatchHeader,
    ) -> Option<Message<ReplyHeader>> {
        let header = message.header();
        if !is_auto_commit_client(header.client)
            && let Some(error) = self.pending_request_refusal(header)
        {
            return Some(self.denial_of(header, &error));
        }
        self.answer_to_batch_copy(message, batch)
    }

    /// The error that [`Self::refuse_duplicate_request`] refuses a request
    /// with while another request of its client is in flight here: one with
    /// another number, or the same number in another session or for another
    /// operation, or a retry of the request in flight. `None` while its
    /// client has none in flight.
    fn pending_request_refusal(&self, header: &RoutedRequestHeader) -> Option<IggyError> {
        let (session, request, operation) = self.consensus.pending_request(header.client)?;
        Some(if request != header.request {
            IggyError::TransientNotAccepted
        } else if session != header.session || operation != header.operation {
            IggyError::InvalidCommand
        } else {
            IggyError::TransientNotCommitted
        })
    }

    /// The answer to a batch of an idempotent producer that this partition
    /// holds from another request. A handover or a seal refuses the request
    /// before the batch is looked up, so neither lets a copy be answered.
    /// Both are asked only once the batch turns out to be a copy, which most
    /// sends are not.
    fn answer_to_batch_copy(
        &self,
        message: &Message<RoutedRequestHeader>,
        batch: &BatchHeader,
    ) -> Option<Message<ReplyHeader>> {
        // The offset the copy committed at, `None` for one in flight.
        let committed_at = match self.check_producer_header(batch) {
            Ok(ProducerAdmission::Duplicate { base_offset }) => Some(base_offset),
            Ok(ProducerAdmission::DuplicateInFlight) => None,
            Ok(
                ProducerAdmission::Append
                | ProducerAdmission::OutOfOrder
                | ProducerAdmission::Unknown
                | ProducerAdmission::StaleEpoch,
            )
            | Err(_) => return None,
        };
        if self.handover_refusal(message).is_some()
            || self.migration_seal_refusal(message).is_some()
        {
            return None;
        }
        Some(committed_at.map_or_else(
            || self.denial_of(message.header(), &IggyError::TransientNotCommitted),
            |base_offset| self.producer_duplicate_reply(message.header(), base_offset),
        ))
    }

    /// Whether the admission of `message`, a send, gets as far as the lookup
    /// of an earlier copy: none of the checks that
    /// [`Self::request_disposition`] makes before it refuses the request.
    fn looks_for_copies_of(&self, message: &Message<RoutedRequestHeader>) -> bool {
        let header = message.header();
        let session_is_ready = is_auto_commit_client(header.client)
            || (!self.owes_session_retirement()
                && header.metadata_watermark >= self.required_metadata_frontier
                && !self.pending_session_retirement(header.client, header.session));
        session_is_ready
            && !self.refuses_requests()
            && !self.committed_history_pending()
            && header.minimum_metadata_op <= header.metadata_watermark
            && self.request_history_available(header)
            && self.pending_history_transition.get().is_none()
    }

    fn denial_of(&self, header: &RoutedRequestHeader, error: &IggyError) -> Message<ReplyHeader> {
        build_deny_reply_from_request(&self.consensus, header, error.as_code())
    }

    /// Whether a committed op is not applied here and its prepare left the
    /// pipeline. Recovered commits need receipt restoration; live pipeline
    /// entries already carry the pending identity and immutable capacity.
    fn committed_history_pending(&self) -> bool {
        let consensus = self.consensus();
        consensus.commit_min() < consensus.commit_max()
            && consensus.with_pipeline(|pipeline| {
                pipeline.entry_by_op(consensus.commit_min() + 1).is_none()
                    || pipeline.entry_by_op(consensus.commit_max()).is_none()
            })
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
        let ControlFlow::Continue(disposition) =
            self.request_disposition(message, &mut reply, source).await
        else {
            return;
        };

        match disposition {
            Disposition::Replicate(prepare) => {
                self.replicate(prepare, PrepareSource::Projected).await;
            }
            Disposition::NoAck {
                request_header,
                kind,
                consumer_id,
                offset,
                link_revision,
            } => {
                self.apply_consumer_offset_no_ack(
                    request_header,
                    kind,
                    consumer_id,
                    offset,
                    link_revision,
                    reply.take(),
                )
                .await;
            }
        }
    }

    /// Run the admission checks of [`Self::admit_request`] in their order and
    /// pick how the request goes on. `Break` means the request was answered or
    /// dropped on the way.
    async fn request_disposition(
        &self,
        message: Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        source: RequestSource,
    ) -> ControlFlow<(), Disposition> {
        let namespace = IggyNamespace::from_raw(message.header().group);
        let client_id = message.header().client;
        let request = message.header().request;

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

        let (mut message, frame_bytes) =
            self.convert_admitted_request(namespace, message, source)?;
        self.refuse_unavailable_request(&message, reply, source)
            .await?;

        self.refuse_unready_history(&message, reply).await?;
        self.refuse_owner_retirement(&message, reply).await?;
        self.admit_history_transition(&message, reply).await?;
        // Latched only once the request is queued or pipelined, so a refusal
        // below never leaves an install the partition will not apply.
        let owner_install = self.admitted_owner_install(&message, reply).await?;
        self.refuse_unready_session(&mut message, reply, client_id, frame_bytes)
            .await?;

        self.refuse_retirement_conflict(&message, reply, client_id)
            .await?;

        let consumer_offset = self.parse_admitted_consumer_offset(&message)?;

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
            self.refuse_duplicate_request(&message, reply, client_id, request)
                .await?;
            if source == RequestSource::ReceiptOnly {
                return ControlFlow::Break(());
            }
            self.refuse_during_coordination(&message, reply).await?;
            self.refuse_missing_retry_capacity(&message, reply, client_id)
                .await?;
        }

        self.refuse_unplaceable_send(&message, reply).await?;

        let message = self
            .bind_offset_owner(
                message,
                reply,
                consumer_offset,
                client_id,
                namespace,
                frame_bytes,
            )
            .await?;

        let offset_blocked = consumer_offset.is_some_and(|(kind, id, offset, _)| {
            self.consumer_offset_is_blocked(kind, id, offset, true)
        });
        if let Some((kind, consumer_id, _, _)) = consumer_offset
            && ((message.header().operation == Operation::DeleteConsumerOffset
                && self.geo_delete_blocked_by_adoption(kind, consumer_id))
                || (message.header().operation == Operation::StoreConsumerOffset
                    && kind == ConsumerKind::Consumer
                    && self.geo_plain_consumer_store_blocked(consumer_id)))
        {
            Self::send_partition_deny_or_log(
                consensus,
                message.header(),
                IggyError::TransientNotAccepted.as_code(),
                "geo position change waiting on adoption or bind",
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
        }
        self.refuse_invalid_offset_change(&message, reply, consumer_offset, offset_blocked)
            .await?;

        self.dispose_admitted_request(
            message,
            reply,
            consumer_offset,
            offset_blocked,
            owner_install,
            source,
        )
        .await
    }

    /// The admitted form of `message` and its prepared frame size: a wire-form
    /// `SendMessages` is converted (or validated in place for `ReceiptOnly`),
    /// and every other request is taken as it is.
    fn convert_admitted_request(
        &self,
        namespace: IggyNamespace,
        message: Message<RoutedRequestHeader>,
        source: RequestSource,
    ) -> ControlFlow<(), (Message<RoutedRequestHeader>, usize)> {
        let consensus = self.consensus();
        if source == RequestSource::ReceiptOnly
            && message.header().operation == Operation::SendMessages
        {
            return match validated_request_size(namespace, &message) {
                Ok(frame_bytes) => ControlFlow::Continue((message, frame_bytes)),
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
                    ControlFlow::Break(())
                }
            };
        }
        let message = if matches!(source, RequestSource::Placed | RequestSource::Linked) {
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
                    return ControlFlow::Break(());
                }
            }
        } else {
            message
        };
        let frame_bytes = Self::prepared_request_size(&message);
        ControlFlow::Continue((message, frame_bytes))
    }

    /// Deny a request that this replica cannot admit now: it is a backup, the
    /// request does not carry what the partition's segments hold, the
    /// partition is in a handover, `refuses_requests` holds, or its committed
    /// history is pending.
    async fn refuse_unavailable_request(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        source: RequestSource,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
        let (placed, linked) = (
            source == RequestSource::Placed,
            source == RequestSource::Linked,
        );
        let committed_history_pending = self.committed_history_pending();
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
            return ControlFlow::Break(());
        }
        // A partition takes what its segments may hold. Placed batches
        // come from the node's upload path only, and only a partition
        // that keeps the long-term log holds them, in any mode: a send
        // uploaded before the partition stopped placing still commits.
        // One that follows another cluster's log holds what the origin's
        // manifests list and nothing else. One that a link feeds takes
        // the batches of the link, and no other partition takes those.
        let sends = message.header().operation == Operation::SendMessages;
        let placement_refusal = if placed
            && !(sends && self.keeps_long_term_log() && self.is_placed_request(message))
        {
            Some("send does not carry what the partition's segments hold")
        } else if self.peer_log.is_some() && sends {
            Some("send to a partition that follows another cluster's log")
        } else if sends && ((!linked && self.imports_open()) || !self.holds_batches_from(linked)) {
            Some("send does not come from where the partition's log does")
        } else {
            None
        };
        if let Some(refusal) = placement_refusal {
            Self::send_partition_deny_or_log(
                consensus,
                message.header(),
                IggyError::FeatureUnavailable.as_code(),
                refusal,
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
        }
        if is_auto_commit_client(message.header().client) {
            self.refuse_during_coordination(message, reply).await?;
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
            return ControlFlow::Break(());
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
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    async fn refuse_during_coordination(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> ControlFlow<()> {
        let coordination_refusal = self
            .handover_refusal(message)
            .map(|refusal| (IggyError::TransientNotAccepted, refusal))
            .or_else(|| {
                self.migration_seal_refusal(message)
                    .map(|refusal| (IggyError::ClusterOperationActive, refusal))
            });
        if let Some((error, refusal)) = coordination_refusal {
            Self::send_partition_deny_or_log(
                self.consensus(),
                message.header(),
                error.as_code(),
                refusal,
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Deny a request that needs newer metadata or names a history this
    /// replica no longer holds.
    async fn refuse_unready_history(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> ControlFlow<()> {
        if let Some((error, refusal)) = self.unready_history(message.header()) {
            Self::send_partition_deny_or_log(
                self.consensus(),
                message.header(),
                error.as_code(),
                refusal,
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Why a request that needs newer metadata or names a history this
    /// replica no longer holds is refused, and with what.
    fn unready_history(&self, header: &RoutedRequestHeader) -> Option<(IggyError, &'static str)> {
        // A caller context from a node ahead of the dispatching one can name
        // an incarnation this replica has not materialized yet, so only a
        // dispatch that applied the caller's metadata may refuse its history.
        if header.minimum_metadata_op > header.metadata_watermark {
            return Some((
                IggyError::TransientNotAccepted,
                "request requires newer metadata",
            ));
        }
        if !self.request_history_available(header) {
            return Some((
                IggyError::HistoryUnavailable,
                "request history is no longer available",
            ));
        }
        None
    }

    /// Deny an owner retirement catalog that is invalid, or that would retire
    /// an owner whose offset cleanup or install is still in flight.
    async fn refuse_owner_retirement(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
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
                return ControlFlow::Break(());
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
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    /// Latch a valid history transition once the partition drained every
    /// admitted operation, and deny every other request while one is latched.
    async fn admit_history_transition(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
        if message.header().operation == Operation::TransitionPartitionHistory {
            let transition = match TransitionPartitionHistoryRequest::decode_from(message.body()) {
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
                    return ControlFlow::Break(());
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
                return ControlFlow::Break(());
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
                return ControlFlow::Break(());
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
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// The consumer group owner install that `message` carries, `None` for
    /// every other operation. Deny an install that is invalid or that the
    /// partition has no room for.
    async fn admitted_owner_install(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> ControlFlow<(), Option<InstallConsumerGroupOwnerRequest>> {
        let consensus = self.consensus();
        if message.header().operation == Operation::InstallConsumerGroupOwner {
            let installation = match InstallConsumerGroupOwnerRequest::decode_from(message.body()) {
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
                    return ControlFlow::Break(());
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
                return ControlFlow::Break(());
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
                return ControlFlow::Break(());
            }
            self.refuse_repeated_owner_install(message, reply, installation)
                .await?;
            ControlFlow::Continue(Some(installation))
        } else {
            ControlFlow::Continue(None)
        }
    }

    /// Deny an owner install that is pending already, conflicts with the
    /// installed owner, or was applied or superseded.
    async fn refuse_repeated_owner_install(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        installation: InstallConsumerGroupOwnerRequest,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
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
            return ControlFlow::Break(());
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
            return ControlFlow::Break(());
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
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Deny a state-machine command the machine refuses, and a request that
    /// waits for a session retirement, for newer metadata, or that is larger
    /// than one prepare.
    #[expect(
        clippy::expect_used,
        reason = "`PREPARE_BYTES_MAX` is the constant 64 MiB, far under `u32::MAX`"
    )]
    async fn refuse_unready_session(
        &self,
        message: &mut Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        client_id: u128,
        frame_bytes: usize,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
        if message.header().operation == Operation::StateMachineCommand
            && let Some((error, reason)) = self.command_refusal(message)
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
            return ControlFlow::Break(());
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
            return ControlFlow::Break(());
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
            return ControlFlow::Break(());
        }
        if self.persistence.is_some() && frame_bytes > journal::partition_journal::PREPARE_BYTES_MAX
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
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Deny a request whose session retirement conflicts with a pending one.
    async fn refuse_retirement_conflict(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        client_id: u128,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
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
                return ControlFlow::Break(());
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
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// The parsed consumer offset of an offset store or delete, `None` for
    /// every other operation. `Break` when the request does not parse.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the two consumer offset `Operation`s named here carry an offset request, \
                  and every other operation of the protocol has none to parse"
    )]
    fn parse_admitted_consumer_offset(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> ControlFlow<(), Option<ParsedOffsetRequest>> {
        let consensus = self.consensus();
        // Parse once for both the delete-existence check and AckLevel dispatch.
        let consumer_offset = match message.header().operation {
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset => {
                match Self::parse_consumer_offset_request(message.header().operation, message) {
                    Ok(parsed) => Some(parsed),
                    Err(error) => {
                        emit_partition_diag(
                            tracing::Level::WARN,
                            &PartitionDiagEvent::new(
                                ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                                "failed to parse consumer offset request",
                            )
                            .with_operation(message.header().operation)
                            .with_error(error.to_string()),
                        );
                        return ControlFlow::Break(());
                    }
                }
            }
            _ => None,
        };
        ControlFlow::Continue(consumer_offset)
    }

    /// Answer a request that is committed already or in flight from the
    /// session's dedup slice.
    async fn refuse_duplicate_request(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        client_id: u128,
        request: u64,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
        self.answer_dedup_status(message, reply, client_id, request)
            .await?;
        if let Some(error) = self.pending_request_refusal(message.header()) {
            Self::send_partition_deny_or_log(
                consensus,
                message.header(),
                error.as_code(),
                "in-flight dedup transient reply send failed",
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Deny a new request whose client has no room in the dedup retry table.
    async fn refuse_missing_retry_capacity(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        client_id: u128,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
        if !consensus.has_retry_capacity(&self.dedup, client_id) {
            Self::send_partition_deny_or_log(
                consensus,
                message.header(),
                IggyError::TransientNotAccepted.as_code(),
                "retry protection capacity reached",
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Answer a request that the session's dedup slice does not take as new:
    /// the cached reply of a duplicate, or a denial.
    async fn answer_dedup_status(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        client_id: u128,
        request: u64,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
        match self.dedup.check_partition_request(
            client_id,
            message.header().user_id,
            message.header().session,
            request,
            message.header().operation,
        ) {
            RequestStatus::New => {}
            RequestStatus::Duplicate(cached) => {
                if cached.header().partition_incarnation != self.created_revision() {
                    Self::send_partition_deny_or_log(
                        consensus,
                        message.header(),
                        IggyError::HistoryUnavailable.as_code(),
                        "retained receipt belongs to destroyed history",
                        reply.take(),
                    )
                    .await;
                    return ControlFlow::Break(());
                }
                Self::deliver_reply_or_log(
                    &self.consensus,
                    message.header(),
                    cached,
                    reply.take(),
                    "duplicate reply send failed",
                )
                .await;
                return ControlFlow::Break(());
            }
            status @ (RequestStatus::AlreadyApplied { .. }
            | RequestStatus::OperationMismatch { .. }
            | RequestStatus::NoSession
            | RequestStatus::Fenced { .. }
            | RequestStatus::EpochAhead { .. }) => {
                let error = match status {
                    RequestStatus::AlreadyApplied { .. } => {
                        emit_partition_diag(
                            tracing::Level::DEBUG,
                            &PartitionDiagEvent::new(
                                ReplicaLogContext::from_consensus(consensus, PlaneKind::Partitions),
                                "rejecting client request aged out of the dedup window",
                            )
                            .with_operation(message.header().operation)
                            .with_client(client_id)
                            .with_request(request),
                        );
                        IggyError::RequestTooOld
                    }
                    RequestStatus::OperationMismatch { .. } => IggyError::InvalidCommand,
                    RequestStatus::New
                    | RequestStatus::Duplicate(_)
                    | RequestStatus::NoSession
                    | RequestStatus::Fenced { .. }
                    | RequestStatus::EpochAhead { .. } => IggyError::Unauthenticated,
                };
                Self::send_partition_deny_or_log(
                    consensus,
                    message.header(),
                    error.as_code(),
                    "dedup rejection reply failed",
                    reply.take(),
                )
                .await;
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    /// Deny a send while the data disk is below its free-space reserve or the
    /// geo topic object is unread.
    async fn refuse_unplaceable_send(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
        // Only messages grow the disk without bound. Offsets, segment
        // deletion and every other operation stay admitted, so a consumer
        // and retention can still make room. Below the dedup lookup: a
        // retry is owed the outcome of its original, which this refusal
        // would replace with a claim that nothing was admitted.
        if message.header().operation == Operation::SendMessages
            && !self.reserve_send_space(message)
        {
            Self::send_partition_deny_or_log(
                consensus,
                message.header(),
                IggyError::FreeSpaceReserveReached.as_code(),
                "the batch would take the data disk below its free-space reserve",
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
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
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Bind a group offset write to its installed owner generation, and deny
    /// one that waits for an owner install, does not match the owner, or does
    /// not fit the partition WAL.
    async fn bind_offset_owner(
        &self,
        message: Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        consumer_offset: Option<ParsedOffsetRequest>,
        client_id: u128,
        namespace: IggyNamespace,
        frame_bytes: usize,
    ) -> ControlFlow<(), Message<RoutedRequestHeader>> {
        let consensus = self.consensus();
        // A group's offsets wait for its installation, or they would land
        // behind the install under the old owner token. An external group has
        // no owner token, but the install can be the fence of its deletion.
        // The deletion removes the offsets of the group after that, and with
        // them an acknowledged one behind the fence. The latch names only the
        // last install, so after a view change every group waits for the
        // barrier.
        if let Some((ConsumerKind::ConsumerGroup | ConsumerKind::ExternalGroup, consumer_id, _, _)) =
            consumer_offset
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
            return ControlFlow::Break(());
        }
        // A group offset write without a position carries owner 0. It
        // takes the installed generation before the owner match, so
        // promotion, the prepare and apply all see the bound owner.
        let message = match consumer_offset {
            Some((ConsumerKind::ConsumerGroup, consumer_id, _, _))
                if message.header().owner_generation == 0 && !is_auto_commit_client(client_id) =>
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
            && (!self.matches_consumer_owner(
                kind,
                consumer_id,
                message.header().client,
                message.header().session,
                message.header().owner_generation,
                message.header().operation,
            ) || self.is_stale_link_store(kind, consumer_id, &message))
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
            return ControlFlow::Break(());
        }
        if self
            .persistence
            .as_ref()
            .is_some_and(|persistence| !persistence.admit_request(frame_bytes))
        {
            Self::send_partition_deny_or_log(
                consensus,
                message.header(),
                IggyError::TransientNotAccepted.as_code(),
                "partition WAL backpressure reply failed",
                reply.take(),
            )
            .await;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(message)
    }

    fn offset_request_range_error(
        &self,
        header: &RoutedRequestHeader,
        kind: ConsumerKind,
        offset: u64,
    ) -> Option<IggyError> {
        if header.owner_generation == IMPORTED_OFFSET_GENERATION
            && is_auto_commit_client(header.client)
            && self.takes_imports()
            && self.mint_frontier() == 0
        {
            return None;
        }
        self.store_offset_range_error(kind, offset)
    }

    /// Deny a delete of a missing consumer offset and a store of an offset out
    /// of range.
    async fn refuse_invalid_offset_change(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        consumer_offset: Option<ParsedOffsetRequest>,
        offset_blocked: bool,
    ) -> ControlFlow<()> {
        let consensus = self.consensus();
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
            return ControlFlow::Break(());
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
            && let Some(error) =
                self.offset_request_range_error(message.header(), kind, requested_offset)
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
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Whether a single-replica `NoAck` consumer offset mutation can bypass
    /// VSR without diverging `GeoPositions`.
    fn local_no_ack_offset(
        &self,
        operation: Operation,
        consumer_offset: Option<ParsedOffsetRequest>,
    ) -> Option<(ConsumerKind, u32, Option<u64>)> {
        let (kind, consumer_id, offset, AckLevel::NoAck) = consumer_offset? else {
            return None;
        };
        if self.consensus().replica_count() != 1
            || !matches!(
                operation,
                Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
            )
            || (operation == Operation::DeleteConsumerOffset
                && self.has_geo_delete_effect(kind, consumer_id))
            || (operation == Operation::StoreConsumerOffset
                && offset
                    .is_some_and(|offset| self.has_geo_store_effect(kind, consumer_id, offset)))
        {
            return None;
        }
        Some((kind, consumer_id, offset))
    }

    /// How an admitted request goes on: the node-local `NoAck` path, the
    /// request queue, or a prepare that this call pipelines.
    async fn dispose_admitted_request(
        &self,
        message: Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        consumer_offset: Option<ParsedOffsetRequest>,
        offset_blocked: bool,
        owner_install: Option<InstallConsumerGroupOwnerRequest>,
        source: RequestSource,
    ) -> ControlFlow<(), Disposition> {
        let consensus = self.consensus();
        if let Some((kind, consumer_id, offset)) =
            self.local_no_ack_offset(message.header().operation, consumer_offset)
        {
            let header = message.header();
            ControlFlow::Continue(Disposition::NoAck {
                request_header: Box::new(*header),
                kind,
                consumer_id,
                offset,
                link_revision: link_store_revision(header.operation, kind, message.body()),
            })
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
                    return ControlFlow::Break(());
                }
            };
            // Two-queue: prepare slot -> project+replicate; prepare full +
            // request room -> buffer; both full -> drop+warn (client retries
            // via read-timeout).
            let queued = offset_blocked
                || (self.local_request_must_queue() && !Self::is_geo_command(&message));
            let linked = source == RequestSource::Linked;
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
                return ControlFlow::Break(());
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
                return ControlFlow::Break(());
            }

            if reservation == crate::PartitionIoVerdict::Failed {
                self.deny_unreserved_send(message.header(), reply.take())
                    .await;
                return ControlFlow::Break(());
            }
            // The producers of a linked batch were admitted by the
            // cluster that wrote it. Their sequences are recorded at
            // commit and judged nowhere else.
            if !linked && !self.admit_producer_batch(&message, reply).await {
                return ControlFlow::Break(());
            }
            self.admit_request_floor(&message, reply).await?;
            if let Some((kind, consumer_id, Some(_), _)) = consumer_offset
                && !self
                    .admit_consumer_offset_key(message.header(), kind, consumer_id, reply)
                    .await
            {
                self.log.journal().inner.release_drained_floor();
                return ControlFlow::Break(());
            }

            if owner_install.is_some() {
                self.pending_owner_install.set(owner_install);
            }
            let prepare = self.pipeline_local_request(message, reply.take(), Some(order));
            ControlFlow::Continue(Disposition::Replicate(prepare))
        }
    }

    /// Promote requests in local admission order after their predecessors settle.
    /// A reservation wait retains the original queue head and its reply sender.
    pub async fn drain_request_queue_into_prepares(&mut self, slots_freed: usize) {
        if self.refuses_prepares() {
            self.notify_io();
            return;
        }

        if self.handover_drain.is_some()
            || self.open_cut().is_some()
            || self.awaiting_epoch_confirmation()
        {
            self.deny_queued_requests("partition handover").await;
            return;
        }
        self.resynchronize_consumer_offset_reservations();
        let mut promoted = 0;
        let mut consecutive_denials = 0usize;
        while promoted < slots_freed && !self.local_pipeline_full() {
            if !self.consensus.is_primary()
                || !self.consensus.is_normal()
                || self.consensus.is_transferring()
                || self.consensus.needs_superblock_persist()
                || self.fatal.is_some()
            {
                break;
            }
            let Some((header, order, reservation_ready, mut request)) =
                self.pop_promotable_request().await
            else {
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
                match Self::record_promotion_denial(&mut consecutive_denials) {
                    QueueRefusal::Stop => break,
                    QueueRefusal::Next => continue,
                }
            }

            // Taken before the preflight so a refusal answers the parked waiter
            // instead of waking it with `Canceled`.
            let mut reply_sender = request.take_reply_sender();
            if let ControlFlow::Break(refusal) = self
                .screen_queued_request(
                    &request,
                    &header,
                    reservation_ready,
                    &mut reply_sender,
                    &mut consecutive_denials,
                )
                .await
            {
                self.log.journal().inner.release_drained_floor();
                match refusal {
                    QueueRefusal::Stop => break,
                    QueueRefusal::Next => continue,
                }
            }
            consecutive_denials = 0;
            if queued_install.is_some() {
                self.pending_owner_install.set(queued_install);
            }
            let prepare = self.pipeline_local_request(request.message, reply_sender, order);
            promoted += 1;
            self.replicate(prepare, PrepareSource::Projected).await;
            self.release_send_space();
            drop(context);
        }
        self.drain_no_ack().await;
    }

    /// Pop the head of the request queue once its offsets are reserved, with
    /// the header and local order it had before the reservation ran and the
    /// reservation verdict. `None` leaves the head queued: the queue is empty,
    /// the head is blocked, its reservation waits, or it changed meanwhile.
    async fn pop_promotable_request(
        &self,
    ) -> Option<(
        RoutedRequestHeader,
        Option<LocalRequestOrder>,
        crate::PartitionIoVerdict,
        consensus::RequestEntry,
    )> {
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
        let (header, order, ceiling, blocked) = head?;
        if blocked {
            return None;
        }
        let reservation_ready = if let Some(ceiling) = ceiling {
            self.reserve_offsets_through_retryable(ceiling).await
        } else {
            crate::PartitionIoVerdict::Ready
        };
        if reservation_ready == crate::PartitionIoVerdict::Pending {
            return None;
        }
        let unchanged = self.consensus.with_pipeline(|pipeline| {
            pipeline.request_head().is_some_and(|request| {
                request.local_order == order
                    && bytemuck::bytes_of(request.message.header()) == bytemuck::bytes_of(&header)
            })
        });
        if !unchanged {
            return None;
        }
        let request = self.consensus.pop_queued_request()?;
        Some((header, order, reservation_ready, request))
    }

    /// Refuse the popped queue head where promotion must not go on: its
    /// history is gone, its offset owner changed, it does not fit the
    /// partition now, or its offset change, producer batch or send space is
    /// refused. `Break` says whether the drain stops or takes the next head.
    async fn screen_queued_request(
        &self,
        request: &consensus::RequestEntry,
        header: &RoutedRequestHeader,
        reservation_ready: crate::PartitionIoVerdict,
        reply_sender: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        consecutive_denials: &mut usize,
    ) -> ControlFlow<QueueRefusal> {
        if !self.request_history_available(header) {
            return ControlFlow::Break(
                self.deny_queued_request(
                    header,
                    IggyError::HistoryUnavailable.as_code(),
                    "queued request belongs to destroyed history",
                    reply_sender.take(),
                    consecutive_denials,
                )
                .await,
            );
        }
        let offset_request = matches!(
            header.operation,
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
        )
        .then(|| Self::parse_consumer_offset_request(header.operation, &request.message));
        if let Some(Ok((kind, consumer_id, _, _))) = offset_request
            && (!self.matches_consumer_owner(
                kind,
                consumer_id,
                header.client,
                header.session,
                header.owner_generation,
                header.operation,
            ) || self.is_stale_link_store(kind, consumer_id, &request.message))
        {
            return ControlFlow::Break(
                self.deny_queued_request(
                    header,
                    IggyError::ConsumerGroupPartitionNotOwned(
                        header.client,
                        u32::try_from(self.namespace().partition_id()).unwrap_or(u32::MAX),
                    )
                    .as_code(),
                    "queued offset owner is no longer installed",
                    reply_sender.take(),
                    consecutive_denials,
                )
                .await,
            );
        }
        self.screen_queued_capacity(
            request,
            header,
            reservation_ready,
            reply_sender,
            consecutive_denials,
        )
        .await?;
        if let Some(parsed) = offset_request {
            self.screen_queued_offset(parsed, header, reply_sender, consecutive_denials)
                .await?;
        }
        if !self
            .admit_producer_batch(&request.message, reply_sender)
            .await
        {
            return ControlFlow::Break(Self::record_promotion_denial(consecutive_denials));
        }
        // The disk can fall short while a send waits in the queue. It
        // holds no op yet, so its client can safely retry it.
        if header.operation == Operation::SendMessages && !self.reserve_send_space(&request.message)
        {
            return ControlFlow::Break(
                self.deny_queued_request(
                    header,
                    IggyError::FreeSpaceReserveReached.as_code(),
                    "the batch would now take the data disk below its free-space reserve",
                    reply_sender.take(),
                    consecutive_denials,
                )
                .await,
            );
        }
        // A rejected or duplicate send must not raise the high-water mark
        // while older entries still occupy the journal.
        if header.operation == Operation::SendMessages
            && self
                .admit_request_floor(&request.message, reply_sender)
                .await
                .is_break()
        {
            self.release_send_space();
            return ControlFlow::Break(Self::record_promotion_denial(consecutive_denials));
        }
        ControlFlow::Continue(())
    }

    /// Refuse a queued request that is behind the metadata frontier, whose
    /// offset reservation failed, or that does not fit the partition WAL.
    async fn screen_queued_capacity(
        &self,
        request: &consensus::RequestEntry,
        header: &RoutedRequestHeader,
        reservation_ready: crate::PartitionIoVerdict,
        reply_sender: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        consecutive_denials: &mut usize,
    ) -> ControlFlow<QueueRefusal> {
        if !is_auto_commit_client(header.client)
            && header.metadata_watermark < self.required_metadata_frontier
        {
            return ControlFlow::Break(
                self.deny_queued_request(
                    header,
                    IggyError::TransientNotAccepted.as_code(),
                    "queued request metadata frontier is behind retirement",
                    reply_sender.take(),
                    consecutive_denials,
                )
                .await,
            );
        }
        if reservation_ready == crate::PartitionIoVerdict::Failed {
            self.deny_unreserved_send(header, reply_sender.take()).await;
            return ControlFlow::Break(QueueRefusal::Stop);
        }
        if self.persistence.as_ref().is_some_and(|persistence| {
            !persistence.admit_request(Self::prepared_request_size(&request.message))
        }) || (header.operation != Operation::SendMessages
            && !self.reserve_request_floor(&request.message))
        {
            return ControlFlow::Break(
                self.deny_queued_request(
                    header,
                    IggyError::TransientNotAccepted.as_code(),
                    "queued request exceeds partition journal capacity",
                    reply_sender.take(),
                    consecutive_denials,
                )
                .await,
            );
        }
        ControlFlow::Continue(())
    }

    /// Refuse a queued offset change that does not parse, that the offset
    /// table refuses now, or whose key is not admitted. An auto-commit store
    /// that the durable offsets cover already is answered as committed.
    async fn screen_queued_offset(
        &self,
        parsed: Result<ParsedOffsetRequest, IggyError>,
        header: &RoutedRequestHeader,
        reply_sender: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
        consecutive_denials: &mut usize,
    ) -> ControlFlow<QueueRefusal> {
        let (kind, consumer_id, offset, _) = match parsed {
            Ok(parsed) => parsed,
            Err(error) => {
                return ControlFlow::Break(
                    self.deny_queued_request(
                        header,
                        error.as_code(),
                        "queued consumer offset parse reply failed",
                        reply_sender.take(),
                        consecutive_denials,
                    )
                    .await,
                );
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
                    header,
                    committed_reply_body(header.operation),
                )
                .transmute_header(|mut reply, output: &mut ReplyHeader| {
                    reply.reserved[0] = ReplyHeader::COMMITTED_RESULT;
                    reply.partition_incarnation = header.partition_incarnation;
                    *output = reply;
                });
                // A waiter that stopped waiting has no use for the reply.
                let _: Option<()> = sender.send(reply).ok();
            }
            return ControlFlow::Break(QueueRefusal::Next);
        }
        let validation = offset.map_or_else(
            || self.ensure_consumer_offset_exists(kind, consumer_id),
            |offset| {
                self.offset_request_range_error(header, kind, offset)
                    .map_or(Ok(()), Err)
            },
        );
        if let Err(error) = validation {
            return ControlFlow::Break(
                self.deny_queued_request(
                    header,
                    error.as_code(),
                    "queued consumer offset validation reply failed",
                    reply_sender.take(),
                    consecutive_denials,
                )
                .await,
            );
        }
        if offset.is_some()
            && !self
                .admit_consumer_offset_key(header, kind, consumer_id, reply_sender)
                .await
        {
            return ControlFlow::Break(Self::record_promotion_denial(consecutive_denials));
        }
        ControlFlow::Continue(())
    }

    /// Whether a drain of the request queue can make progress now: a
    /// node-local `NoAck` request is ready, or this normal primary has
    /// pipeline room for a queued head that nothing blocks.
    #[must_use]
    pub fn queued_requests_ready(&self) -> bool {
        self.no_ack_ready()
            || (self.fatal.is_none()
                && self.consensus.is_primary()
                && self.consensus.is_normal()
                && !self.consensus.is_transferring()
                && !self.consensus.needs_superblock_persist()
                && !self.local_pipeline_full()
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
            let _: Option<InstallConsumerGroupOwnerRequest> = self.release_queued_install(&request);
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

    pub(super) fn reserve_request_floor(&self, message: &Message<RoutedRequestHeader>) -> bool {
        self.log
            .journal()
            .inner
            .reserve_request_floor(message, Self::prepared_request_size(message))
    }

    async fn admit_request_floor(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> ControlFlow<()> {
        if self.reserve_request_floor(message) {
            return ControlFlow::Continue(());
        }
        Self::send_partition_deny_or_log(
            self.consensus(),
            message.header(),
            IggyError::TransientNotAccepted.as_code(),
            "partition repair floor backpressure reply failed",
            reply.take(),
        )
        .await;
        ControlFlow::Break(())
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
                + iggy_binary_protocol::requests::consumer_offsets::PREPARED_OFFSET_OVERHEAD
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
    ) -> QueueRefusal {
        Self::send_partition_deny_or_log(self.consensus(), header, status, send_fail_label, waiter)
            .await;
        Self::record_promotion_denial(consecutive_denials)
    }

    const fn record_promotion_denial(consecutive_denials: &mut usize) -> QueueRefusal {
        *consecutive_denials += 1;
        if *consecutive_denials >= PROMOTION_DENIALS_MAX {
            QueueRefusal::Stop
        } else {
            QueueRefusal::Next
        }
    }
}

/// How the request queue drain goes on after it refused its head.
enum QueueRefusal {
    /// Stop the drain.
    Stop,
    /// Take the next queued request.
    Next,
}
