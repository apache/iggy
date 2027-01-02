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
    IggyPartition, PendingCommit, PendingConsumerOffsetCommit, PollCompletion, PollReplication,
    PollVisibility, send_confirmation_body, upsert_offset_max,
};
use crate::PollingConsumer;
use crate::consumer_offset_capacity::ConsumerOffsetCapacityError;
use crate::journal::HeldSend;
use crate::poll_plan::PollReadResult;
use crate::producer_state::{
    InFlightProducer, ProducerAdmission, SendForecast, StampedBatch, UncommittedBatches,
};
use consensus::client_table::CachedReply;
use consensus::{
    AutoCommitRequestContext, Consensus, LocalRequestOrder, Pipeline, PlaneKind, Project,
    Sequencer, build_reply_from_request,
};
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::placement::stored_header;
use iggy_binary_protocol::primitives::consumer::WireConsumer;
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::{
    AckLevel, Command, Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader, WireEncode,
    WireIdentifier,
};
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset, IggyError};
use journal::superblock::SuperblockStore;
use message_bus::{AUTO_COMMIT_CLIENT_ID, MessageBus};
use server_common::Message;
use server_common::poll::PollHistoryId;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::warn;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Accept a read only while its message history still belongs to this owner.
    /// Validation, admission, and progress updates must stay in one synchronous
    /// owner turn so a history change or recovery cannot interleave between them.
    /// Nonempty group reads update `last_polled` even without automatic commits.
    /// Rejection leaves this read's progress unapplied.
    pub(crate) fn complete_poll(
        &mut self,
        result: PollReadResult,
    ) -> Result<PollCompletion, IggyError> {
        // Recovery can become necessary while disk I/O is pending, even if
        // the history identity has not changed.
        if result.context.history != self.poll_history
            || self.fatal.is_some()
            || self.materialization_missing
            || self.peer_log_moved_under_read(&result)
        {
            return Err(IggyError::TransientNotAccepted);
        }
        // The delete fence leaves the history identity unchanged, and this
        // node's metadata can still list the partition after the fence.
        if self.history_deleted() {
            return Err(IggyError::HistoryUnavailable);
        }
        // A view change rebuilds the install latch and barrier from the log,
        // so the owner checks below must run after it.
        self.resynchronize_consumer_offset_reservations();
        if let PollingConsumer::ConsumerGroup(group_id, _) = result.context.consumer {
            // A store by an unassigned owner fails at apply on every replica.
            // The read carries no requester, only the owner it captured.
            if let Some(owner) = result.context.owner.filter(|owner| owner.is_unassigned()) {
                return Err(IggyError::ConsumerGroupPartitionNotOwned(
                    owner.client_id,
                    u32::try_from(self.namespace().partition_id()).unwrap_or(u32::MAX),
                ));
            }
            if result.context.owner.is_none()
                || result.context.owner != self.consumer_group_owner(group_id as u64)
                || self
                    .pending_owner_install
                    .get()
                    .is_some_and(|pending| pending.group_id == group_id as u64)
                || self.consensus.commit_min() < self.owner_install_barrier
            {
                return Err(IggyError::TransientNotAccepted);
            }
        }
        // Only now: a failed read of a history or an owner that was replaced
        // meanwhile says nothing about the ones served now.
        if let Some(error) = result.permanent_read_failure() {
            return Err(error);
        }
        let mut replication = None;
        if let Some(offset) = result
            .last_matching_offset
            .filter(|_| !result.fragments.is_empty())
        {
            if result.context.auto_commit {
                let pending = PendingConsumerOffsetCommit::try_from_polling_consumer(
                    result.context.consumer,
                    offset,
                )?;
                let kind = pending.kind;
                let consumer_id = pending.consumer_id;
                // Admit before changing either progress map, or a rejected
                // read could make the next poll skip its messages.
                replication = self.admit_poll_auto_commit(kind, consumer_id, offset)?;
                self.apply_local_poll_offset(kind, consumer_id, offset);
            }
            if let PollingConsumer::ConsumerGroup(group_id, _) = result.context.consumer {
                if let Some(polls) = self.consumer_group_polls.get(&(group_id as u64)) {
                    polls.store(false, Ordering::Relaxed);
                }
                upsert_offset_max(
                    &self.last_polled_offsets,
                    ConsumerGroupId(group_id),
                    offset,
                    || {
                        ConsumerOffset::new(
                            ConsumerKind::ConsumerGroup,
                            u32::try_from(group_id).unwrap_or(u32::MAX),
                            offset,
                            String::new(),
                        )
                    },
                );
            }
        }
        Ok(PollCompletion {
            context: iggy_binary_protocol::primitives::partition_history::PartitionContext {
                incarnation: self.created_revision(),
                owner_generation: result.context.owner.map_or(0, |owner| owner.generation),
                metadata_op: self.required_metadata_frontier,
            },
            // An empty reply has nothing to decrypt, so it skips the cross-core
            // refcount bump of the owner's encryptor.
            encryptor: if result.fragments.is_empty() {
                None
            } else {
                self.encryptor.clone()
            },
            fragments: result.fragments,
            empty_permit: result.empty_permit,
            current_offset: result.commit_offset,
            replication,
        })
    }

    /// Stage an assigned prepare and release its provisional capacity guard.
    /// The owner releases the poll reply first because replica sends may wait.
    pub(crate) async fn replicate_poll_completion(&mut self, replication: PollReplication) {
        let PollReplication {
            prepare,
            reservation,
        } = replication;
        self.on_replicate(prepare).await;
        drop(reservation);
    }

    /// Invalidate after preflight, before replacing data or progress.
    /// Preserve the identity when preflight leaves served state unchanged.
    /// Queued automatic commits also belong to the old history, even when
    /// their reads have already completed. So does a pinned transfer plan.
    pub(crate) fn invalidate_poll_history(&mut self) {
        self.workerless_offset_files.clear();
        self.poll_history = PollHistoryId::default();
        self.index_fetches.replace_history(self.poll_history);
        self.publish_poll_visibility();
        self.discard_queued_auto_commits();
        self.drop_transfer_plan();
    }

    /// The served history and what commits made visible in it. A change of
    /// either can make a parked poll ready.
    pub fn poll_visibility(&self) -> (PollHistoryId, PollVisibility) {
        (
            self.poll_history,
            PollVisibility {
                offset: (self.offset_space.committed_seeded && !self.peer_log_awaiting_replay())
                    .then(|| self.offset.load(Ordering::Acquire)),
                committed_bytes: self.committed_bytes,
            },
        )
    }

    /// The notifier runs inside partition mutations whenever [`Self::poll_visibility`],
    /// an installed group owner or the serving role can change. It must only
    /// record the change, and it must not re-enter the partition.
    pub fn set_poll_notifier(&mut self, notifier: Option<Rc<dyn Fn()>>) {
        self.poll_notifier = notifier;
    }

    /// While the reserve is short, this partition refuses new messages as a
    /// primary. A backup keeps journalling, because a replica that refuses
    /// prepares stalls the commit of every group that needs its ack.
    pub fn set_free_space_reserve(&mut self, reserve: Option<Arc<crate::FreeSpaceReserve>>) {
        self.release_send_space();
        self.free_space_reserve = reserve;
        self.report_wal_backlog_to_reserve();
    }

    /// The WAL counts what it accepted and has not written as pending bytes
    /// of the reserve. Call after either of the two is installed.
    pub(super) fn report_wal_backlog_to_reserve(&self) {
        if let Some(persistence) = &self.persistence {
            persistence.report_pending_bytes_to(self.free_space_reserve.as_ref());
        }
    }

    /// Whether the reserve leaves room for this send. Its bytes stay pending
    /// until [`Self::release_send_space`], so no other partition of the node
    /// is given the same room while this one awaits.
    ///
    /// A batch the partition already holds passes a short disk: its sender
    /// is owed the outcome, and answering it takes no new space.
    pub(super) fn reserve_send_space(&self, message: &Message<RoutedRequestHeader>) -> bool {
        let Some(reserve) = &self.free_space_reserve else {
            return true;
        };
        self.release_send_space();
        let frame_bytes = Self::prepared_request_size(message) as u64;
        if reserve.admit(frame_bytes) {
            self.admitted_send_bytes.set(frame_bytes);
            return true;
        }
        if matches!(
            self.check_producer_batch(message),
            Ok(ProducerAdmission::Duplicate { .. } | ProducerAdmission::DuplicateInFlight)
        ) {
            return true;
        }
        reserve.count_refusal();
        false
    }

    /// Call once the admitted send is a prepare in the WAL queue, which
    /// counts it from then on, or was refused or queued on the way there.
    pub(super) fn release_send_space(&self) {
        let admitted = self.admitted_send_bytes.take();
        if admitted > 0
            && let Some(reserve) = &self.free_space_reserve
        {
            reserve.release_pending(admitted);
        }
    }

    pub(crate) fn publish_poll_visibility(&self) {
        if let Some(notify) = &self.poll_notifier {
            notify();
        }
    }

    /// A view change, or a view that is not durable yet, can end the role a
    /// parked read was admitted under.
    pub(crate) fn publish_poll_role_change(&self) {
        if !self.consensus.is_normal() || self.consensus.needs_superblock_persist() {
            self.publish_poll_visibility();
        }
    }

    pub(super) fn discard_queued_auto_commits(&self) {
        self.consensus.with_pipeline_mut(|pipeline| {
            pipeline.retain_requests(|request| request.auto_commit().is_none());
        });
    }

    /// Admit an automatic commit without advancing this read's progress.
    /// `Some` carries an assigned prepare. `None` means the request is queued,
    /// merged into one that is, or the durable offset already covers it, all
    /// of which leave the caller free to apply local progress. Errors release
    /// any provisional guard.
    fn admit_poll_auto_commit(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
    ) -> Result<Option<PollReplication>, IggyError> {
        if self.migration_sealing() {
            return Err(IggyError::ClusterOperationActive);
        }
        if !self.auto_commit_admission_ready(kind, consumer_id) {
            return Err(IggyError::TransientNotAccepted);
        }
        self.check_local_poll_key(kind, consumer_id)
            .map_err(|error| self.consumer_offset_capacity_error(error))?;
        // Already durable: the commit this poll would make has happened and
        // replicated, so applying it locally syncs this replica to something
        // the group agreed. Safe wherever the read was served, and checked
        // before the role so a caught-up backup is not refused for a
        // commit nobody needs.
        if !self.consumer_offset_is_blocked(kind, consumer_id, None, true)
            && self
                .durable_consumer_offsets
                .covers(kind, consumer_id, offset)
        {
            return Ok(None);
        }
        let consensus = self.consensus();
        // A replica that cannot originate the prepare cannot record this
        // progress anywhere a peer will ever see. `Ok(None)` would leave
        // `complete_poll` applying the offset to local state alone, so the
        // poll would report progress the group never agreed, and a later
        // read on the primary would hand the same messages out again.
        // Refusing keeps the outcome retriable on a replica that can commit.
        if consensus.is_normal_backup() {
            return Err(IggyError::NotPrimary);
        }
        if !consensus.is_primary()
            || !consensus.is_normal()
            || consensus.is_transferring()
            || self.refuses_prepares()
            || self.handover_drain.is_some()
            || self.open_cut().is_some()
            || self.awaiting_epoch_confirmation()
        {
            return Err(IggyError::TransientNotAccepted);
        }
        // Automatic commits pass the session gate. A consumer committing on
        // every read would otherwise keep queueing prepares ahead of the
        // payment, and could fill the request queue it needs a place in.
        if self.owes_session_retirement() {
            return Err(IggyError::TransientNotAccepted);
        }
        if self.pending_owner_install.get().is_some_and(|pending| {
            kind == ConsumerKind::ConsumerGroup && pending.group_id == u64::from(consumer_id)
        }) || self.pending_history_transition.get().is_some()
        {
            return Err(IggyError::TransientNotAccepted);
        }

        let reservation = self
            .consumer_offset_capacity_for(kind)
            .reserve_provisional(consumer_id, &self.durable_consumer_offsets)
            .map_err(|error| self.consumer_offset_capacity_error(error))?;
        let request = self.build_poll_auto_commit_request(kind, consumer_id, offset)?;
        // Automatic commits bypass the request handler, so check journal
        // capacity here before queueing or assigning an operation.
        if self.persistence.as_ref().is_some_and(|persistence| {
            !persistence.admit_request(Self::prepared_request_size(&request))
        }) {
            return Err(IggyError::TransientNotAccepted);
        }
        let order = self.next_local_request_order()?;
        if !self.reserve_request_floor(&request) {
            return Err(IggyError::TransientNotAccepted);
        }
        if self.local_request_must_queue()
            || self.consumer_offset_is_blocked(kind, consumer_id, Some(offset), true)
        {
            let Err(request) = self.merge_queued_auto_commit(kind, consumer_id, offset, request)
            else {
                return Ok(None);
            };
            let context = AutoCommitRequestContext { reservation };
            self.queue_local_request(
                consensus::RequestEntry::with_auto_commit(request, context),
                order,
            )
            .map_err(|_| {
                self.log.journal().inner.release_drained_floor();
                IggyError::TransientNotAccepted
            })?;
            Ok(None)
        } else {
            if let Err(error) = self.reserve_consumer_offset(kind, consumer_id) {
                self.log.journal().inner.release_drained_floor();
                return Err(self.consumer_offset_capacity_error(error));
            }
            let prepare = self.pipeline_local_request(request, None, Some(order));
            Ok(Some(PollReplication {
                prepare,
                reservation,
            }))
        }
    }

    /// Fold the commit-on-read `request` of the consumer into its commit-on-read
    /// store that still waits in the request queue, raising that store's offset
    /// to `offset`. Returns `request` when there is none to fold into.
    ///
    /// A consumer's stores prepare one at a time, so with offsets that wait for
    /// a flush each queued store would pay a flush of its own, and a consumer
    /// that reads faster than the disk flushes would fill the queue with
    /// stores that the latest one supersedes. Commit-on-read stores apply as a
    /// maximum, so one store of the highest offset commits the same.
    ///
    /// Only the consumer's last queued offset operation takes the fold, and
    /// only a commit-on-read store of the same owner: an explicit store or
    /// delete queued after it must still land between the two. An ack-less
    /// operation of the consumer, which waits outside the request queue in
    /// the same order, prevents it too. So does an offset beyond the stored
    /// messages, which could need a send queued behind the store.
    fn merge_queued_auto_commit(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
        request: Message<RoutedRequestHeader>,
    ) -> Result<(), Message<RoutedRequestHeader>> {
        if self.store_offset_range_error(kind, offset).is_some()
            || self.no_ack.iter().any(|pending| {
                pending.pending.kind == kind && pending.pending.consumer_id == consumer_id
            })
        {
            return Err(request);
        }
        self.consensus.with_pipeline_mut(|pipeline| {
            let Some(mut queued) = pipeline.last_request_mut(|queued| {
                Self::parse_consumer_offset_request(
                    queued.message.header().operation,
                    &queued.message,
                )
                .is_ok_and(|(queued_kind, queued_id, _, _)| {
                    queued_kind == kind && queued_id == consumer_id
                })
            }) else {
                return Err(request);
            };
            let queued_offset = Self::parse_consumer_offset_request(
                queued.message.header().operation,
                &queued.message,
            )
            .ok()
            .and_then(|(_, _, queued_offset, _)| queued_offset);
            let (Some(queued_offset), Some(_)) = (queued_offset, queued.auto_commit()) else {
                return Err(request);
            };
            let (queued_header, header) = (queued.message.header(), request.header());
            if queued_header.operation != Operation::StoreConsumerOffset
                || queued_header.owner_generation != header.owner_generation
                || queued_header.size != header.size
            {
                return Err(request);
            }
            if offset > queued_offset {
                queued.message = request;
            }
            Ok(())
        })
    }

    pub(super) fn next_local_request_order(&self) -> Result<LocalRequestOrder, IggyError> {
        self.local_request_order
            .get()
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .map(LocalRequestOrder)
            .ok_or(IggyError::TransientNotAccepted)
    }

    #[expect(
        clippy::expect_used,
        reason = "`prepare_head` and `prepare_tail` read the front and the back of the same \
                  `prepare_queue`, borrowed for the whole closure, so a head means a tail"
    )]
    pub(crate) fn consumer_offset_is_blocked(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: Option<u64>,
        include_queued: bool,
    ) -> bool {
        // Admission reserves a store's key before its prepare is journaled.
        // This also covers a poll completion awaiting on_replicate.
        if self
            .consumer_offset_capacity_for(kind)
            .has_pending(consumer_id)
            || self
                .pending_consumer_offset_commits
                .values()
                .any(|pending| pending.kind == kind && pending.consumer_id == consumer_id)
            || (include_queued
                && self.no_ack.iter().any(|pending| {
                    pending.pending.kind == kind && pending.pending.consumer_id == consumer_id
                }))
        {
            return true;
        }
        let needs_messages =
            offset.is_some_and(|offset| self.store_offset_range_error(kind, offset).is_some());
        if needs_messages
            && self
                .pending_commit
                .as_ref()
                .is_some_and(PendingCommit::has_sends)
        {
            return true;
        }
        self.consensus.with_pipeline(|pipeline| {
            (include_queued
                && pipeline.pending_requests().any(|entry| {
                    (needs_messages && entry.message.header().operation == Operation::SendMessages)
                        || Self::parse_consumer_offset_request(
                            entry.message.header().operation,
                            &entry.message,
                        )
                        .is_ok_and(|(pending_kind, pending_id, _, _)| {
                            pending_kind == kind && pending_id == consumer_id
                        })
                }))
                || (needs_messages
                    && pipeline.prepare_head().is_some_and(|head| {
                        let tail = pipeline.prepare_tail().expect("pipeline head implies tail");
                        (head.header.op..=tail.header.op).any(|op| {
                            pipeline.message_by_op(op).is_some_and(|entry| {
                                entry.header.operation == Operation::SendMessages
                            })
                        })
                    }))
        })
    }

    /// `on_replicate` journals nothing during a transition, retirement or
    /// shutdown, so a primary must not originate a prepare while this holds.
    pub(super) fn refuses_prepares(&self) -> bool {
        self.transition.is_some()
            || self.io_active.is_retiring()
            || self.maintenance.shutdown.is_some()
    }

    pub(super) fn pipeline_local_request(
        &self,
        message: Message<RoutedRequestHeader>,
        sender: Option<consensus::Sender<Message<ReplyHeader>>>,
        order: Option<LocalRequestOrder>,
    ) -> Message<PrepareHeader> {
        debug_assert!(
            !self.refuses_prepares(),
            "on_replicate would drop a prepare that the pipeline already holds"
        );
        let prepare = consensus::seal_prepare_capacity(
            message.project(&self.consensus),
            self.consensus.retry_capacity(&self.dedup),
        );
        self.consensus.verify_pipeline();
        self.consensus
            .pipeline_message_with_order(PlaneKind::Partitions, &prepare, sender, order);
        if let Some(order) = order {
            self.local_request_order
                .set(self.local_request_order.get().max(order.0.get()));
        }
        prepare
    }

    /// Checks the batch of an idempotent producer right before the request
    /// becomes a prepare and its batch gets offsets. Answers a batch that the
    /// partition does not write, and returns whether the request goes on.
    pub(super) async fn admit_producer_batch(
        &self,
        message: &Message<RoutedRequestHeader>,
        reply: &mut Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> bool {
        let header = message.header();
        let refusal = match self.check_producer_batch(message) {
            Ok(ProducerAdmission::Duplicate { base_offset }) => {
                Self::deliver_reply_or_log(
                    &self.consensus,
                    header,
                    CachedReply::from(self.producer_duplicate_reply(header, base_offset)),
                    reply.take(),
                    "producer duplicate reply send failed",
                )
                .await;
                return false;
            }
            Ok(admission) => match admission.refusal() {
                Some(error) => error,
                None => return true,
            },
            Err(error) => error,
        };
        Self::send_partition_deny_or_log(
            &self.consensus,
            header,
            refusal.as_code(),
            "producer batch refusal reply failed",
            reply.take(),
        )
        .await;
        false
    }

    /// The answer to a batch that the partition committed at `base_offset`.
    /// It is a committed result, which also settles a send the client holds
    /// as uncertain.
    pub(super) fn producer_duplicate_reply(
        &self,
        header: &RoutedRequestHeader,
        base_offset: u64,
    ) -> Message<ReplyHeader> {
        build_reply_from_request(
            &self.consensus,
            header,
            send_confirmation_body(header.group, base_offset),
        )
        .transmute_header(|mut duplicate, output: &mut ReplyHeader| {
            duplicate.reserved[0] = ReplyHeader::COMMITTED_RESULT;
            duplicate.partition_incarnation = header.partition_incarnation;
            *output = duplicate;
        })
    }

    pub(super) fn check_producer_batch(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> Result<ProducerAdmission, IggyError> {
        if message.header().operation != Operation::SendMessages {
            return Ok(ProducerAdmission::Append);
        }
        let batch = message
            .as_slice()
            .get(std::mem::size_of::<RoutedRequestHeader>()..)
            .and_then(|body| stored_header(body).ok())
            .ok_or(IggyError::InvalidCommand)?;
        self.check_producer_header(&batch)
    }

    /// The admission of the batch of a send whose header is `batch`, against
    /// the committed state of its producer and its uncommitted batches.
    pub(super) fn check_producer_header(
        &self,
        batch: &BatchHeader,
    ) -> Result<ProducerAdmission, IggyError> {
        let Some(producer) = batch.producer else {
            return Ok(ProducerAdmission::Append);
        };
        Ok(self
            .in_flight_producer(producer.producer_id())?
            .admit(producer, batch.message_count))
    }

    /// Where the sends that wait in the request queue leave the offsets of
    /// this partition. Each is checked as its promotion checks its producer,
    /// in the order they wait, so one that the partition refuses then takes
    /// no offset.
    #[must_use]
    pub fn send_forecast(&self) -> SendForecast {
        let mut forecast = SendForecast::starting_at(self.mint_frontier());
        self.consensus.with_pipeline(|pipeline| {
            let queued = pipeline
                .pending_requests()
                .filter(|entry| entry.message.header().operation == Operation::SendMessages)
                .filter_map(|entry| stored_header(entry.message.body()).ok());
            for batch in queued {
                let _: Option<ProducerAdmission> = forecast
                    .take(&batch, &self.producers, || self.uncommitted_batches())
                    .ok();
            }
        });
        forecast
    }

    /// Fold in the send of `header` and `batch`, a send of the node's upload
    /// path that reaches the partition after the sends of `forecast`, and
    /// return the admission that the producer check of its promotion gives
    /// it, see [`Self::answer_to_producer_check`].
    ///
    /// # Errors
    /// [`IggyError::TransientNotAccepted`] for a send whose client gets no
    /// slot of retry protection once the sends of `forecast` took theirs, as
    /// admission refuses it, and for a batch of an epoch older than one that
    /// only the staged sends of `forecast` carry. The error that the producer
    /// check refuses the send with while this replica cannot read an
    /// uncommitted prepare.
    pub fn forecast_send(
        &self,
        forecast: &mut SendForecast,
        header: &RoutedRequestHeader,
        batch: &BatchHeader,
    ) -> Result<ProducerAdmission, IggyError> {
        if !forecast
            .retry_slots(|| self.consensus.retry_slots(&self.dedup))
            .admit(&self.dedup, header.client)
        {
            return Err(IggyError::TransientNotAccepted);
        }
        forecast.take_staged(batch, &self.producers, || self.uncommitted_batches())
    }

    /// The committed state of `producer_id` with its uncommitted batches
    /// folded in, in op order.
    fn in_flight_producer(&self, producer_id: u64) -> Result<InFlightProducer, IggyError> {
        let mut in_flight = self.producers.in_flight(producer_id);
        for batch in self.uncommitted_producer_batches() {
            let batch = batch?;
            if batch.producer.producer_id() == producer_id {
                in_flight.record(&batch);
            }
        }
        Ok(in_flight)
    }

    /// The batches of idempotent producers in the uncommitted prepares, read
    /// once and grouped by producer, so a forecast over many producers
    /// decodes each prepare once.
    fn uncommitted_batches(&self) -> Result<UncommittedBatches, IggyError> {
        let mut by_producer = UncommittedBatches::new();
        for batch in self.uncommitted_producer_batches() {
            let batch = batch?;
            by_producer
                .entry(batch.producer.producer_id())
                .or_default()
                .push(batch);
        }
        Ok(by_producer)
    }

    /// The batches of idempotent producers in the uncommitted prepares, in op
    /// order, each read where the journal holds it. A prepare this replica
    /// cannot read leaves the answer unknown, so the sender is told to retry.
    fn uncommitted_producer_batches(
        &self,
    ) -> impl Iterator<Item = Result<StampedBatch, IggyError>> + '_ {
        let journal = &self.log.journal().inner;
        (self.consensus.commit_min().saturating_add(1)
            ..=self.consensus.sequencer().current_sequence())
            .filter_map(move |op| match journal.held_send(op) {
                Some(HeldSend::Batch(batch)) => batch.producer.map(|producer| {
                    Ok(StampedBatch {
                        producer,
                        message_count: batch.message_count,
                        base_offset: batch.base_offset,
                        timestamp: batch.base_timestamp,
                    })
                }),
                Some(HeldSend::Other) => None,
                Some(HeldSend::Unreadable) | None => Some(Err(IggyError::TransientNotAccepted)),
            })
    }

    pub(super) fn local_pipeline_full(&self) -> bool {
        if self.consensus.pipeline_is_full() {
            return true;
        }
        if !(self.keeps_long_term_log()
            || self.peer_log().is_some()
            || self.linked
            || self.runtime_options.geo_link_origin)
        {
            return false;
        }
        let depth = self.consensus.with_pipeline(Pipeline::prepare_queue_max);
        depth > 1 && self.consensus.pipeline_len() + 1 == depth
    }

    pub(crate) fn local_request_must_queue(&self) -> bool {
        self.local_pipeline_full()
            || self
                .consensus
                .with_pipeline(|pipeline| !pipeline.request_queue_is_empty())
            || !self.no_ack.is_empty()
    }

    pub(super) fn queue_local_request(
        &self,
        mut request: consensus::RequestEntry,
        order: LocalRequestOrder,
    ) -> Result<(), consensus::RequestEntry> {
        request.local_order = Some(order);
        self.consensus.push_queued_request(request)?;
        self.local_request_order.set(order.0.get());
        self.notify_io();
        Ok(())
    }

    pub(super) fn auto_commit_admission_ready(&self, kind: ConsumerKind, consumer_id: u32) -> bool {
        self.observed_view == self.consensus.view()
            && !self.offset_reservations_need_resync.get()
            && (!self.consumer_offset_capacity_for(kind).is_uncertain()
                || self.durable_consumer_offsets.contains(kind, consumer_id))
    }

    pub(super) fn check_local_poll_key(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
    ) -> Result<(), ConsumerOffsetCapacityError> {
        if self.offset_key_exists(kind, consumer_id) {
            return Ok(());
        }
        let capacity = self.consumer_offset_capacity_for(kind);
        let count = self.consumer_offset_map_count(kind);
        if count >= capacity.limit() {
            self.reclaim_phantom_offsets(kind, count);
        }
        capacity.admit_local_map_key(
            self.consumer_offset_map_count(kind),
            self.durable_consumer_offsets.count(kind) >= capacity.limit(),
        )
    }

    /// Advance automatic progress without letting a slower read move it back.
    /// Explicit offset stores retain their separate semantics and may rewind.
    pub(super) fn apply_local_poll_offset(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
    ) {
        let existed = self.offset_key_exists(kind, consumer_id);
        let create = || {
            ConsumerOffset::new(
                kind,
                consumer_id,
                offset,
                self.persisted_offset_path(kind, consumer_id)
                    .unwrap_or_default(),
            )
        };
        match kind {
            ConsumerKind::Consumer => {
                upsert_offset_max(&self.consumer_offsets, consumer_id as usize, offset, create);
            }
            ConsumerKind::ConsumerGroup => upsert_offset_max(
                &self.consumer_group_offsets,
                ConsumerGroupId(consumer_id as usize),
                offset,
                create,
            ),
            // Never polled, so it has no local progress.
            ConsumerKind::ExternalGroup => {}
        }
        if !existed {
            self.consumer_offset_capacity_for(kind)
                .note_local_key_change();
        }
    }

    pub(super) fn consumer_offset_capacity_error(
        &self,
        error: ConsumerOffsetCapacityError,
    ) -> IggyError {
        if error.first_in_episode {
            warn!(target: "partitions::iggy_partition", namespace_raw = self.namespace().inner(), kind = ?error.kind,
                occupied = error.occupied, limit = error.limit, uncertain = error.uncertain,
                "consumer offset admission refused");
        }
        error.into()
    }

    pub(crate) fn build_poll_auto_commit_request(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
    ) -> Result<Message<RoutedRequestHeader>, IggyError> {
        let namespace = self.namespace();
        let request = StoreConsumerOffsetRequest {
            consumer: WireConsumer {
                kind: kind.as_code(),
                id: WireIdentifier::Numeric(consumer_id),
            },
            stream_id: WireIdentifier::Numeric(
                u32::try_from(namespace.stream_id())
                    .map_err(|_| IggyError::InvalidConfiguration)?,
            ),
            topic_id: WireIdentifier::Numeric(
                u32::try_from(namespace.topic_id()).map_err(|_| IggyError::InvalidConfiguration)?,
            ),
            partition_id: Some(
                u32::try_from(namespace.partition_id())
                    .map_err(|_| IggyError::InvalidConfiguration)?,
            ),
            offset,
            ack: AckLevel::Quorum,
        };
        let body = request.to_bytes();
        let header_size = std::mem::size_of::<RoutedRequestHeader>();
        let total_size = header_size + body.len();
        let size = u32::try_from(total_size).map_err(|_| IggyError::InvalidConfiguration)?;
        // Reserve the owner trailer without exposing it to request decoders before projection.
        let mut message = Message::<RoutedRequestHeader>::new(
            total_size + iggy_binary_protocol::requests::consumer_offsets::PREPARED_OFFSET_OVERHEAD,
        );
        message.as_mut_slice()[header_size..total_size].copy_from_slice(&body);
        Ok(
            message.transmute_header(|_, header: &mut RoutedRequestHeader| {
                *header = RoutedRequestHeader {
                    command: Command::Request,
                    operation: Operation::StoreConsumerOffset,
                    size,
                    client: AUTO_COMMIT_CLIENT_ID,
                    session: 1,
                    request: 1,
                    group: namespace.inner(),
                    partition_incarnation: self.created_revision(),
                    owner_generation: if kind == ConsumerKind::ConsumerGroup {
                        self.consumer_group_owner(u64::from(consumer_id))
                            .map_or(0, |owner| owner.generation)
                    } else {
                        0
                    },
                    ..Default::default()
                };
            }),
        )
    }
}
