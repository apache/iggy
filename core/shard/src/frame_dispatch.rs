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
    IggyShard, MAX_GATED_METADATA_FRAME_BYTES, MetadataSubmit, ParkOutcome, ParkProvenance,
    ParkedFrame, PendingSegmentDelete, RedispatchedFrame, RestorableMetadataStm,
    claims_metadata_group, control_suffix_body_verified, parked_footprint,
    prove_partition_view_log_again,
};

use crate::sender_binding;
use crate::shards_table::ShardsTable;
use consensus::{Consensus, MetadataHandle};
use iggy_binary_protocol::primitives::partition_status::decode_status_entries;
use iggy_binary_protocol::{
    Command, ForwardLogoutHeader, ForwardLogoutResultHeader, ForwardRegisterHeader,
    ForwardRegisterResultHeader, PrepareHeader, PrepareOkHeader, PrimaryRebalanceHeader,
    RoutedRequestHeader, SegmentDeleteHeader, SegmentDeleteKind, WireDecode,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use partitions::state_transfer::TransferPeer;
use server_common::sharding::IggyNamespace;
use server_common::{Message, MessageBag};

/// Local message processing — these methods handle messages that have been
/// routed to this shard via the message pump.
impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Dispatch an incoming network message to the appropriate consensus plane.
    ///
    /// Routes requests, replication messages, and acks to either the metadata
    /// plane or the partitions plane based on `PlaneIdentity::is_applicable`.
    ///
    /// Takes the bag `IggyShard::dispatch` classified, so the frame is parsed
    /// once per hop rather than once for routing and again for dispatch. The
    /// frame passed no sender binding, so its member index is checked here.
    pub async fn on_message(&self, message: MessageBag)
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        if self.partition_frame_source_is_member(&message) {
            self.dispatch_message(message, None).await;
        }
    }

    /// Remove and classify one staged frame for the pump's ranked redispatch
    /// arm. The queue borrow ends before dispatch awaits, so simulator
    /// materialisation can append off-pump without colliding with a suspended
    /// `RefCell` guard.
    pub(super) fn pop_redispatched_frame(&self) -> Option<RedispatchedFrame> {
        loop {
            let ParkedFrame {
                origin,
                epoch,
                passes,
                message,
                reply,
                attachment,
            } = self.redispatch_queue.borrow_mut().pop_front()?;
            let provenance = ParkProvenance {
                origin,
                epoch,
                passes,
            };
            // Parked frames are stored generic (the buffer holds every variant
            // in one Vec), so re-entering the pump costs one classify. That is
            // the rare path - a post-`CreateTopic` convergence window, not the
            // per-message steady state the bag handoff exists for.
            match MessageBag::try_from(message) {
                Ok(message) => {
                    return Some(RedispatchedFrame {
                        message,
                        provenance,
                        reply,
                        attachment,
                    });
                }
                Err(error) => {
                    // The frame classified once already, on the way in, so this
                    // is unreachable short of memory corruption. The consumed
                    // bytes can no longer produce a client deny, but the drop
                    // still needs the same operator-visible record as any other
                    // parked frame retired unserved.
                    self.metrics.record_frame_drop(
                        crate::metrics::frame_drop_variant::PARTITION,
                        crate::metrics::frame_drop_reason::PARK_DROPPED,
                    );
                    tracing::error!(
                        target: "shard",
                        shard = self.id,
                        %error,
                        "re-dispatched partition frame no longer classifies; dropping it"
                    );
                }
            }
        }
    }

    /// Keeps a frame that appends to the metadata journal off the plane while
    /// a WAL trim of a checkpoint job is pending. Returns the frame when the
    /// plane can take it now.
    ///
    /// The appends wait for the metadata journal gate: a live prepare in
    /// `on_replicate`, a repaired one in `on_repair_prepare`. The job holds
    /// that gate while it rewrites the WAL. A wait on the pump would stop the
    /// ticks of every partition group of this shard for that long, and their
    /// heartbeats with them. The pump hands a kept frame back once the trim
    /// ended, see [`Self::pop_gated_metadata_frame`], so the plane takes it as
    /// a frame that arrived late. A frame that arrives behind kept ones is
    /// kept too, which preserves their order.
    fn defer_gated_metadata_frame(&self, message: MessageBag) -> Option<MessageBag> {
        if !(self.metadata_frames_wait_for_trim() && self.appends_to_metadata_journal(&message)) {
            return Some(message);
        }
        let mut gated = self.gated_metadata_frames.borrow_mut();
        let cost = parked_footprint(message.size() as usize);
        if gated.bytes.saturating_add(cost) > MAX_GATED_METADATA_FRAME_BYTES {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::CONSENSUS,
                crate::metrics::frame_drop_reason::PARK_OVERFLOW,
            );
            tracing::warn!(
                target: "shard",
                shard = self.id,
                gated_bytes = gated.bytes,
                "metadata frames that wait for the end of a WAL trim are at capacity; dropping one"
            );
            return None;
        }
        gated.bytes += cost;
        gated.frames.push_back(message);
        None
    }

    /// Whether `message` appends to the metadata journal, or must stay behind
    /// the frames that do: a live prepare, a repaired prepare, and the
    /// terminator of a repair stream, which walks what its prepares appended.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants, and only a prepare, a repaired prepare and a repair \
                  range reply append to the journal or must stay behind the frames that do"
    )]
    fn appends_to_metadata_journal(&self, message: &MessageBag) -> bool {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return false;
        };
        match message {
            MessageBag::Prepare(prepare) => prepare.header().operation.is_metadata_plane(),
            MessageBag::RepairPrepare(repair) => {
                claims_metadata_group(consensus.group(), &repair.header().0)
            }
            MessageBag::RepairRangeReply(reply) => consensus.group() == reply.header().group,
            _ => false,
        }
    }

    /// True while a frame that appends to the metadata journal must wait: a
    /// WAL trim is pending, or kept frames go to the journal first.
    pub(super) fn metadata_frames_wait_for_trim(&self) -> bool {
        !self.gated_metadata_frames.borrow().frames.is_empty()
            || self.plane.metadata().checkpoint_trim_pending()
    }

    /// The oldest kept metadata frame, once no WAL trim is pending. The pump
    /// asks on each pass, and no frame has to arrive for that: its tick ends
    /// the wait at the latest. A live prepare reaches the gate acquire in
    /// `on_replicate` with no await after this test. A repaired prepare that
    /// writes the superblock first tests again after the write.
    pub(crate) fn pop_gated_metadata_frame(&self) -> Option<MessageBag> {
        if self.plane.metadata().checkpoint_trim_pending() {
            return None;
        }
        let mut gated = self.gated_metadata_frames.borrow_mut();
        let frame = gated.frames.pop_front()?;
        gated.bytes = gated
            .bytes
            .saturating_sub(parked_footprint(frame.size() as usize));
        Some(frame)
    }

    /// Deliver one staged frame, through the admission path it arrived on.
    pub(crate) async fn dispatch_redispatched_frame(&self, frame: RedispatchedFrame)
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let RedispatchedFrame {
            message,
            provenance,
            reply,
            attachment,
        } = frame;
        match (reply, message) {
            (Some(reply), MessageBag::Request(request)) => {
                self.dispatch_partition_submit(request, reply, Some(provenance), attachment)
                    .await;
            }
            (Some(_), _) => {
                // Only a client request parks with a waiter attached, so this is
                // unreachable short of a classify that disagrees with the one
                // the frame passed on the way in. Dropping the sender wakes the
                // awaiting shard, which maps the receive error to silence.
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    "staged partition frame carries a reply channel but is not a client request; \
                     dropping it"
                );
            }
            (None, message) => {
                if provenance.origin.map_or_else(
                    || self.partition_frame_source_is_member(&message),
                    |origin| {
                        self.bind_replica_frame(&message, origin)
                            == Some(sender_binding::Delivery::Group)
                    },
                ) {
                    self.dispatch_message(message, Some(provenance)).await;
                }
            }
        }
    }

    /// Test-only delivery of one staged frame. Production obtains frames through
    /// the router's ranked select arm, which also processes loopback after each
    /// one. This hook exists for the reconciler's defence-in-depth interleaving.
    #[cfg(feature = "simulator")]
    pub async fn dispatch_one_redispatched_frame_for_test(&self) -> bool
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let Some(frame) = self.pop_redispatched_frame() else {
            return false;
        };
        self.dispatch_redispatched_frame(frame).await;
        true
    }

    /// Retire staged frames the pump is no longer going to deliver, on its way
    /// out. Client requests get a transient deny; the rest are counted as drops,
    /// which is the only record a replicated frame leaves.
    pub(super) fn retire_redispatched_frames(&self) {
        let staged: Vec<ParkedFrame> = self.redispatch_queue.borrow_mut().drain(..).collect();
        if staged.is_empty() {
            return;
        }
        let (answered, dropped) = self.retire_parked_frames(staged);
        tracing::debug!(
            target: "shard",
            shard = self.id,
            answered,
            dropped,
            "retiring re-dispatched partition frames the pump will not deliver"
        );
    }

    /// [`Self::on_message`] carrying the park provenance of a frame the pump is
    /// re-delivering, so a second park keeps the stamp and age the first one
    /// derived instead of deriving them again against newer committed state.
    ///
    /// A frame that appends to the metadata journal waits here while a WAL
    /// trim is pending, see [`Self::defer_gated_metadata_frame`].
    pub(super) async fn dispatch_message(
        &self,
        message: MessageBag,
        provenance: Option<ParkProvenance>,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        if let Some(message) = self.defer_gated_metadata_frame(message) {
            self.deliver_message(message, provenance).await;
        }
    }

    /// Hands a frame to the plane that it belongs to.
    pub(crate) async fn deliver_message(
        &self,
        message: MessageBag,
        provenance: Option<ParkProvenance>,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        self.fence_rebalance_authority(&message);
        match message {
            // Readiness requires the authenticated link captured at replica ingress.
            MessageBag::ActivationReadiness(_) => {}
            MessageBag::PrimaryRebalance(message) => self.deliver_primary_rebalance(message).await,
            MessageBag::Request(request) => self.deliver_request(request, provenance).await,
            MessageBag::Prepare(prepare) => self.deliver_prepare(prepare, provenance).await,
            MessageBag::PrepareOk(prepare_ok) => self.deliver_prepare_ok(prepare_ok).await,
            MessageBag::StartViewChange(msg) => self.on_start_view_change(msg).await,
            MessageBag::DoViewChange(msg) => self.on_do_view_change(msg).await,
            MessageBag::StartView(msg) => self.on_start_view(msg).await,
            MessageBag::Commit(ref msg) => self.on_commit(msg).await,
            MessageBag::CommitReply(ref msg) => self.on_commit_reply(msg),
            MessageBag::PrepareProgress(ref msg) => self.on_prepare_progress(msg).await,
            MessageBag::RequestStartView(ref msg) => self.on_request_start_view(msg).await,
            MessageBag::RequestPrepares(ref msg) => self.on_request_prepares(msg).await,
            MessageBag::RepairPrepare(msg) => self.on_repair_prepare(msg).await,
            MessageBag::RepairRangeReply(ref msg) => self.on_repair_range_reply(msg).await,
            MessageBag::RequestStateTransfer(ref msg) => {
                self.on_request_state_transfer(msg, TransferPeer::Member(msg.header().replica))
                    .await;
            }
            MessageBag::StateTransferTarget(ref msg) => {
                self.on_state_transfer_target(msg).await;
            }
            MessageBag::RequestStateChunk(ref msg) => {
                self.on_request_state_chunk(msg, TransferPeer::Member(msg.header().replica))
                    .await;
            }
            MessageBag::StateChunk(ref msg) => self.on_state_chunk(msg).await,
            // A forwarded proposal must leave the pump because its commit is
            // driven by this same pump. The metadata-submit handler spawns it.
            MessageBag::ForwardRegister(ref msg) => self.on_forward_register(msg),
            MessageBag::ForwardRegisterResult(ref msg) => {
                self.on_forward_register_result(*msg.header());
            }
            MessageBag::ConsumerSessionHeartbeat(msg) => {
                if control_suffix_body_verified(&msg, msg.header().checksum_body).is_some() {
                    self.host
                        .on_metadata_submit(MetadataSubmit::ConsumerSessionHeartbeat(msg));
                }
            }
            MessageBag::SegmentDelete(message) => self.on_segment_delete(message),
            MessageBag::ForwardLogout(ref msg) => self.on_forward_logout(*msg.header()),
            MessageBag::ForwardLogoutResult(ref msg) => {
                self.on_forward_logout_result(*msg.header());
            }
            MessageBag::ForwardCompletion(msg) => {
                if control_suffix_body_verified(&msg, msg.header().checksum_body).is_some() {
                    self.host
                        .on_metadata_submit(MetadataSubmit::ForwardedCompletion(msg));
                }
            }
        }
    }

    async fn deliver_primary_rebalance(&self, message: Message<PrimaryRebalanceHeader>)
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let Some(statuses) = control_suffix_body_verified(&message, message.header().checksum_body)
            .and_then(|body| decode_status_entries(body).ok())
        else {
            return;
        };
        self.on_primary_rebalance(*message.header(), statuses).await;
    }

    async fn deliver_request(
        &self,
        request: Message<RoutedRequestHeader>,
        provenance: Option<ParkProvenance>,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        // One header read for the pair; `header()` casts on every call.
        let routing = {
            let header = request.header();
            (header.operation, header.group)
        };
        // Ahead of the park and the incarnation fence, which both read
        // the frame as a partition request.
        if !routing.0.is_plane_routable() {
            self.deny_unroutable_request(request.header()).await;
            return;
        }
        match self.park_if_unmaterialised(
            request, routing.0, routing.1, provenance, &mut None, &mut None,
        ) {
            // The incarnation fence runs only here, on client traffic.
            // A backup denying what the primary admitted would diverge
            // the replicas, so replicated frames are never fenced.
            ParkOutcome::Deliver(request)
                if !self.serves_committed_incarnation(routing.0, routing.1) =>
            {
                self.deny_partition_request_transient(request.header())
                    .await;
            }
            ParkOutcome::Deliver(request) => self.on_request(request).await,
            // Deny instead of forwarding into the partition plane's
            // tombstone guard: that guard drops the frame without a
            // reply, and the transports decode replies in lockstep,
            // so silence wedges the connection until the SDK's
            // response read-timeout.
            ParkOutcome::Tombstoned(request) | ParkOutcome::Overflow(request) => {
                self.deny_partition_request_transient(request.header())
                    .await;
            }
            ParkOutcome::Parked => {}
        }
    }

    async fn deliver_prepare(
        &self,
        prepare: Message<PrepareHeader>,
        provenance: Option<ParkProvenance>,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let routing = {
            let header = prepare.header();
            (header.operation, header.group, header.op)
        };
        if !routing.0.is_plane_routable() {
            self.drop_unroutable_replicated(Command::Prepare, routing.0, routing.1, routing.2);
            return;
        }
        // A tombstoned prepare still flows to the plane: replicated
        // traffic has no client awaiting a reply on this node, and
        // the plane's own tombstone guard drops it.
        match self.park_if_unmaterialised(
            prepare, routing.0, routing.1, provenance, &mut None, &mut None,
        ) {
            ParkOutcome::Deliver(prepare) | ParkOutcome::Tombstoned(prepare) => {
                self.on_replicate(prepare).await;
                // A follower learns the cluster commit point from the
                // commit_max piggybacked on each prepare; the Commit
                // heartbeat carries commit_min and stops advancing
                // commit_max once the piggyback has raced ahead, so
                // on_commit alone never drains a follower's journal. Drive
                // it here off the prepare, as the metadata plane does inside
                // its own on_replicate.
                if routing.0.is_partition() {
                    let planes = self.plane.inner();
                    let config = planes.1.0.config();
                    let namespace = IggyNamespace::from_raw(routing.1);
                    // Same transfer gate as the view-change walks: a
                    // walk during a transfer can advance commit_min
                    // past the incoming frontier and trip the
                    // install's StaleTransfer refusal after the full
                    // pull. This is the highest-frequency walk (one
                    // per replicated prepare), so it needs the gate
                    // most.
                    if let Some(partition) = planes.1.0.get_mut_by_ns(&namespace)
                        && partition.consensus().is_follower()
                        && !partition.consensus().is_transferring()
                    {
                        // A retransmit can fill the op that the view-log
                        // proof waits on. Nothing else runs that proof
                        // again before journal repair reaches the
                        // partition.
                        if partition.consensus().view_log_repair_op() == Some(routing.2)
                            && partition.log.journal().inner.holds_op(routing.2)
                        {
                            prove_partition_view_log_again(self.id, partition).await;
                        }
                        partition.commit_journal(config).await;
                    }
                }
            }
            // Shed under a full park buffer, or parked. Either way there
            // is no client awaiting a reply on this node; the primary's
            // retransmit redelivers.
            ParkOutcome::Overflow(_) | ParkOutcome::Parked => {}
        }
    }

    async fn deliver_prepare_ok(&self, prepare_ok: Message<PrepareOkHeader>)
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let routing = {
            let header = prepare_ok.header();
            (header.operation, header.group, header.op)
        };
        if !routing.0.is_plane_routable() {
            self.drop_unroutable_replicated(Command::PrepareOk, routing.0, routing.1, routing.2);
            return;
        }
        self.on_ack(prepare_ok).await;
    }

    fn on_forward_register(&self, message: &Message<ForwardRegisterHeader>) {
        let header = message.header();
        let Some(body) = control_suffix_body_verified(message, header.checksum_body) else {
            return;
        };
        let Ok(registration) =
            iggy_binary_protocol::requests::users::login_register::RegisterRequest::decode_from(
                body,
            )
        else {
            return;
        };
        debug_assert_eq!(
            self.id, 0,
            "ForwardRegister routes to the metadata consensus owner"
        );
        self.host
            .on_metadata_submit(MetadataSubmit::ForwardedRegister {
                vsr_client_id: header.client,
                user_id: header.user_id,
                registration,
                nonce: header.nonce,
                origin_replica: header.replica,
            });
    }

    fn on_forward_register_result(&self, header: ForwardRegisterResultHeader) {
        let waiter = self
            .register_forwards
            .borrow_mut()
            .remove(&(header.nonce, header.client));
        if let Some(waiter) = waiter {
            // The only send on this channel of one slot: an error means that
            // the login stopped waiting.
            let _: Option<()> = waiter.try_send(header).ok();
        } else {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                nonce = header.nonce,
                client = header.client,
                "dropping forward-register result with no parked login"
            );
        }
    }

    fn on_segment_delete(&self, message: Message<SegmentDeleteHeader>) {
        let header = *message.header();
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return;
        };
        if header.cluster != consensus.cluster() {
            return;
        }
        if header.kind == SegmentDeleteKind::Query {
            self.host
                .on_metadata_submit(MetadataSubmit::ForwardedSegmentDelete(message));
            return;
        }
        let mut pending = self.segment_delete_forwards.borrow_mut();
        let Some(entry) = pending.get(&header.nonce) else {
            return;
        };
        if header.replica != entry.target
            || header.namespace != entry.query.namespace
            || header.created_revision != entry.query.created_revision
            || header.minimum_metadata_op != entry.query.minimum_metadata_op
            || header.segments_count != entry.query.segments_count
            || header.view != entry.query.view
        {
            return;
        }
        // The only send on this channel of one slot, since the entry goes with
        // it: an error means that the request stopped waiting.
        let _: Option<()> = entry.reply.try_send(header).ok();
        let _: Option<PendingSegmentDelete> = pending.remove(&header.nonce);
    }

    fn on_forward_logout(&self, header: ForwardLogoutHeader) {
        debug_assert_eq!(
            self.id, 0,
            "ForwardLogout routes to the metadata consensus owner"
        );
        self.host
            .on_metadata_submit(MetadataSubmit::ForwardedLogout {
                vsr_client_id: header.client,
                session: header.session,
                request: header.request,
                nonce: header.nonce,
                origin_replica: header.replica,
            });
    }

    fn on_forward_logout_result(&self, header: ForwardLogoutResultHeader) {
        let waiter = self
            .logout_forwards
            .borrow_mut()
            .remove(&(header.nonce, header.client));
        if let Some(waiter) = waiter {
            // The only send on this channel of one slot: an error means that
            // the logout stopped waiting.
            let _: Option<()> = waiter.try_send(header).ok();
        } else {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                nonce = header.nonce,
                client = header.client,
                "dropping forward-logout result with no parked request"
            );
        }
    }
}
