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
    IggyShard, LifecycleFrame, MAX_PARKED_BYTES, MAX_PARKED_BYTES_PER_NAMESPACE, MAX_PARKED_PASSES,
    MAX_PARKED_PER_NAMESPACE, ParkOutcome, ParkProvenance, ParkedFrame, RestorableMetadataStm,
    Sender, ShardFrame, parked_footprint,
};

use crate::geo_commits::CommitAnswer;
use crate::poll::ConsumerAttachment;
use crate::send_routes::SendRoute;
use crate::shards_table::ShardsTable;
use consensus::{MetadataHandle, PartitionsHandle, build_deny_reply_from_request_header};
use iggy_binary_protocol::{Command, GenericHeader, Operation, PrepareHeader, RoutedRequestHeader};

use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use server_common::Message;
use server_common::sharding::IggyNamespace;

impl ParkedFrame {
    pub(super) fn footprint(&self) -> usize {
        parked_footprint(self.message.as_slice().len())
    }

    /// No client on this node: nothing to answer, nothing recovers it.
    fn is_replicated(&self) -> bool {
        self.message.header().command != Command::Request
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Does the partition materialised under `namespace_raw` belong to the
    /// incarnation the committed metadata denotes?
    ///
    /// A delete + recreate of the same stream / topic / partition tuple recycles
    /// the freed slab keys, so the namespace is byte-identical across
    /// incarnations and presence proves nothing: a request admitted against the
    /// prior incarnation is journaled and acked, then erased when the reconciler
    /// tears that incarnation down. `created_revision` is the sole
    /// discriminator - the committed value must equal the epoch this shard
    /// stored on the routing row when it materialised the partition.
    ///
    /// Either side missing is a failed proof, not a pass: the row may lag the
    /// plane or vanish entirely, but it never runs ahead, so an unverifiable
    /// pairing means the reconciler has yet to converge. Non-partition
    /// operations address no incarnation and always pass.
    #[must_use]
    pub fn serves_committed_incarnation(&self, operation: Operation, namespace_raw: u64) -> bool
    where
        M: StreamsFrontend,
        T: ShardsTable,
    {
        if !operation.is_partition() {
            return true;
        }
        let namespace = IggyNamespace::from_raw(namespace_raw);
        let committed = self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace);
        let row = self.shards_table.epoch_for(namespace);
        if committed.is_some() && committed == row {
            return true;
        }
        tracing::debug!(
            target: "shard",
            shard = self.id,
            namespace_raw,
            operation = ?operation,
            committed_revision = ?committed,
            row_epoch = ?row,
            "denying partition request against an unverified incarnation"
        );
        false
    }

    /// Discard every frame parked under a namespace this shard can never serve:
    /// gone from committed metadata, mid-teardown, or not hashing here. Client
    /// requests get a transient deny, not silence; transports decode replies in
    /// lockstep, so silence wedges the connection until the SDK read-timeout.
    ///
    /// The one retirement path a prepare still travels. It is retained
    /// everywhere else (see `ParkedFrame::passes`); here the namespace itself
    /// is unreachable, so holding it buys nothing.
    ///
    /// Also ends the holds of the namespace, unless its partition is due
    /// here, as after the removal of an older incarnation (see
    /// `release_settled_reads`).
    pub fn discard_parked_partition_frames(&self, namespace: IggyNamespace)
    where
        B: 'static,
        M: StreamsFrontend,
        T: ShardsTable,
    {
        self.release_settled_reads(namespace);
        // Bound the borrow to this statement: the guard in an `if let`
        // scrutinee otherwise lives to the end of the then-block, holding a
        // shard-global map locked across the outbound sends below.
        let parked = self.take_parked_partition_frames(namespace);
        if let Some(frames) = parked
            && !frames.is_empty()
        {
            let (answered, dropped) = self.retire_parked_frames(frames);
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                answered,
                dropped,
                "discarding parked partition frames for an unreachable namespace"
            );
        }
    }

    /// Remove a namespace's entry, debiting [`Self::parked_partition_bytes`].
    /// Single place an entry leaves the map, so the two cannot drift out of step
    /// with each other.
    fn take_parked_partition_frames(&self, namespace: IggyNamespace) -> Option<Vec<ParkedFrame>> {
        let (entry, converged) = {
            let mut pending = self.pending_partition_frames.borrow_mut();
            let entry = pending.remove(&namespace)?;
            let converged = pending.is_empty();
            (entry, converged)
        };
        self.parked_partition_bytes.set(
            self.parked_partition_bytes
                .get()
                .saturating_sub(entry.bytes),
        );
        if converged {
            // Episode over: the next entryless shed is a new one and warns.
            self.shard_park_shedding.set(false);
        }
        Some(entry.frames)
    }

    /// Answer client requests, destroy the rest, report `(answered, dropped)`.
    /// A destroyed frame has nobody to reply to, so
    /// `frame_drops_total{variant=partition,reason=park_dropped}` is the only
    /// record it existed.
    pub(super) fn retire_parked_frames(&self, frames: Vec<ParkedFrame>) -> (usize, usize) {
        let mut answered = 0;
        let mut dropped = 0;
        for frame in frames {
            if self.retire_parked_frame(frame) {
                answered += 1;
            } else {
                dropped += 1;
            }
        }
        (answered, dropped)
    }

    /// Answer one parked request or count one replicated frame as destroyed.
    /// Returns `true` only when a client deny reached the pump.
    fn retire_parked_frame(&self, frame: ParkedFrame) -> bool {
        if self.deny_parked_client_request(frame) {
            return true;
        }
        self.metrics.record_frame_drop(
            crate::metrics::frame_drop_variant::PARTITION,
            crate::metrics::frame_drop_reason::PARK_DROPPED,
        );
        false
    }

    /// Namespaces currently holding parked frames. The reconciler pairs this
    /// against committed metadata to find the ones that will never materialise,
    /// which no `ConfirmRemove` / `RemoveRouted` can reach: a namespace that was
    /// never built is in neither `IggyPartitions` nor the routing table, so
    /// nothing else names it.
    #[must_use]
    pub fn parked_namespaces(&self) -> Vec<IggyNamespace> {
        self.pending_partition_frames
            .borrow()
            .keys()
            .copied()
            .collect()
    }

    /// Hand the frames parked for `namespace` back to the pump, in park order,
    /// now that its partition exists at `epoch`.
    ///
    /// A frame stamped with a DIFFERENT incarnation never makes it back: the
    /// namespace is byte-identical across incarnations, so serving it would land
    /// a dead topic's write inside the topic that recycled its keys, and the
    /// downstream fence cannot see it -- that compares the committed revision
    /// against the routing row, both of which now describe THIS incarnation.
    ///
    /// An UNSTAMPED frame (`epoch: None`) is served. `None` means this node's
    /// metadata held no committed partition for the namespace when the frame
    /// arrived, which on a metadata-lagging backup is the ordinary case the park
    /// buffer exists to absorb -- the partition primary materialises and
    /// replicates as soon as its own metadata commits, well before a lagging
    /// backup applies the same commit. Treating that as "prior incarnation"
    /// destroys live traffic: a replicated prepare has no client to answer, so
    /// it would be dropped and the backup left gap-stopped until
    /// `tick_partitions`' level-triggered driver notices and repairs it.
    /// The residual is unchanged from before the stamp existed -- a frame parked
    /// while the namespace was absent, then recreated under a new incarnation,
    /// is served against the replacement -- and closing it needs a wire-level
    /// discriminator (see the `TODO(krishna)` in
    /// `partition_reconciler`'s module docs), not a `None`-means-stale rule.
    ///
    /// Staged onto [`Self::redispatch_queue`] rather than sent: the shard's own
    /// inbox can already hold a LATER op of this partition, and the plane's
    /// backup gap check drops anything that is not `current_op + 1`, so
    /// appending would strand the parked op behind an op that will be dropped
    /// for arriving too early. The pump's biased redispatch arm ranks above its
    /// inbox arm and delivers one staged frame per iteration.
    ///
    /// [`MAX_PARKED_PASSES`] does not bound a staged frame: it has left the park
    /// buffer, and the pump selects the queue on the iteration after it was
    /// filled. Returns whether at least one frame was staged.
    ///
    /// Every insert of a partition passes here, so this also answers the reads
    /// held for the namespace, see [`Self::release_settled_reads`].
    pub(super) fn redispatch_parked_frames(&self, namespace: IggyNamespace, epoch: u64) -> bool
    where
        B: 'static,
        M: StreamsFrontend,
        T: ShardsTable,
    {
        self.release_settled_reads(namespace);
        let Some(frames) = self.take_parked_partition_frames(namespace) else {
            return false;
        };
        tracing::debug!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            count = frames.len(),
            epoch,
            "re-dispatching parked partition frames after materialisation"
        );
        let mut servable: Vec<ParkedFrame> = Vec::with_capacity(frames.len());
        for frame in frames {
            // Only a stamp that exists and disagrees is evidence of a prior
            // incarnation; see this function's docs on why `None` is not.
            if let Some(parked_epoch) = frame.epoch
                && parked_epoch != epoch
            {
                self.reject_stale_parked_frame(namespace, epoch, frame);
            } else {
                servable.push(frame);
            }
        }
        let staged = !servable.is_empty();
        self.redispatch_queue.borrow_mut().extend(servable);
        staged
    }

    /// Age every frame under `namespace` by one pass that ended a round over
    /// the work set, answering CLIENT REQUESTS past `MAX_PARKED_PASSES`.
    /// Returns the number answered.
    ///
    /// Prepares age but never expire. Expiry would manufacture a gap that a
    /// later commit heartbeat must repair (see `ParkedFrame::passes`), and
    /// passes are commit-driven and every pass that ends a round ages every
    /// parked namespace. On a small work set each pass ends a round, so a
    /// create burst elapses four in milliseconds across every parked
    /// namespace rather than the one it concerns. Byte budgets bound them
    /// instead. Only [`Self::discard_parked_partition_frames`] still
    /// destroys a prepare.
    ///
    /// Passes, not wall-clock, so the simulator's virtual clock governs it.
    pub fn age_parked_partition_frames(&self, namespace: IggyNamespace) -> usize {
        let expired = {
            let mut pending = self.pending_partition_frames.borrow_mut();
            let Some(entry) = pending.get_mut(&namespace) else {
                return 0;
            };
            for frame in &mut entry.frames {
                frame.passes = frame.passes.saturating_add(1);
            }
            let (expired, freed) =
                entry.extract(|frame| !frame.is_replicated() && frame.passes > MAX_PARKED_PASSES);
            let emptied = entry.frames.is_empty();
            drop(pending);
            if emptied {
                // Through the shared remover so the shed-episode flag clears
                // with it; the entry is already empty, so this only unhooks it.
                let _: Option<Vec<ParkedFrame>> = self.take_parked_partition_frames(namespace);
            }
            self.parked_partition_bytes
                .set(self.parked_partition_bytes.get().saturating_sub(freed));
            expired
        };
        let count = expired.len();
        if count > 0 {
            // Never replicated traffic (the predicate excludes it), so this is
            // a request whose deny the pump refused: destroyed, and counted.
            let (answered, unanswered) = self.retire_parked_frames(expired);
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                answered,
                unanswered,
                "answering parked partition requests that outlived their admission window"
            );
        }
        count
    }

    /// How many frames are parked under `namespace`. Client requests are bounded
    /// by `MAX_PARKED_PER_NAMESPACE`, prepares by
    /// `MAX_PARKED_BYTES_PER_NAMESPACE`; a shed frame must never grow either.
    ///
    /// Test/simulator accessor: nothing in production branches on a per-namespace
    /// park depth, and gating keeps it that way.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn parked_frame_count(&self, namespace: IggyNamespace) -> usize {
        self.pending_partition_frames
            .borrow()
            .get(&namespace)
            .map_or(0, |entry| entry.frames.len())
    }

    /// How many reads are held for partitions that cannot serve them yet.
    ///
    /// Test/simulator accessor, gated for the same reason as
    /// [`Self::parked_frame_count`].
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn held_read_count(&self) -> usize {
        self.held_reads.borrow().count()
    }

    /// How many frames are staged for the pump to re-deliver.
    ///
    /// Test/simulator accessor, gated for the same reason as
    /// [`Self::parked_frame_count`]: the pump consumes this queue through a
    /// dedicated select arm, so no production caller has a depth to branch on.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn redispatched_frame_count(&self) -> usize {
        self.redispatch_queue.borrow().len()
    }

    /// Retire a frame that will never be served: a client request gets a
    /// transient deny, replicated traffic is destroyed. Returns `true` only when
    /// a reply reached the pump.
    ///
    /// Callers are synchronous (`apply_reconcile_ops`, the reconciler sweep), so
    /// the deny rides the pump's lifecycle path, not an inline bus send. A shard
    /// with no sender stages nothing, hence forwarding
    /// [`Self::stage_transient_deny`]'s verdict rather than assuming success.
    ///
    /// No reply must not mean no record: the primary may no longer retransmit an
    /// op that reached quorum, so a destroyed prepare creates a gap that later
    /// repair must fill. The `false` return is what makes callers bump
    /// `frame_drops_total{variant=partition,reason=park_dropped}`.
    fn deny_parked_client_request(&self, frame: ParkedFrame) -> bool {
        let ParkedFrame { message, reply, .. } = frame;
        if message.header().command != Command::Request {
            return false;
        }
        let Ok(request) = message.try_into_typed::<RoutedRequestHeader>() else {
            return false;
        };
        // A submit cannot be answered through `stage_transient_deny`: it routes
        // by `header.client`, which on a partition request is the VSR consensus
        // id and addresses no connection. Its own channel reaches the shard
        // holding the socket.
        if reply.is_some() {
            return Self::answer_partition_submit_deny(
                request.header(),
                reply,
                &IggyError::TransientNotAccepted,
            );
        }
        self.stage_transient_deny(request.header())
    }

    /// A parked frame addressed an incarnation this shard no longer holds.
    /// Answering the client is what keeps it from waiting out its read timeout;
    /// a stale prepare is dropped, since applying it would write a dead
    /// incarnation's op into its replacement and diverge this replica.
    fn reject_stale_parked_frame(
        &self,
        namespace: IggyNamespace,
        materialised_epoch: u64,
        frame: ParkedFrame,
    ) {
        // Both directions reject: a frame stamped AHEAD must not be applied into
        // the incarnation the staleness teardown is about to erase either. Only
        // BEHIND is the anomaly `partition_frames_rejected_stale_total` is
        // alerted on. Ahead means the recreate committed between the reconciler
        // snapshotting `epoch` and the pump applying `InsertOwned`: expected
        // churn, and counting it there fires the alert on a race by design.
        let ahead = frame
            .epoch
            .is_some_and(|parked_epoch| parked_epoch > materialised_epoch);
        let replicated = frame.is_replicated();
        if ahead {
            self.metrics.record_partition_frame_rejected_ahead();
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                parked_epoch = ?frame.epoch,
                materialised_epoch,
                replicated,
                "rejecting parked partition frame stamped ahead of the materialised incarnation"
            );
        } else {
            self.metrics.record_partition_frame_rejected_stale();
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                parked_epoch = ?frame.epoch,
                materialised_epoch,
                replicated,
                "rejecting parked partition frame from a prior incarnation"
            );
        }
        let _: bool = self.retire_parked_frame(frame);
    }

    /// Park a partition-plane frame whose namespace this shard has not yet
    /// materialised (post-`CreateTopic` convergence window: the metadata
    /// commit precedes the reconciler pass that builds the local replica).
    ///
    /// Tombstoned namespaces (teardown fence set by the reconciler before the
    /// disk delete) report [`ParkOutcome::Tombstoned`] so the caller can deny
    /// client requests instead of feeding them to the plane's silent-drop
    /// guard, while replicated traffic still flows there. Parked frames are
    /// staged for the pump by [`Self::apply_reconcile_ops`] once the matching
    /// `ReconcileOp::InsertOwned` lands, and only if the epoch stamped here
    /// still matches (see [`ParkedFrame`]); a full buffer reports
    /// [`ParkOutcome::Overflow`] so the caller can answer rather than shed
    /// silently.
    ///
    /// `provenance` is `Some` for a partition `Prepare` from a replica link,
    /// which keeps the link its sender binding read, and for a frame the pump is
    /// re-delivering, which must keep the stamp and the age it parked with (see
    /// [`ParkProvenance`]). Any other frame off the wire passes `None`.
    pub(super) fn park_if_unmaterialised<H>(
        &self,
        message: Message<H>,
        operation: Operation,
        namespace_raw: u64,
        provenance: Option<ParkProvenance>,
        reply: &mut Option<Sender<Option<Message<GenericHeader>>>>,
        attachment: &mut Option<ConsumerAttachment>,
    ) -> ParkOutcome<H>
    where
        H: iggy_binary_protocol::ConsensusHeader,
        M: StreamsFrontend,
    {
        if !operation.is_partition() {
            return ParkOutcome::Deliver(message);
        }
        let namespace = IggyNamespace::from_raw(namespace_raw);
        let partitions = self.plane.partitions();
        // Tombstone outranks presence: the partition value stays in the vec
        // until `ConfirmRemove` drains, but the fence already forbids serving
        // it.
        if partitions.is_tombstoned(&namespace) {
            return ParkOutcome::Tombstoned(message);
        }
        if partitions.contains(&namespace) {
            return ParkOutcome::Deliver(message);
        }
        // Read the committed revision before taking the borrow below: the frame
        // is stamped with the incarnation it was addressed to, so a later drain
        // can tell it apart from a same-key replacement. A re-delivered frame
        // brings its own, since by now the committed revision can describe the
        // replacement rather than the incarnation the frame was addressed to.
        let ParkProvenance {
            epoch,
            passes,
            origin,
        } = provenance.unwrap_or_else(|| ParkProvenance {
            origin: None,
            epoch: self
                .plane
                .metadata()
                .mux_stm
                .streams()
                .created_revision_for_namespace(namespace),
            passes: 0,
        });
        let frame_cost = parked_footprint(message.as_slice().len());
        let replicated = message.header().command() != Command::Request;
        let mut pending = self.pending_partition_frames.borrow_mut();
        let parked_bytes = self.parked_partition_bytes.get();
        // Read the entry without `entry().or_default()`: inserting first would
        // leave an empty entry behind on the overflow path below, which reads as
        // a parked namespace to the reconciler sweep.
        let existing = pending.get_mut(&namespace);
        let parked_len = existing.as_ref().map_or(0, |entry| entry.frames.len());
        let namespace_bytes = existing.as_ref().map_or(0, |entry| entry.bytes);
        // A prepare is never shed on a byte budget. No client to answer, and
        // recovery is slow: `consensus::prepare_timeout_targets` skips an op that
        // already reached quorum, so shedding one gap-stops the backup until
        // `tick_partitions`' driver repairs it, where shedding a request costs
        // one retry. A request is refused the moment admitting it
        // would cross a budget; a prepare only once one is already spent. Caps
        // prepare residency at one frame of overshoot per budget (worst case
        // `MAX_PARKED_BYTES` + `max_message_size`, 80 MiB per shard) instead of
        // at the budget, and is what makes an oversize frame parkable at all.
        let namespace_budget_spent = parked_len > 0
            && if replicated {
                namespace_bytes >= MAX_PARKED_BYTES_PER_NAMESPACE
            } else {
                namespace_bytes.saturating_add(frame_cost) > MAX_PARKED_BYTES_PER_NAMESPACE
            };
        let shard_budget_spent = if replicated {
            parked_bytes >= MAX_PARKED_BYTES
        } else {
            parked_bytes.saturating_add(frame_cost) > MAX_PARKED_BYTES
        };
        // The frame cap is request-only for the same reason. Applied to both it
        // would be the binding constraint for any footprint under
        // `MAX_PARKED_BYTES_PER_NAMESPACE / MAX_PARKED_PER_NAMESPACE` (32 KiB),
        // so header-only prepares would shed at 128 frames, 512 KiB into a 4 MiB
        // budget, and the byte budgets above would never get a say.
        let frame_cap_spent = !replicated && parked_len >= MAX_PARKED_PER_NAMESPACE;
        if frame_cap_spent || namespace_budget_spent || shard_budget_spent {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PARTITION,
                crate::metrics::frame_drop_reason::PARK_OVERFLOW,
            );
            // Warn once per namespace on entering the shed, then `debug`: a
            // full buffer is this branch's trigger, not a rate limit, so every
            // later frame lands here too, and one formatted `warn` apiece makes
            // the non-blocking appender shed unrelated lines. The counter
            // carries the volume.
            //
            // An entryless namespace has no `ParkEntry::shed` to gate on and is
            // reachable only via the shard-wide budget (the other two conditions
            // need a non-empty entry), which is the many-namespace burst
            // `MAX_PARKED_BYTES` is sized for. Hence the shard-level gate, and
            // not `entry().or_default()`, which leaves the empty entry the read
            // above avoids.
            let first_shed = match existing {
                Some(entry) => {
                    let first = entry.shed == 0;
                    entry.shed = entry.shed.saturating_add(1);
                    first
                }
                None => !self.shard_park_shedding.replace(true),
            };
            if first_shed {
                tracing::warn!(target: "shard",
                    shard = self.id,
                    namespace_raw = namespace.inner(),
                    parked_frames = parked_len,
                    namespace_bytes,
                    parked_bytes,
                    frame_cost,
                    replicated,
                    "park buffer at capacity; shedding partition frames"
                );
            } else {
                tracing::debug!(target: "shard",
                    shard = self.id,
                    namespace_raw = namespace.inner(),
                    parked_bytes,
                    frame_cost,
                    replicated,
                    "park buffer still at capacity; shedding partition frame"
                );
            }
            return ParkOutcome::Overflow(message);
        }
        tracing::debug!(target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            operation = ?operation,
            epoch = ?epoch,
            "parking partition frame until namespace materialises"
        );
        pending.entry(namespace).or_default().push(ParkedFrame {
            origin,
            epoch,
            passes,
            message: message.into_generic(),
            reply: reply.take(),
            attachment: attachment.take(),
        });
        drop(pending);
        self.parked_partition_bytes
            .set(parked_bytes.saturating_add(frame_cost));
        ParkOutcome::Parked
    }

    /// Deny a client partition request with `TransientNotAccepted`: the frame
    /// never reached journal admission, so the SDK can safely replay it
    /// anywhere, and partition rebuild completes well inside the replay
    /// budget. Sent by client id, which only a raw request without a reply
    /// channel reaches, and which the production bus refuses.
    pub(super) async fn deny_partition_request_transient(
        &self,
        request_header: &RoutedRequestHeader,
    ) {
        let reply = build_deny_reply_from_request_header(
            request_header,
            IggyError::TransientNotAccepted.as_code(),
        );
        // Count only what the bus accepted, matching `stage_transient_deny` and
        // `record_partition_request_denied_transient`'s contract: a refused deny
        // is a shed frame, and crediting it hides the silent shed this counter
        // exists to expose.
        if let Err(error) = self
            .bus
            .send_to_client(request_header.client, reply.into_generic().into_frozen())
            .await
        {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PARTITION,
                crate::metrics::frame_drop_reason::DELIVERY_FAILED,
            );
            tracing::debug!(
                target: "shard",
                shard = self.id,
                client = request_header.client,
                operation = ?request_header.operation,
                error = %error,
                "transient deny for partition request has no route by client id"
            );
            return;
        }
        self.metrics.record_partition_request_denied_transient();
    }

    /// Deny a request no consensus plane claims, and count the frame it drops.
    /// `InvalidCommand` because no retry makes an operation routable. Counted as
    /// a drop even though the client is answered: nothing was routed or
    /// journaled, and `unroutable` is the counter a simulator run asserts on.
    pub(super) async fn deny_unroutable_request(&self, request_header: &RoutedRequestHeader) {
        self.metrics.record_frame_drop(
            crate::metrics::frame_drop_variant::CONSENSUS,
            crate::metrics::frame_drop_reason::UNROUTABLE,
        );
        tracing::error!(
            target: "shard",
            shard = self.id,
            client = request_header.client,
            operation = ?request_header.operation,
            namespace_raw = request_header.group,
            "request operation is claimed by no consensus plane; denying it"
        );
        let reply = build_deny_reply_from_request_header(
            request_header,
            IggyError::InvalidCommand.as_code(),
        );
        if let Err(error) = self
            .bus
            .send_to_client(request_header.client, reply.into_generic().into_frozen())
            .await
        {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::CONSENSUS,
                crate::metrics::frame_drop_reason::DELIVERY_FAILED,
            );
            tracing::debug!(
                target: "shard",
                shard = self.id,
                client = request_header.client,
                operation = ?request_header.operation,
                error = %error,
                "deny for unroutable request has no route by client id"
            );
        }
    }

    /// Drop a replicated frame no consensus plane claims, and count it.
    ///
    /// No reply, unlike [`Self::deny_unroutable_request`]: a prepare or an ack
    /// has no client waiting on this node. Terminal for the frame's group here,
    /// as the unknown-discriminant drop in [`Self::dispatch`] is: nothing
    /// journals or acks an operation no plane owns, so every later op in that
    /// group waits behind the gap while quorum hides it. Nothing fences the
    /// sending peer, so the counter and this log are the whole signal.
    pub(super) fn drop_unroutable_replicated(
        &self,
        command: Command,
        operation: Operation,
        namespace_raw: u64,
        op: u64,
    ) {
        self.metrics.record_frame_drop(
            crate::metrics::frame_drop_variant::CONSENSUS,
            crate::metrics::frame_drop_reason::UNROUTABLE,
        );
        tracing::error!(
            target: "shard",
            shard = self.id,
            command = ?command,
            operation = ?operation,
            namespace_raw,
            op,
            "replicated frame operation is claimed by no consensus plane; dropping it"
        );
    }

    /// [`Self::deny_partition_request_transient`] for synchronous callers:
    /// hand the deny to this shard's own pump as a
    /// [`LifecycleFrame::ForwardClientSend`], whose handler performs the bus
    /// send (same funnel the parked-frame re-dispatch uses).
    ///
    /// Returns whether the pump took it. A shard with no sender stages nothing,
    /// so assuming success logs an answer for a request destroyed unanswered.
    pub(super) fn stage_transient_deny(&self, request_header: &RoutedRequestHeader) -> bool {
        let reply = build_deny_reply_from_request_header(
            request_header,
            IggyError::TransientNotAccepted.as_code(),
        );
        let frame = ShardFrame::lifecycle(LifecycleFrame::ForwardClientSend {
            client_id: request_header.client,
            msg: reply.into_generic().into_frozen().into(),
        });
        let Some(sender) = self.senders.get(self.id as usize) else {
            return false;
        };
        // Count only what was actually handed to the pump: crediting before the
        // send reports an answer to a client that never received one, which is
        // the opposite of what this counter is read for.
        if let Err(error) = sender.reply_sender().try_send(frame) {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PARTITION,
                crate::coordinator::classify_try_send_err(&error),
            );
            tracing::warn!(
                target: "shard",
                shard = self.id,
                client = request_header.client,
                operation = ?request_header.operation,
                "dropping transient deny for discarded partition frame: inbox rejected: {error:?}"
            );
            return false;
        }
        self.metrics.record_partition_request_denied_transient();
        true
    }

    /// Single entry point for first and re-delivered partition submits.
    /// Session and operation checks precede parking. Partition readiness and
    /// metadata fences are rechecked when the owning partition materializes.
    pub(super) async fn dispatch_partition_submit(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: Sender<Option<Message<GenericHeader>>>,
        provenance: Option<ParkProvenance>,
        mut attachment: Option<ConsumerAttachment>,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let header = request.header();
        if !self.admits_partition_activation(
            header.operation,
            header.group,
            header.partition_incarnation,
            None,
            request.body(),
        ) {
            let _: bool =
                Self::answer_partition_submit_deny(header, Some(reply), &IggyError::InvalidCommand);
            return;
        }
        if let Some(attachment) = &attachment
            && let Err(error) =
                attachment.validate_write(header.operation, self.bus.realtime_micros())
        {
            let _: bool = Self::answer_partition_submit_deny(header, Some(reply), &error);
            return;
        }
        let routing = (header.operation, header.group);
        // The frame takes a clone of the sender only when it parks; every other
        // outcome answers on the original below, so no arm can lose the waiter
        // to a `None` it would have to guard against. The clone is an `Rc`
        // bump, and whichever half is not used drops with this scope.
        match self.park_if_unmaterialised(
            request,
            routing.0,
            routing.1,
            provenance,
            &mut Some(reply.clone()),
            &mut attachment,
        ) {
            ParkOutcome::Deliver(request)
                if !self.serves_committed_incarnation(routing.0, routing.1) =>
            {
                let _: bool = Self::answer_partition_submit_deny(
                    request.header(),
                    Some(reply),
                    &IggyError::TransientNotAccepted,
                );
            }
            ParkOutcome::Deliver(request) => {
                if let Err(error) =
                    self.authorize_validated_partition_write(&request, attachment.as_ref())
                {
                    let _: bool =
                        Self::answer_partition_submit_deny(request.header(), Some(reply), &error);
                    return;
                }
                if let Some(attachment) = &attachment
                    && let Err(error) = self.validate_partition_readiness(
                        IggyNamespace::from_raw(request.header().group),
                        &attachment.metadata,
                    )
                {
                    let _: bool =
                        Self::answer_partition_submit_deny(request.header(), Some(reply), &error);
                    return;
                }
                match self.route_send(request.header()) {
                    SendRoute::Place => {
                        let _: bool = self.offer_routed_fresh_send(request, reply, attachment);
                    }
                    SendRoute::Hold => self.hold_send(request, reply, attachment),
                    SendRoute::Direct => {
                        self.submit_paced_direct_send(request, reply, attachment)
                            .await;
                    }
                }
            }
            ParkOutcome::Tombstoned(request) | ParkOutcome::Overflow(request) => {
                let _: bool = Self::answer_partition_submit_deny(
                    request.header(),
                    Some(reply),
                    &IggyError::TransientNotAccepted,
                );
            }
            // The clone travelled with the parked frame; it answers on drain
            // or wakes the awaiter with a receive error when the frame expires.
            ParkOutcome::Parked => {}
        }
    }

    /// Hand `request` to its partition with its messages, and answer its
    /// producer once it commits.
    pub(crate) async fn submit_direct_send(
        &self,
        mut request: Message<RoutedRequestHeader>,
        reply: Sender<Option<Message<GenericHeader>>>,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        if let Some(error) = self.geo_adoption_submit_refusal(&mut request) {
            let _: bool = Self::answer_partition_submit_deny(request.header(), Some(reply), &error);
            return;
        }
        let hold = match self.geo_commit_hold(&request) {
            Err(error) => {
                let _: bool =
                    Self::answer_partition_submit_deny(request.header(), Some(reply), &error);
                return;
            }
            Ok(Some(hold)) => match self.reserve_geo_position_slot(
                hold.namespace(),
                hold.reader().kind,
                hold.reader().id,
            ) {
                Ok(reservation) => Some(hold.with_reservation(reservation)),
                Err(error) => {
                    self.metrics
                        .record_geo_commit_answered(CommitAnswer::Refused);
                    let _: bool =
                        Self::answer_partition_submit_deny(request.header(), Some(reply), &error);
                    return;
                }
            },
            Ok(None) => None,
        };
        let sends = request.header().operation == Operation::SendMessages;
        // Counted until its reply settles, so that the shard's rewrites keep
        // to their share while it waits.
        let direct_send = sends.then(|| self.rewrite_pacing.borrow().direct_send());
        // Counted until then too, so that no send placed after it commits
        // before it.
        let routed = sends
            .then(|| self.count_direct_send(IggyNamespace::from_raw(request.header().group)))
            .flatten();
        let (sender, receiver) = consensus::oneshot_channel();
        self.plane
            .partitions()
            .on_request_with_reply(request, Some(sender))
            .await;
        // Await OFF the pump: the commit that fires this receiver needs
        // the pump to keep draining acks, so blocking here would
        // deadlock the very reply being waited on. The task holds only
        // owned channel halves, never a partitions borrow.
        //
        // Through the bus, not the runtime directly: the simulator
        // supplies its own executor and virtual clock.
        self.bus.spawn(async move {
            match (receiver.await.ok(), hold) {
                (Some(committed), Some(hold)) => hold.keep(committed, reply),
                (committed, _) => {
                    let _: Option<()> = reply.try_send(committed.map(Message::into_generic)).ok();
                }
            }
            drop(direct_send);
            drop(routed);
        });
    }

    /// Answer a refused `PartitionSubmit` over its own channel. A failed send
    /// still counts as a dropped frame.
    pub(super) fn answer_partition_submit_deny(
        request_header: &RoutedRequestHeader,
        reply: Option<Sender<Option<Message<GenericHeader>>>>,
        error: &IggyError,
    ) -> bool {
        let Some(reply) = reply else { return false };
        let deny = build_deny_reply_from_request_header(request_header, error.as_code());
        reply.try_send(Some(deny.into_generic())).is_ok()
    }
}
