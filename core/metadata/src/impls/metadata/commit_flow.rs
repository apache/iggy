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
    IggyMetadata, MetadataSubmitError, StreamsFrontend, eviction_reason_for_invalid,
    freeze_client_reply, is_admission_refusal,
};
use crate::stm::StateMachine;
use consensus::{
    Canceled, CommitLogEvent, Consensus, EvictionContext, Pipeline, Plane, PlaneKind,
    ReplicaLogContext, Sequencer, SimEventKind, VsrConsensus, build_eviction_message,
    build_reply_message_with, build_result_rejection_reply, emit_sim_event, is_caught_up_primary,
    peek_committable_head, request_preflight, send_eviction_to_client,
};
use iggy_binary_protocol::{
    Command, GenericHeader, Operation, PrepareHeader, PrepareOkHeader, ReplyHeader,
    RoutedRequestHeader,
};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{ClientKind, MessageBus};
use server_common::Message;
use tracing::{debug, warn};

impl<B, J, S, M, SB> IggyMetadata<VsrConsensus<B>, J, S, M, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = crate::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >,
{
    /// Submit a replicated client request from in-process and await the
    /// committed reply.
    ///
    /// A peer (home) shard relays a client's replicated request here (shard
    /// 0 owns the metadata consensus group) and awaits the full committed
    /// reply over the pipeline subscriber. The home shard then writes the
    /// reply to the originating socket -- it holds the connection and the
    /// `vsr -> transport` mapping that this side cannot reconstruct.
    ///
    /// Mirrors [`Self::submit_register_in_process`] but: (1) uses
    /// `request_preflight` (dedup / session check) instead of the register
    /// gate, (2) returns the committed reply as a `Message<GenericHeader>`
    /// (body = state machine output) rather than just the commit op. A
    /// `Duplicate`/eviction preflight outcome is returned here as the reply
    /// frame so the home shard resends it by transport id.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot accept the
    /// prepare, `InProgress` / `PipelineFull` on pipeline pressure,
    /// `Canceled` when preflight absorbed the request (dedup / eviction /
    /// gap) or the pending prepare was canceled before commit.
    ///
    /// # Panics
    /// On a shard without consensus (only shard 0 owns the metadata
    /// consensus group); callers must route here only on shard 0.
    #[expect(
        clippy::expect_used,
        reason = "only shard 0 runs this path, and shard 0 always owns the metadata consensus"
    )]
    pub async fn submit_request_in_process(
        &self,
        message: Message<RoutedRequestHeader>,
    ) -> Result<Message<GenericHeader>, MetadataSubmitError> {
        let request_header = *message.header();
        let client_id = request_header.client;
        let session = request_header.session;
        let request = request_header.request;
        let operation = request_header.operation;

        let consensus = self
            .consensus
            .as_ref()
            .expect("submit_request_in_process: consensus only exists on shard 0");

        // Reply before admission so the client can retry without a read timeout.
        // This refusal covers only this attempt; earlier copies may still commit.
        // Retrying with their session and request id preserves deduplication.
        //
        // No catch-up gate: a non-register op admitted mid-commit-window
        // simply pipelines behind the in-flight batch (the wire path has
        // always done this); the register-specific invariant is guarded in
        // `submit_register_in_process` / `register_preflight`.
        if consensus.is_normal_backup() {
            return Ok(build_result_rejection_reply(
                &request_header,
                consensus.commit_max(),
                IggyError::NotPrimary.as_code(),
            )
            .into_generic());
        }
        if !(consensus.is_primary() && consensus.is_normal() && !consensus.is_transferring()) {
            return Ok(build_result_rejection_reply(
                &request_header,
                consensus.commit_max(),
                IggyError::TransientNotAccepted.as_code(),
            )
            .into_generic());
        }

        // Dedup / epoch fence / eviction. shard 0 cannot route by the VSR
        // consensus `client_id` (its top bits are random, not home-shard
        // routing), so a Replay/Evict/NotReady is returned to the home shard as
        // the reply -- `handle_client_request` writes it to the originating
        // socket by transport id, exactly like a fresh commit. A cached reply
        // that does not decode surfaces as Canceled, and the home shard answers
        // it with `TransientNotCommitted`.
        let outcome = request_preflight(
            consensus,
            &self.client_table,
            client_id,
            session,
            request,
            operation,
        );
        if let Some(answer) = Self::answer_preflight(
            consensus,
            self.mux_stm.users(),
            &message,
            self.fence_lifecycle_preflight(outcome, &message),
        ) {
            return answer;
        }

        // Prepare queue full: backpressure, not failure. Absorb into the
        // request queue with this caller's reply subscriber; the commit
        // path promotes it as slots free up and the await below resolves
        // with the committed reply. A full request queue refuses this attempt
        // before admission, without settling the outcome of earlier copies.
        if consensus.pipeline_is_full() || self.metadata_cut_seal(consensus).is_some() {
            let (entry, receiver) = consensus::RequestEntry::with_subscriber(message);
            if consensus.push_queued_request(entry).is_err() {
                return Ok(build_result_rejection_reply(
                    &request_header,
                    consensus.commit_max(),
                    IggyError::TransientNotAccepted.as_code(),
                )
                .into_generic());
            }
            return match receiver.await {
                Ok(reply) => Ok(reply.into_generic()),
                // Queued entry dropped (view-change reset) or promoted then
                // canceled: outcome unknown, same-session replay only.
                Err(Canceled) => Ok(build_result_rejection_reply(
                    &request_header,
                    consensus.commit_max(),
                    IggyError::TransientNotCommitted.as_code(),
                )
                .into_generic()),
            };
        }

        // The acting-user RBAC stamp and the cap admission live in the shared
        // `prepare_request` (op-guarded, fail-closed on an unknown session).
        // `request_preflight` above proved this client's session is live, so it
        // resolves there. It also served a same-id replay of a create that
        // already committed, so that create is never counted twice.
        let prepare = match self.prepare_request(message) {
            Ok(prepare) => prepare,
            Err(refusal) if is_admission_refusal(&refusal) => {
                return Ok(build_result_rejection_reply(
                    &request_header,
                    consensus.commit_max(),
                    refusal.as_code(),
                )
                .into_generic());
            }
            Err(_) => {
                // Malformed requests retain the existing session eviction policy.
                let reason = eviction_reason_for_invalid(request_header.operation);
                let ctx = EvictionContext::from_consensus(consensus);
                return Ok(build_eviction_message(ctx, client_id, reason).into_generic());
            }
        };

        // A view change canceled the pending prepare before commit. The op may
        // or may not have committed; replaying the same request_id is idempotent
        // (the new primary serves it from cache if committed, else re-dispatches),
        // so reply with the transient frame rather than staying silent.
        match self.dispatch_prepare_and_await(consensus, prepare).await {
            Ok(reply) => Ok(reply.into_generic()),
            Err(Canceled) => Ok(build_result_rejection_reply(
                &request_header,
                consensus.commit_max(),
                IggyError::TransientNotCommitted.as_code(),
            )
            .into_generic()),
        }
    }

    /// Subscribe to a prepared metadata write, dispatch it into the pipeline,
    /// drain the self-loopback acks, and await the committed reply.
    ///
    /// Shared tail of every in-process submit path
    /// ([`Self::submit_register_in_process`],
    /// [`Self::submit_logout_in_process`], [`Self::submit_request_in_process`],
    /// and [`Self::submit_delete_personal_access_token_in_process`]). The
    /// caller owns its own preflight / dedup gate and builds `prepare`; this
    /// owns the dispatch mechanics. The view-change `Canceled` is returned
    /// verbatim so each caller can apply its own idempotent recheck.
    ///
    /// Subscribes before dispatch so the receiver is registered before any
    /// self-loopback ack fires (compio is single-threaded; explicit anyway).
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "the loopback queue of a primary holds only `PrepareOk`, and every other \
                  `Command` of the protocol is dropped with a warning"
    )]
    pub(super) async fn dispatch_prepare_and_await(
        &self,
        consensus: &VsrConsensus<B>,
        prepare: Message<PrepareHeader>,
    ) -> Result<Message<ReplyHeader>, Canceled> {
        consensus.verify_pipeline();
        let receiver = consensus.pipeline_message_with_subscriber(PlaneKind::Metadata, &prepare);
        // Register and expired-session Logout require the catch-up gate for
        // their epoch checks. Both check-to-dispatch sections are synchronous.
        // Other submits can pipeline behind the in-flight batch. The quorum
        // window is left out: it can end between the check and this line.
        debug_assert!(
            prepare.header().operation != Operation::Register
                || (consensus.commit_min() == consensus.commit_max()
                    && consensus.commit_max() >= consensus.recovery_barrier()),
            "dispatch_prepare_and_await: register dispatched with the catch-up gate closed"
        );
        // `on_replicate` awaits: a sibling in-process submit may commit
        // (commit_min advances) or a view change may land (view advances) while
        // parked here. Both are handled downstream - a view change drops the
        // reply_sender so `receiver` resolves `Canceled`, `on_replicate` drops a
        // prepare whose view ended, and loopback acks are op-routed - so no
        // post-await view/commit invariant holds or is needed.
        self.on_replicate(prepare).await;
        let mut loopback = Vec::new();
        consensus.drain_loopback_into(&mut loopback);
        for message in loopback {
            match message.header().command {
                Command::PrepareOk => match message.try_into_typed::<PrepareOkHeader>() {
                    Ok(prepare_ok) => self.on_ack(prepare_ok).await,
                    Err(error) => warn!(
                        target: "metadata::impls::metadata",
                        error = %error,
                        "dropping malformed PrepareOk from metadata loopback queue"
                    ),
                },
                command => warn!(
                    target: "metadata::impls::metadata",
                    ?command,
                    "dropping unexpected message from metadata loopback queue"
                ),
            }
        }

        receiver.await
    }

    /// Repair the primary's own missing self-acks.
    ///
    /// The primary's `PrepareOk` for its own prepare is produced exactly once,
    /// as a loopback right after the WAL append (see `on_replicate`). If that
    /// one-shot is lost or suppressed (e.g. the `send_prepare_ok` persistence
    /// gate races the sequencer pre-advance under a client burst), only this
    /// sweep regenerates it. Without it the op sits one vote short of quorum
    /// forever and pins the contiguous commit prefix, so `commit_min` never
    /// catches up to `commit_max` and the cluster wedges.
    ///
    /// This is a re-ack-only repair: for each pending op the primary holds
    /// DURABLY but has not self-acked, re-emit the self `PrepareOk` and drain
    /// it through `on_ack`. A pending op the primary does NOT yet hold durably
    /// is skipped - filling that hole needs full message repair, which is out
    /// of scope here. Driven each consensus tick;
    /// `on_ack` dedups a redundant self-ack via `has_ack`, so re-running is
    /// idempotent and stops once the op commits and leaves the pending range.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`Journal::header` takes the op as a usize, which holds every op on the \
                  64-bit targets the server builds for"
    )]
    pub async fn repair_primary_self_acks(&self) {
        let Some(consensus) = self.consensus.as_ref() else {
            return;
        };
        if !consensus.is_primary() || !consensus.is_normal() || consensus.is_transferring() {
            return;
        }
        let Some(journal) = self.journal.as_ref() else {
            return;
        };
        let self_replica = consensus.replica();

        // Snapshot durable, self-unacked pending ops, dropping the pipeline and
        // journal borrows before the `send_prepare_ok` awaits below.
        let mut headers: Vec<PrepareHeader> = Vec::new();
        consensus.with_pipeline(|pipeline| {
            let from = consensus.commit_max() + 1;
            let to = consensus.sequencer().current_sequence();
            for op in from..=to {
                let Some(entry) = pipeline.entry_by_op(op) else {
                    continue;
                };
                if entry.has_ack(self_replica) {
                    continue;
                }
                // Durable only: re-acking implies "I hold this op". A gap (op not
                // in the journal) must not be self-acked - that path needs repair.
                if let Some(header) = journal.handle().header(op as usize).map(|header| *header) {
                    headers.push(header);
                }
            }
        });
        if headers.is_empty() {
            return;
        }

        // Interleave push + drain per header instead of push-all-then-drain-once:
        // each `on_ack` below can promote a full window of buffered requests
        // (`drain_request_queue_into_prepares`), and every promoted prepare
        // self-acks through `send_or_loopback(self)` -> `push_loopback`. The
        // consensus-tick arm of the shard pump never drains the loopback
        // queue, so residuals would accumulate across ticks and trip the
        // `push_loopback` capacity assert (`PIPELINE_PREPARE_QUEUE_MAX`).
        // Draining to empty BEFORE each push bounds queue occupancy to one
        // promotion window; the trailing drain applies the acks this pass
        // produced (including promotion self-acks) instead of leaving them
        // for a tick that never comes.
        let mut loopback = Vec::new();
        for header in &headers {
            while self.apply_self_ack_loopback(&mut loopback).await {}
            self.send_prepare_ok(header).await;
        }
        while self.apply_self_ack_loopback(&mut loopback).await {}
    }

    /// Drain the consensus loopback queue once and feed every self-`PrepareOk`
    /// through [`Self::on_ack`], dropping anything else with a warning.
    /// Returns whether any message was processed, so callers can loop until
    /// the queue is empty (an `on_ack` can promote buffered requests whose
    /// self-acks land back on the queue).
    #[expect(
        clippy::unwrap_used,
        reason = "only `repair_primary_self_acks` calls this, after it found the consensus"
    )]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "the loopback queue of a primary holds only `PrepareOk`, and every other \
                  `Command` of the protocol is dropped with a warning"
    )]
    async fn apply_self_ack_loopback(&self, loopback: &mut Vec<Message<GenericHeader>>) -> bool {
        let consensus = self.consensus.as_ref().unwrap();
        consensus.drain_loopback_into(loopback);
        if loopback.is_empty() {
            return false;
        }
        for message in loopback.drain(..) {
            match message.header().command {
                Command::PrepareOk => match message.try_into_typed::<PrepareOkHeader>() {
                    Ok(prepare_ok) => self.on_ack(prepare_ok).await,
                    Err(error) => warn!(
                        target: "metadata::impls::metadata",
                        error = %error,
                        "dropping malformed PrepareOk from self-ack repair loopback"
                    ),
                },
                command => warn!(
                    target: "metadata::impls::metadata",
                    ?command,
                    "dropping unexpected message from self-ack repair loopback"
                ),
            }
        }
        true
    }

    /// Commit the committable prefix, ship the resulting wire replies, and
    /// promote queued requests into the freed prepare slots.
    ///
    /// Runs at the tail of every quorum-advancing `on_ack` and from the
    /// shard tick via [`Self::resume_stranded_commits`]. Safe under
    /// concurrent drivers: ownership of each op is arbitrated by the head
    /// revalidation inside the loop.
    #[expect(
        clippy::unwrap_used,
        reason = "only the primary on shard 0 commits, and it always owns the consensus and the \
                  journal"
    )]
    #[expect(
        clippy::panic,
        reason = "a committed prepare missing from the journal is divergence, and the replica \
                  must stop before `commit_min` falls behind `commit_max` for good"
    )]
    #[expect(
        clippy::expect_used,
        reason = "the head was found again after the await, so the pipeline holds it"
    )]
    pub(super) async fn commit_committable_prefix(&self) {
        let consensus = self.consensus.as_ref().unwrap();
        let journal = self.journal.as_ref().unwrap();

        // Commit loop: peek -> await journal read -> revalidate head ->
        // sync {pop, apply, advance_commit_min}.
        //
        // The entry stays in the pipeline across the journal-read await,
        // so a driver of this function that is dropped there — a hyper
        // HTTP handler future canceled by peer disconnect, or a parked
        // in-process submitter — strands nothing: the next driver
        // (sibling submit, shard pump, repair tick) re-peeks the same
        // head and commits it. Popping BEFORE the await loses the entry
        // forever on cancellation (nothing re-applies a popped entry;
        // `repair_primary_self_acks` is re-ack-only), pinning
        // `commit_min` below `commit_max` and panicking the next commit
        // with "commit_min must advance sequentially".
        //
        // Concurrent drivers are serialized by the head revalidation:
        // only the driver that still finds its peeked header at the
        // pipeline head after the await owns that op's commit; everyone
        // else re-peeks and moves on to the next committable op.
        let mut wire_replies: Vec<(CommitLogEvent, Message<ReplyHeader>)> = Vec::new();
        while let Some(prepare_header) = peek_committable_head(consensus) {
            // A committed prepare missing from the journal is divergence; a
            // warn-and-return here would strand `commit_min` behind
            // `commit_max` forever (nothing re-applies a skipped op), so
            // panicking is the answer. Journal compaction, if ever added,
            // must not remove entries at or above the commit floor.
            let prepare = journal
                .handle()
                .entry(&prepare_header)
                .await
                .unwrap_or_else(|| {
                    panic!(
                        "on_ack: committed prepare op={} checksum={} must be in journal",
                        prepare_header.op, prepare_header.checksum
                    )
                });

            // Revalidate after the await: a sibling driver may have
            // committed this op (and more) while we were parked.
            let head_is_ours = consensus.pipeline_head_header().is_some_and(|head| {
                head.op == prepare_header.op && head.checksum == prepare_header.checksum
            });
            if !head_is_ours {
                continue;
            }

            let mut entry = consensus
                .pop_committed_prepare()
                .expect("on_ack: revalidated head exists");

            let pipeline_depth = consensus.pipeline_len();
            let event = CommitLogEvent {
                replica: ReplicaLogContext::from_consensus(consensus, PlaneKind::Metadata),
                op: prepare_header.op,
                client_id: prepare_header.client,
                request_id: prepare_header.request,
                operation: prepare_header.operation,
                pipeline_depth,
            };

            // Apply SM + mutate client_table BEFORE advancing commit_min.
            // `is_caught_up_primary` reads `commit_min == commit_max` as
            // proof the table is caught up. Table first, counter last:
            // panic mid-commit leaves the gate closed.
            //
            // Invariant: no .await or panic from the pop above through
            // `advance_commit_min` and the subscriber fire below.
            // Sync-only — this is what makes pop/apply/advance atomic on
            // the single-threaded shard and keeps the head revalidation
            // sound.
            let reply = self.apply_prepare(prepare);
            consensus.advance_commit_min(prepare_header.op);
            self.start_checkpoint_job_if_due(consensus, journal);
            // Partition primaries on metadata backups act on this op (fences,
            // joins, revocations), so the backups must not wait for the heartbeat.
            consensus.request_eager_commit();
            // Paired with the counter bump, and before the reply leaves: a
            // client that holds this reply may re-home onto any shard and read,
            // and the read gate admits it only once the frontier covers the op.
            self.advance_applied_frontier(prepare_header.op);
            self.refresh_applied_settled_primary_hint();
            emit_sim_event(SimEventKind::OperationCommitted, &event);

            // Fire subscriber BEFORE wire send. Slot already updated
            // (slot-first ordering, see take_reply_sender). Dropped
            // receiver: ignored. Still inside the sync region, so an
            // in-process awaiter is woken atomically with its commit.
            let reply = if self.mux_stm.streams().lifecycle_pending(prepare_header.op) {
                let pending =
                    crate::stm::result::ApplyReply::err(IggyError::TransientNotCommitted.as_code());
                build_reply_message_with(&prepare_header, pending.reply_body_len(), |dst| {
                    pending.write_reply_body(dst);
                })
                .transmute_header::<ReplyHeader>(|old, header| {
                    *header = old;
                    header.clear_committed_result();
                })
            } else {
                reply
            };
            if let Some(sender) = entry.take_reply_sender() {
                let _: Option<()> = sender.send(reply).ok();
                // Skip wire send when an in-process subscriber consumed the
                // reply: the caller (e.g. `complete_login_register`,
                // `handle_logout_request`) ships its own full-body reply on
                // the same socket. Sending both desyncs the SDK -- it reads
                // the first frame, fails to decode the typed body, and
                // leaves the second frame stuck in the socket buffer.
                continue;
            }

            // A server-originated op has no socket either. Its entry loses the
            // in-process sender after a view change or a boot re-pipeline, and
            // a send to the reserved id only fails with a false error.
            match ClientKind::of(prepare_header.client) {
                ClientKind::External => wire_replies.push((event, reply)),
                ClientKind::Reserved | ClientKind::Completion | ClientKind::Shared => {}
            }
        }

        // Wire replies AFTER the commit loop: this region may await, and
        // a driver dropped here loses only reply frames — every commit
        // above is applied and its reply cached in the client_table, so
        // the SDK recovers it via request replay.
        for (event, reply) in wire_replies {
            let generic_reply = reply.into_generic();
            let reply_buffers = freeze_client_reply(generic_reply);
            emit_sim_event(SimEventKind::ClientReplyEmitted, &event);

            // The production bus refuses it, and a resend gets the cached reply.
            if let Err(e) = consensus
                .message_bus()
                .send_to_client(event.client_id, reply_buffers)
                .await
            {
                debug!(
                    target: "metadata::impls::metadata",
                    client = event.client_id,
                    op = event.op,
                    request_id = event.request_id,
                    operation = ?event.operation,
                    %e,
                    "client reply has no route by client id",
                );
            }
        }

        // Commits freed prepare slots and reopened the catch-up gate;
        // promote buffered requests so the pipeline stays busy and
        // absorbed submits (queued while this batch was mid-commit)
        // dispatch immediately.
        self.drain_request_queue_into_prepares().await;
    }

    /// Timer-driven backstop (shard pump tick) for commit work stranded by
    /// a canceled `on_ack` driver.
    ///
    /// The commit loop and the promotion of queued requests run at the tail
    /// of the quorum-advancing `on_ack` — inside whichever future delivered
    /// that ack, and that future can be dropped at any of its awaits
    /// (journal read, wire-reply send). The pipeline is then left with
    /// committed-but-unapplied entries (`commit_min < commit_max`) and/or
    /// still-queued requests, and on an idle server nothing re-drives them:
    /// `ack_quorum_reached` opens the commit path only when `commit_max`
    /// advances, which duplicate and repair acks never do. This tick entry
    /// re-runs the same commit path; a still-parked sibling driver loses
    /// the head revalidation and exits clean.
    ///
    /// Ordering note: promotion requires the catch-up gate open. Stranded
    /// commits close it until the commit loop applies them. A lost quorum
    /// window or an observed newer view closes it too, and the queued requests
    /// then wait until the gate opens again or a view change cancels them.
    pub async fn resume_stranded_commits(&self) {
        let Some(consensus) = self.consensus.as_ref() else {
            return;
        };
        if !(consensus.is_primary() && consensus.is_normal() && !consensus.is_transferring()) {
            return;
        }
        let stranded_commits = consensus.commit_min() < consensus.commit_max();
        let promotable_requests = is_caught_up_primary(consensus)
            && consensus.with_pipeline(|pipeline| {
                !pipeline.request_queue_is_empty() && !pipeline.is_full()
            });
        if !stranded_commits && !promotable_requests {
            return;
        }
        self.commit_committable_prefix().await;
    }

    /// Promote buffered requests into free prepare slots after a commit
    /// batch drains.
    ///
    /// # Safety
    /// Re-preflight per iteration: `commit_journal` may have advanced the
    /// client's watermark between push and drain (`Duplicate` /
    /// `AlreadyApplied` / `AlreadyRegistered`). Skipping produces a duplicate
    /// prepare and panics.
    #[expect(
        clippy::unwrap_used,
        reason = "only the primary on shard 0 promotes requests, and it always owns the consensus"
    )]
    pub(super) async fn drain_request_queue_into_prepares(&self) {
        let consensus = self.consensus.as_ref().unwrap();
        // Promote while prepare slots exist. Requests are queued for two
        // reasons — prepare queue full at arrival, or (in-process register)
        // the catch-up gate was closed — so promotion is bounded by slots,
        // not by how many commits just freed: a whole burst absorbed during
        // one commit window drains the moment the window closes. Promoted
        // prepares are un-quorum'd, so they never re-close the gate here.
        loop {
            // A pending WAL trim ends the promotion as a full pipeline does,
            // and the tick promotes the rest once the trim ended. A request
            // that passes its preflight reaches the gate acquire in
            // `on_replicate` without an await after this test.
            // A closed catch-up gate ends it too: the preflight would drop the
            // request instead of keeping it queued.
            if consensus.pipeline_is_full()
                || self.checkpoint_trim_pending()
                || self.metadata_cut_seal(consensus).is_some()
                || !is_caught_up_primary(consensus)
            {
                break;
            }
            let req = consensus.pop_queued_request();
            let Some(mut req) = req else { break };

            let client_id = req.message.header().client;
            let operation = req.message.header().operation;
            // If preflight or projection rejects below, dropping `req` (and
            // the sender taken from it) wakes an in-process awaiter with
            // `Canceled`; its submit path re-checks the client table.
            let reply_sender = req.take_reply_sender();
            if !self.preflight_request(consensus, &req.message).await {
                continue;
            }

            let request_header = *req.message.header();
            let prepare = match self.prepare_request(req.message) {
                Ok(prepare) => prepare,
                Err(refusal) if is_admission_refusal(&refusal) => {
                    let reply = build_result_rejection_reply(
                        &request_header,
                        consensus.commit_max(),
                        refusal.as_code(),
                    );
                    if let Some(sender) = reply_sender {
                        // A dropped awaiter re-checks the client table on its own.
                        let _: Option<()> = sender.send(reply).ok();
                    } else if let Err(error) = consensus
                        .message_bus()
                        .send_to_client(client_id, freeze_client_reply(reply.into_generic()))
                        .await
                    {
                        debug!(target: "metadata::impls::metadata", %error, client_id, "queued admission refusal could not reach client");
                    }
                    continue;
                }
                Err(error) => {
                    // Same invariant as `on_request`: a structurally-invalid
                    // request evicts, never a silent drop, or the SDK retries
                    // forever. Reachable here because requests are queued
                    // unvalidated (prepare queue full at arrival), projected now.
                    let reason = eviction_reason_for_invalid(operation);
                    warn!(
                        target: "iggy.metadata.diag",
                        plane = "metadata",
                        replica_id = consensus.replica(),
                        error = %error,
                        ?reason,
                        "drain_request_queue: rejecting invalid queued request with eviction"
                    );
                    send_eviction_to_client(consensus, client_id, reason).await;
                    continue;
                }
            };
            // Mirror `pipeline_prepare_common`, threading the queued
            // subscriber into the pipeline entry so the awaiter that parked
            // at enqueue time resolves on this prepare's commit.
            assert!(!consensus.is_follower(), "promotion: primary only");
            assert!(consensus.is_normal(), "promotion: status must be normal");
            assert!(
                !consensus.is_transferring(),
                "promotion: must not be transferring state"
            );
            consensus.verify_pipeline();
            match reply_sender {
                Some(sender) => {
                    consensus.pipeline_message_with_sender(PlaneKind::Metadata, &prepare, sender);
                }
                None => consensus.pipeline_message(PlaneKind::Metadata, &prepare),
            }
            self.on_replicate(prepare).await;
        }
    }
}
