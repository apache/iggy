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
    CommitWalkStop, FloorEntry, IggyMetadata, StreamsFrontend, eviction_reason_for_invalid,
    fatal_on_unreconcilable_frontier, freeze_client_reply, is_admission_refusal, metadata_wal_head,
    require_shard_zero,
};
use crate::stm::StateMachine;
use consensus::{
    Consensus, ContradictionSource, FatalReason, Pipeline, PipelineEntry, Plane, PlaneIdentity,
    PlaneKind, PrepareRollback, ReplicaLogContext, RequestLogEvent, Sequencer, SimEventKind,
    VsrConsensus, ack_preflight, ack_quorum_reached, build_result_rejection_reply, emit_sim_event,
    fatal, fence_old_prepare_by_commit, panic_if_hash_chain_would_break_in_same_view,
    pipeline_prepare_common, replicate_preflight, send_eviction_to_client,
    verify_prepare_integrity,
};
use iggy_binary_protocol::{
    CHECKSUM_UNSEALED, Command, ConsensusHeader, PrepareHeader, PrepareOkHeader,
    RoutedRequestHeader,
};

use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle, stop_on_poisoned_journal};
use message_bus::MessageBus;
use server_common::Message;
use tracing::{debug, error, warn};

impl<B, J, S, M, SB> Plane<VsrConsensus<B>> for IggyMetadata<VsrConsensus<B>, J, S, M, SB>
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
    async fn on_request(
        &self,
        message: <VsrConsensus<B> as Consensus>::Message<RoutedRequestHeader>,
    ) {
        let Some(consensus) =
            require_shard_zero(self.consensus.as_ref(), "on_request", "consensus")
        else {
            return;
        };
        let client_id = message.header().client;
        let request = message.header().request;
        let operation = message.header().operation;

        // Preflight first: dedup, eviction sends, cached-reply replay all
        // must run regardless of pipeline pressure. Wire-path ingress has no
        // home-shard transport context, so resends fall back to the
        // consensus-plane (best-effort by VSR id).
        if !self.preflight_request(consensus, &message).await {
            return;
        }

        emit_sim_event(
            SimEventKind::ClientRequestReceived,
            &RequestLogEvent {
                replica: ReplicaLogContext::from_consensus(consensus, PlaneKind::Metadata),
                client_id: message.header().client,
                request_id: message.header().request,
                operation: message.header().operation,
            },
        );

        // Two-queue admission: prepare slot then project+replicate; prepare
        // full + request room then buffer; both full then drop+warn (SDK
        // retries via read-timeout). A pending WAL trim buffers too: the
        // append would wait for it on the pump, see
        // [`Self::checkpoint_trim_pending`]. No await separates this test
        // from the gate acquire in `on_replicate`.
        if consensus.pipeline_is_full()
            || self.checkpoint_trim_pending()
            || self.metadata_cut_seal(consensus).is_some()
        {
            let push_result = consensus.push_queued_request(consensus::RequestEntry::new(message));
            if push_result.is_err() {
                warn!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    client = client_id,
                    request = request,
                    "on_request: request queue full behind a full prepare queue or a pending WAL trim, dropping"
                );
            }
            return;
        }

        let request_header = *message.header();
        let prepare = match self.prepare_request(message) {
            Ok(prepare) => prepare,
            Err(refusal) if is_admission_refusal(&refusal) => {
                let reply = build_result_rejection_reply(
                    &request_header,
                    consensus.commit_max(),
                    refusal.as_code(),
                );
                if let Err(error) = consensus
                    .message_bus()
                    .send_to_client(client_id, freeze_client_reply(reply.into_generic()))
                    .await
                {
                    debug!(target: "metadata::impls::metadata", %error, client_id, "admission refusal could not reach client");
                }
                return;
            }
            Err(error) => {
                // Structurally-invalid request (not client-allowed, undecodable
                // body, or partition-id overflow). Evict instead of dropping: a
                // silent drop leaves the client unable to tell rejection from
                // loss, retrying forever.
                let reason = eviction_reason_for_invalid(operation);
                warn!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    error = %error,
                    ?reason,
                    "rejecting invalid metadata request with eviction"
                );
                send_eviction_to_client(consensus, client_id, reason).await;
                return;
            }
        };
        pipeline_prepare_common(consensus, PlaneKind::Metadata, prepare, |prepare| {
            self.on_replicate(prepare)
        })
        .await;
    }

    async fn on_replicate(&self, message: <VsrConsensus<B> as Consensus>::Message<PrepareHeader>) {
        let Some(consensus) =
            require_shard_zero(self.consensus.as_ref(), "on_replicate", "consensus")
        else {
            return;
        };
        let Some(journal) = require_shard_zero(self.journal.as_ref(), "on_replicate", "journal")
        else {
            return;
        };

        let header = *message.header();
        let Some(current_op) = self.screen_prepare(consensus, journal, &message).await else {
            return;
        };

        // Verify hash chain integrity BEFORE checkpoint. `checkpoint_if_needed`
        // can drain WAL entries, making previous_header return None.
        if let Some(previous) = journal.handle().previous_header(&header) {
            panic_if_hash_chain_would_break_in_same_view(&previous, &header);
        }

        // Serialize the journal-mutation section (forced checkpoint + append)
        // across concurrent `on_replicate` drivers. Ungated, every driver
        // crossing the checkpoint boundary ran its own checkpoint and the
        // concurrent `drain()`s raced the WAL rewrite (`snapshot I/O error:
        // No such file or directory`) — the single-node "metadata prepare
        // queue is full" wedge. Held through the append so a drain can never
        // rewrite the WAL out from under a racing append either.
        //
        // On the primary, every submit claims its op and reaches this acquire
        // with no await in between. The gate goes to its waiters in arrival
        // order, so the appends below follow the op order.
        let journal_gate = self.journal_gate.acquire().await;

        // An in-process submit waits on the gate and the checkpoint below on its
        // caller's task, not the pump's, so a later view can conclude meanwhile.
        // That dropped the pipeline entry and reset the sequencer, and the
        // follower path below would take this prepare for the next op of the
        // view's log. Mid view change it still lands: the sequencer a
        // `DoViewChange` reports already counts it, and the reconcile that ends
        // the view change waits for the gate.
        let view_ended = || {
            let ended = header.view < consensus.view() && consensus.is_normal();
            if ended {
                warn!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    view = consensus.view(),
                    prepare_view = header.view,
                    op = header.op,
                    operation = ?header.operation,
                    "dropping prepare of a view that ended before its append"
                );
            }
            ended
        };
        // Before the checkpoint too, or the reconcile of the view waits one out
        // on the gate for a prepare that is then dropped.
        if view_ended() {
            return;
        }

        // An install that stopped between its superblock write and its WAL cut
        // keeps the entry that its checkpoint replaced at the snapshot op, and
        // an append behind it breaks the chain that a boot reads. Under the
        // gate, so no later prepare lands above the entry while it stays. A
        // backup gets the prepare again when its primary retransmits it, which
        // retries the removal. A primary claimed the op, and no retransmit
        // carries a prepare that it never journaled, so the op goes back, with
        // the prepares behind it that wait for the gate.
        if self.remove_replaced_floor_entry(consensus, &header).await == FloorEntry::Stays {
            if !consensus.is_follower()
                && consensus.pipeline_holds_entry(header.op, header.checksum)
            {
                hand_back_unpersisted_primary_prepare(consensus, journal.handle(), &header);
            }
            return;
        }

        // Best-effort WAL reclamation. A failed checkpoint must NOT drop the
        // prepare: `pipeline_message` already pushed the pipeline entry and
        // pre-advanced the sequencer, so bailing out here leaves a phantom op
        // that no repair path re-prepares. The commit frontier gaps behind
        // it permanently and the pipeline wedges full. `CHECKPOINT_MARGIN >=
        // PIPELINE_PREPARE_QUEUE_MAX` (static assert above) guarantees the
        // append below still has room after a failed or skipped attempt; a
        // journal that truly wraps is refused by append's slot-collision
        // guard, not here.
        self.checkpoint_if_needed(consensus, journal).await;
        if view_ended() {
            return;
        }
        let is_backup = consensus.is_follower();
        match self
            .prepare_slot_for_append(consensus, journal, &header, current_op, is_backup)
            .await
        {
            SlotPrep::Proceed => {}
            SlotPrep::AlreadyHeld => {
                drop(journal_gate);
                self.replicate(&message).await;
                self.send_prepare_ok(&header).await;
                return;
            }
            SlotPrep::Stop => return,
        }
        if view_ended() {
            return;
        }

        // Journal append first; sequencer + checksum after successful append
        // so a failed write doesn't leave state pointing at a phantom entry.
        //
        // Durability BEFORE replicate / PrepareOk: sending an
        // un-persisted prepare advertises an op the WAL doesn't hold,
        // violates VSR tail-ahead-of-head, recoverable only via hash-chain
        // fence + view change (burns a view).
        //
        // On the primary the pre-advance in `push_prepare_entry` already claimed
        // this op, so a failed append has to hand it back or the next prepare
        // chains off a phantom (see `rollback_pipelined_prepare`). A refused rollback
        // leaves the op claimed with nothing durable behind it and no protocol path
        // back, so the process stops rather than serving on it.
        if let Err(e) = journal.handle().append(message.clone()).await {
            hand_back_failed_append(consensus, journal.handle(), &header, &e);
            return;
        }

        // Paired with the append, not with the sequencer advance below: a backup
        // repairing under a `StartView` it already adopted is at the announced head
        // already, so the entry arriving moves neither number the suffix snapshot
        // is otherwise tagged by.
        consensus.note_journal_mutation();
        consensus.extend_history_certificate(header.op, header.checksum);

        // Journal mutation done; wire traffic below must not hold the gate.
        // The sends still leave in op order: the next submit runs only after
        // this task yields, and `replicate` queues every copy without yielding.
        drop(journal_gate);

        // Durable; replicate. `replicate` borrows + freezes; we keep
        // message for the sequencer/checksum bookkeeping below.
        self.replicate(&message).await;

        self.observe_prepare_runtime_state(&message);
        // Backup only: advance sequencer + checksum post-append. Primary
        // already advanced in push_prepare_entry; re-setting here would
        // rewind a sibling prepare pipelined during the append await to a
        // stale op + parent, projecting a duplicate next. A prepare of an earlier
        // view was claimed by its primary too, and a view adopted during the
        // append has its own head.
        if is_backup && header.view == consensus.view() {
            // Filling a lower slot must not rewind the announced head or parent.
            if header.op >= consensus.sequencer().current_sequence() {
                consensus.sequencer().set_sequence(header.op);
                consensus.set_last_prepare_checksum(header.checksum);
            }
            consensus.observe_prepare_timestamp(header.timestamp);
        }

        // After successful journal write, send prepare_ok to primary.
        self.send_prepare_ok(&header).await;

        // If follower, commit any newly committable entries. Not mid-transfer,
        // as the pump's walks: the install replaces the state those ops build.
        if consensus.is_follower() && !consensus.is_transferring() {
            // A walk that stops early resumes on the next metadata tick.
            let _: CommitWalkStop = self.commit_journal().await;
        }
    }

    #[expect(
        clippy::unwrap_used,
        reason = "only shard 0 receives metadata acks, and shard 0 always owns the metadata \
                  consensus"
    )]
    async fn on_ack(&self, message: <VsrConsensus<B> as Consensus>::Message<PrepareOkHeader>) {
        let consensus = self.consensus.as_ref().unwrap();
        let header = message.header();

        if let Err(reason) = ack_preflight(consensus) {
            warn!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                view = consensus.view(),
                op = header.op,
                reason = reason.as_str(),
                "ignoring ack during preflight"
            );
            return;
        }

        {
            if !consensus.pipeline_holds_entry(header.op, header.prepare_checksum) {
                consensus.handle_late_prepare_ok(header);
                debug!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    op = header.op,
                    prepare_checksum = header.prepare_checksum,
                    "ack target prepare not in pipeline"
                );
                return;
            }
        }

        let quorum = ack_quorum_reached(consensus, PlaneKind::Metadata, header);
        if quorum {
            debug!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                op = header.op,
                "ack quorum received"
            );

            self.commit_committable_prefix().await;
        }
    }
}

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
    /// The checks of [`Plane::on_replicate`] before the journal gate: the
    /// integrity of the frame, the replicate preflight, the fence by commit
    /// and the re-ack of a prepare that the journal already holds. Returns
    /// the sequencer op of the preflight when the prepare goes on to the
    /// append, or `None` when it was discarded, ignored or re-acked here.
    async fn screen_prepare(
        &self,
        consensus: &VsrConsensus<B>,
        journal: &J,
        message: &Message<PrepareHeader>,
    ) -> Option<u64> {
        let header = *message.header();

        // Before anything trusts `checksum` as an identity token, and before the WAL
        // takes the bytes. Every live prepare travels this path: unverified, a frame
        // corrupted between primary and backup is journaled as-is and re-served to
        // peers, which the interior-corruption boot refusal turns into an unbootable
        // node on the next restart.
        if let Err(reason) = verify_prepare_integrity(&header, message.as_slice()) {
            warn!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                view = consensus.view(),
                op = header.op,
                "discarding prepare: {reason}"
            );
            return None;
        }

        let current_op = match replicate_preflight(consensus, &header) {
            Ok(current_op) => current_op,
            Err(reason) => {
                warn!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    view = consensus.view(),
                    op = header.op,
                    operation = ?header.operation,
                    reason = reason.as_str(),
                    "ignoring prepare during replicate preflight"
                );
                return None;
            }
        };

        // Fenced by commit: this replica already applied the op, so it is not
        // journaled or forwarded again. A new primary can still need the ack:
        // a `DoViewChange` caps its commit at the sender's head, so the view can
        // restart an op as uncommitted that this replica applied. `send_prepare_ok`
        // acks only a journaled copy with the same checksum. (Mirror of the
        // partition plane's split in `IggyPartition::on_replicate`.)
        if fence_old_prepare_by_commit(consensus, &header) {
            if consensus.contradicts_applied_log(
                PlaneKind::Metadata,
                ContradictionSource::Prepare,
                header.view,
                [&header],
                |op| self.applied_header(op),
            ) {
                return None;
            }
            warn!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                view = consensus.view(),
                op = header.op,
                commit = consensus.commit_max(),
                operation = ?header.operation,
                "received old prepare (<= commit), re-acking a matching journaled copy"
            );
            self.send_prepare_ok(&header).await;
            return None;
        }

        // Durable here but not yet committed, and the primary is retransmitting
        // it: our original PrepareOk was lost (e.g. the primary's inbox
        // overflowed under a client burst). Re-ack only the retransmitted op.
        // The primary's retransmit cycle walks every
        // un-acked op in the window (`prepare_timeout_targets`), so a lost ack
        // for a lower op gets its own retransmit and its own re-ack; re-acking the
        // whole suffix here is O(window^2) PrepareOks per cycle across the
        // backups, which can overflow the primary's inbox -- the very failure
        // this path recovers from. The primary is idempotent on duplicate acks.
        // An older view's prepare at this op is no copy: it is replaced below.
        stop_on_poisoned_journal(journal.handle());
        #[expect(
            clippy::cast_possible_truncation,
            reason = "`Journal::header` takes the op as a usize, which holds every op on the \
                      64-bit targets the server builds for"
        )]
        let superseded = journal
            .handle()
            .header(header.op as usize)
            .map(|stored| stored.checksum != header.checksum && stored.view < header.view);
        if superseded == Some(false) {
            warn!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                view = consensus.view(),
                op = header.op,
                commit = consensus.commit_max(),
                operation = ?header.operation,
                "journal already holds prepare, re-acking it"
            );
            self.replicate(message).await;
            self.send_prepare_ok(&header).await;
            return None;
        }
        Some(current_op)
    }

    /// Re-check the resident slot under `journal_gate`, verify the backup gap,
    /// persist the view or lowered certificate, and truncate any superseded
    /// older-view suffix before appending.
    async fn prepare_slot_for_append(
        &self,
        consensus: &VsrConsensus<B>,
        journal: &J,
        header: &PrepareHeader,
        current_op: u64,
        is_backup: bool,
    ) -> SlotPrep {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "`Journal::header` takes the op as a usize, which holds every op on the \
                      64-bit targets the server builds for"
        )]
        let resident = journal
            .handle()
            .header(header.op as usize)
            .map(|stored| (stored.checksum, stored.view));
        let superseded = match resident {
            Some((checksum, _)) if checksum == header.checksum => return SlotPrep::AlreadyHeld,
            Some((_, view)) if view >= header.view => return SlotPrep::Stop,
            Some(_) => true,
            None => false,
        };
        if is_backup {
            if self.drops_backup_gap(consensus, journal, header, current_op, superseded) {
                return SlotPrep::Stop;
            }
        } else {
            // An earlier pipelined prepare that failed its superblock persist
            // unwinds the suffix behind it while those tasks wait on
            // `journal_gate`. Stop quietly if our claim is already gone.
            if !consensus.pipeline_holds_entry(header.op, header.checksum) {
                return SlotPrep::Stop;
            }
            // That unwind needs a normal view. An earlier prepare that stopped
            // after a step-down keeps its claim, and an append above it would
            // leave a hole at its op that no replica can fill.
            let (below, _) = metadata_wal_head(journal.handle(), header.op);
            if below.saturating_add(1) < header.op {
                warn!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id = consensus.replica(),
                    op = header.op,
                    expected = below + 1,
                    "on_replicate: dropping primary prepare above an op that never reached the WAL"
                );
                return SlotPrep::Stop;
            }
            debug_assert_eq!(
                header.op, current_op,
                "primary: sequencer pre-advance broken"
            );
        }
        if superseded {
            let (op, checksum) = metadata_wal_head(journal.handle(), header.op);
            consensus.lower_history_certificate(header.op, op, checksum);
        }
        let needs_record = is_backup || superseded || header.view == consensus.view();
        if needs_record && !self.persist_superblock_if_needed(consensus).await {
            if !is_backup {
                hand_back_unpersisted_primary_prepare(consensus, journal.handle(), header);
            }
            return SlotPrep::Stop;
        }
        if header.view < consensus.view() && consensus.is_normal() {
            return SlotPrep::Stop;
        }
        if superseded {
            match journal.handle().truncate_from(header.op).await {
                Ok(_) => consensus.note_journal_mutation(),
                Err(error) => {
                    hand_back_failed_append(consensus, journal.handle(), header, &error);
                    return SlotPrep::Stop;
                }
            }
        }
        SlotPrep::Proceed
    }

    /// The gap check of a backup in [`Plane::on_replicate`], against the
    /// journal head (or against the head that is left once the `superseded`
    /// entry at its op is truncated). Counts and logs a drop. Returns whether
    /// the prepare leaves a gap and must be dropped.
    ///
    /// Checks the journal head rather than the sequencer because the two
    /// frontiers can disagree. The sequencer is pre-advanced on the primary by
    /// `push_prepare_entry` and re-synced on a backup only after a successful
    /// append, so a replica can carry a sequencer one ahead of what its WAL
    /// holds. Gating admission on it then rejects the very prepare that would
    /// heal the log: a backup with `last_op = 44` refused op 45 because its
    /// sequencer said to expect 46. The primary retransmits that op for the
    /// life of the process, every backup logs an out-of-order gap, it never
    /// reaches a commit quorum, and its client is never answered.
    ///
    /// Uses `max(last_op, snapshot_op)`, never `last_op` alone. A state
    /// transfer installs a snapshot that IS ops `..=snapshot_op` applied and
    /// truncates the WAL above that floor rather than refilling below it, so
    /// `last_op` reads the receiver as needing an op the snapshot already
    /// contains and no peer will send again. That drop never heals: an offer
    /// built on a quiet cluster carries `commit_op == snapshot_seq`, so the
    /// install lands `commit_min == commit_max`, and
    /// `maybe_request_metadata_repair`, the only path that refills the head,
    /// arms on `commit_min < commit_max`. With the other backup down the
    /// primary needs this replica's ack to commit anything, so the plane stops
    /// on a cluster still inside its quorum.
    ///
    /// The journal is the only frontier that answers "what can be appended
    /// next", which is what this check is for, and the hash-chain verification
    /// is stated against it too. A prepare at or below the head that this
    /// replica already holds was re-acked and returned above. What reaches here
    /// is the next op, a linked interior hole, or a gap: metadata repair covers
    /// only `commit_min + 1 ..= commit_max`, so an unreadable op dropped above
    /// `commit_max` under a readable op can only be refilled by a live
    /// retransmit whose hash chain links to a resident neighbor.
    fn drops_backup_gap(
        &self,
        consensus: &VsrConsensus<B>,
        journal: &J,
        header: &PrepareHeader,
        current_op: u64,
        superseded: bool,
    ) -> bool {
        let handle = journal.handle();
        let journal_head = if superseded {
            metadata_wal_head(handle, header.op).0
        } else {
            handle.last_op().unwrap_or(0).max(handle.snapshot_op())
        };
        if header.op == journal_head + 1 {
            return false;
        }
        if !superseded && fills_linked_interior_hole(handle, header, journal_head) {
            return false;
        }
        warn!(
            target: "iggy.metadata.diag",
            plane = "metadata",
            replica_id = consensus.replica(),
            op = header.op,
            expected = journal_head + 1,
            sequencer_op = current_op,
            "on_replicate: dropping out-of-order prepare (gap)"
        );
        self.prepare_gap_drops
            .set(self.prepare_gap_drops.get().saturating_add(1));
        true
    }
}

/// Whether `header` fills an interior hole (`snapshot_op < header.op < journal_head`)
/// whose hash chain links to a resident neighbor (`op - 1` or `op + 1`) without
/// contradicting either resident neighbor.
fn fills_linked_interior_hole<J>(handle: &J, header: &PrepareHeader, journal_head: u64) -> bool
where
    J: Journal<Header = PrepareHeader>,
{
    if header.op <= handle.snapshot_op() || header.op >= journal_head {
        return false;
    }
    let links = |child: &PrepareHeader, parent: &PrepareHeader| {
        (child.checksum != CHECKSUM_UNSEALED && parent.checksum != CHECKSUM_UNSEALED)
            .then_some(child.parent == parent.checksum)
    };
    let below = handle
        .previous_header(header)
        .and_then(|below| links(header, &below));
    let above = header
        .op
        .checked_add(1)
        .and_then(|op| usize::try_from(op).ok())
        .and_then(|slot| handle.header(slot))
        .and_then(|above| links(&above, header));
    if below == Some(false) || above == Some(false) {
        return false;
    }
    below == Some(true) || above == Some(true)
}

enum SlotPrep {
    Proceed,
    AlreadyHeld,
    Stop,
}

/// Hand back the op of a primary prepare whose view state could not be
/// persisted to the superblock before its WAL append, or whose append a
/// replaced entry that stays under it refused, along with any later pipelined
/// prepares waiting behind it on `journal_gate`.
fn hand_back_unpersisted_primary_prepare<B, J>(
    consensus: &VsrConsensus<B>,
    journal: &J,
    header: &PrepareHeader,
) where
    B: MessageBus,
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    if header.view != consensus.view() || !consensus.is_normal() {
        return;
    }
    if let Some(last_op) = journal.last_op()
        && last_op >= header.op
    {
        fatal_on_unreconcilable_persist_frontier(
            consensus,
            header.op,
            &format!("WAL already reached op {last_op}"),
        );
    }
    let rollback = consensus.rollback_pipelined_from(header);
    match rollback {
        PrepareRollback::Unwound | PrepareRollback::NotPreAdvanced => {
            warn!(
                target: "iggy.metadata.diag",
                plane = "metadata",
                replica_id = consensus.replica(),
                op = header.op,
                operation = ?header.operation,
                rollback = ?rollback,
                "superblock does not hold view state; handed back pipelined prepare"
            );
        }
        PrepareRollback::Superseded { .. } => {}
        PrepareRollback::Overtaken { .. } | PrepareRollback::TailMismatch => {
            fatal_on_unreconcilable_persist_frontier(
                consensus,
                header.op,
                &format!("{rollback:?}"),
            );
        }
    }
}

/// Stop the process after a superblock persist failed before a primary WAL
/// append and the claimed frontier could not be unwound safely.
fn fatal_on_unreconcilable_persist_frontier<B>(
    consensus: &VsrConsensus<B>,
    op: u64,
    detail: &str,
) -> !
where
    B: MessageBus,
{
    fatal(
        FatalReason::UnreconcilableLogFrontier,
        &format!(
            "metadata replica {replica} could not persist view state before op {op} and could \
             not hand the op back ({detail}); the in-memory frontier is ahead of the WAL with \
             no local path back, so this node stops and recovers its frontier from the log",
            replica = consensus.replica(),
        ),
    );
}

/// Hand back the op of a prepare whose journal append or truncate failed, for
/// [`Plane::on_replicate`]. Stops the process with `MetadataJournalPoisoned`
/// before attempting rollback if the failure poisoned the journal, or with
/// `UnreconcilableLogFrontier` when the claim cannot be reversed.
fn hand_back_failed_append<B, J>(
    consensus: &VsrConsensus<B>,
    journal: &J,
    header: &PrepareHeader,
    error: &std::io::Error,
) where
    B: MessageBus,
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    // Check poison before rollback: if another prepare advanced the sequence
    // before this poisoned failure returned, rollback would return `Overtaken`
    // and exit with status 2 instead of status 5.
    journal::stop_on_poisoned_journal(journal);
    let rollback = consensus.rollback_pipelined_prepare(header);
    error!(
        target: "iggy.metadata.diag",
        plane = "metadata",
        replica_id = consensus.replica(),
        op = header.op,
        operation = ?header.operation,
        error = %error,
        rollback = ?rollback,
        "journal append failed"
    );
    match rollback {
        // `Unwound`: the op went back and the waiting client wakes with
        // `Canceled`. `NotPreAdvanced`: a backup never claimed it, advancing
        // only after its own append succeeds. Neither leaves a disagreement.
        PrepareRollback::Unwound | PrepareRollback::NotPreAdvanced => {}
        // Every refusal means the same thing: the claim could not be proved
        // still this prepare's, so it cannot be safely reversed. Not split
        // further, since deciding per variant which disagreements are
        // survivable is the case analysis stopping exists to avoid.
        PrepareRollback::Superseded { .. }
        | PrepareRollback::Overtaken { .. }
        | PrepareRollback::TailMismatch => {
            fatal_on_unreconcilable_frontier(consensus, header.op, error, rollback);
        }
    }
}

impl<B, P, J, S, M, SB> PlaneIdentity<VsrConsensus<B, P>>
    for IggyMetadata<VsrConsensus<B, P>, J, S, M, SB>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: StateMachine<Input = Message<PrepareHeader>>,
{
    fn is_applicable<H>(&self, message: &<VsrConsensus<B, P> as Consensus>::Message<H>) -> bool
    where
        H: ConsensusHeader,
    {
        assert!(matches!(
            message.header().command(),
            Command::Request | Command::Prepare | Command::PrepareOk
        ));
        message.header().operation().is_metadata_plane()
    }
}
