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
    IggyShard, MetadataRepairSession, MetadataStm, MetadataViewLogStep, ScanFloor,
    dispatch_partition_wire_actions, fence_view_window_below, metadata_repair_superseded,
    next_stalled_repair_peer, next_view_repair_peer, partition_applied_divergence,
    partition_view_divergence_from, reconcile_metadata_view_log,
    reconcile_partition_view_divergence, split_local_actions, stalled_repair_from_op,
    view_repair_sources,
};
use crate::prepare_repair::PreparesRequest;
use crate::refresh_partition_dvc_suffix;
use iggy_binary_protocol::Command;

use crate::refresh_metadata_dvc_suffix;
use crate::vsr_dispatch::{
    dispatch_partition_journal_actions, dispatch_vsr_actions, request_start_view_message,
    start_view_message,
};

use crate::shards_table::ShardsTable;

use crate::view_fences::first_op_not_covered;
use consensus::{
    CommitOutcome, Consensus, MetadataHandle, PartitionsHandle, Pipeline, PlaneKind, Sequencer,
    Status, VsrAction, VsrConsensus,
};
use iggy_binary_protocol::{CommitEntry, PrepareHeader, RequestStartViewHeader};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::CommitWalkStop;
use partitions::ViewWindowVerdict;
use partitions::state_transfer::TransferPeer;
use server_common::sharding::IggyNamespace;
use server_common::{Message, MessageBag};

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Partition-plane twin of [`Self::advance_pending_metadata_view`].
    ///
    /// No `RequestPrepares` stream to arm: the partition journal is not durable
    /// yet, so coverage either holds or a peer must retransmit. Same invariant
    /// either way: the view does not start until this replica can serve its log.
    pub(super) async fn advance_pending_partition_view(&self, namespace: IggyNamespace)
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let partitions = self.plane.partitions();
        let started = {
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                return;
            };
            if partition.history_is_busy() {
                return;
            }
            if !partition.consensus().is_primary_elect() {
                return;
            }
            let Some(pending) = partition.consensus().pending_view_log() else {
                return;
            };
            if let Some((diverged_op, agreed_op)) =
                partition_applied_divergence(partition, &pending)
            {
                self.resync_diverged_partition(namespace, partition, diverged_op, agreed_op);
                return;
            }
            // Before the scan can mean anything: the repair ingest skips an op it
            // already holds a header for, so the scan would report a gap nothing
            // fills. Backups reach this on StartView adoption; a primary-elect has no
            // adoption to hang it off.
            // `log_view` still names the old log here: it is raised only when the
            // view starts.
            let recovered = partition.take_recovered_unproven();
            let fence_below =
                recovered || partition.consensus().log_view() < partition.consensus().view();
            if fence_below {
                fence_view_window_below(partition, Some(&pending));
            }
            if partition.has_io_dispatcher()
                && let Some(from_op) = partition_view_divergence_from(partition, Some(&pending))
            {
                partition.defer_view_truncation(from_op..=u64::MAX, Vec::new(), None);
                return;
            }
            reconcile_partition_view_divergence(self.id, partition, Some(&pending)).await;
            if fence_below {
                let _: Option<ViewWindowVerdict> = partition.prove_view_window().await;
            }
            if partition.view_truncation_pending()
                || (partition.consensus().view_log_unproven()
                    && partition.consensus().view_log_repair_op().is_none())
            {
                return;
            }
            if let Some(missing_op) = partition.consensus().view_log_repair_op() {
                self.request_partition_view_repair(partition, missing_op, pending.op_head, None)
                    .await;
                return;
            }
            let consensus = partition.consensus();
            // Identity, not presence: see the metadata twin. The floor is the local
            // commit point, the partition twin of the metadata snapshot floor:
            // `evict_prefix` clears the header vec for the flushed (committed)
            // prefix, so a survivor that flushes on every commit holds NO resident
            // header for the op the merged window opens on. Demanding one parks the
            // primary-elect in `ViewChange` forever, and the rotation lands
            // primaryship on whichever replica still has its window resident -- a
            // fresh rejoiner with nothing but repair-ingested entries, which then
            // cannot serve the state transfer it itself needs. A committed op
            // cannot diverge from the merged log, and its bytes stay serveable
            // from the evicted ring or the flushed segments.
            let floor = ScanFloor {
                repair_floor: consensus.commit_min(),
                commit_min: consensus.commit_min(),
            };
            // Ring AND resident, one pass. `header_by_op` reads the resident vec
            // only, while `commit_messages` evicts up to `commit_max` (the cluster
            // frontier), so a primary-elect with an apply backlog reads `None` for
            // ops it holds in the repair ring and parks on a hole that is not one.
            let missing = {
                let journal = partition.log.journal();
                let window = journal
                    .inner
                    .repair_headers_in(floor.opens_at(&pending)..=pending.op_head);
                first_op_not_covered(&pending, floor, |op| window.get(&op).copied())
            };
            if let Some(missing_op) = missing {
                tracing::debug!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace.inner(),
                    missing_op,
                    op_head = pending.op_head,
                    "partition view change waiting on op {missing_op} before starting the view"
                );
                // And a way out of the wait: nothing else fetches this op.
                // `maybe_request_partition_repair` refuses outside `Normal` and
                // the sweep's gap detector needs `probe.normal`. Partition twin of
                // the metadata plane's view repair.
                self.request_partition_view_repair(partition, missing_op, pending.op_head, None)
                    .await;
                return;
            }
            // Everything is held, but not yet proven to be the view's: starting
            // now commits whatever this replica journaled in an older view.
            if partition.view_fenced() {
                return;
            }

            let actions = consensus.start_pending_view(PlaneKind::Partitions);
            let (local_actions, wire_actions) = split_local_actions(actions);
            // Locals go to the partition dispatcher ONLY: `RebuildPipeline`
            // executes there (`dispatch_vsr_actions` bails on `journal: None`)
            // and `CommitJournal` is a no-op in both.
            dispatch_partition_journal_actions(consensus, partition, &local_actions).await;
            // `start_pending_view` flips this replica into `Normal` for the new
            // view, so the `StartView` it emits advertises a view the superblock
            // must already record. Same gate as the `on_do_view_change` and
            // `on_start_view` partition arms.
            dispatch_partition_wire_actions::<B, _, MJ, _>(consensus, partition, wire_actions)
                .await;
            local_actions
                .iter()
                .any(|action| matches!(action, VsrAction::CommitJournal))
        };
        if started {
            let config = partitions.config();
            if let Some(partition) = partitions.get_mut_by_ns(&namespace) {
                partition.commit_journal(config).await;
            }
        }
    }

    /// Re-request the remaining repair window when the stream has gone quiet.
    ///
    /// Repair frames are fire-and-forget, so a lost one leaves the session armed
    /// forever with the commit walk pinned below the frontier.
    ///
    /// Re-requests from the SAME peer while its stall budget holds. A peer that
    /// never answers is a different problem, and
    /// [`Self::rotate_stalled_metadata_repair`] owns it: the target lives on the
    /// session, so it must be replaced there rather than shadowed for one send.
    pub(super) async fn retry_stalled_metadata_repair<P>(&self, consensus: &VsrConsensus<B, P>)
    where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        // `ViewChange` too: a parked view change repairs toward its merged log
        // and cannot start until the window fills. Gating on `Normal` alone
        // defers a dropped frame to the 500-tick escalation, and closes the one
        // session that legitimately runs outside `Normal`.
        let repairing_view = consensus.is_primary_elect();

        // Closed at the TOP of the tick, not after an idle window: a standing
        // session fences every arming site and holds the gap debounce at zero
        // (`recovery_owned`), so waiting a full retry interval to notice costs
        // that interval on every arm behind it.
        let superseded = self.metadata_repair.borrow().is_some_and(|session| {
            metadata_repair_superseded(
                &session,
                consensus.commit_min(),
                consensus.view(),
                consensus.is_normal(),
                repairing_view,
            )
        });
        if superseded {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                commit_min = consensus.commit_min(),
                view = consensus.view(),
                "metadata repair session walked or superseded; closing it"
            );
            *self.metadata_repair.borrow_mut() = None;
            self.note_metadata_repair_walked();
            return;
        }

        // The answer of the peer can wait off the plane for a WAL trim. The
        // session is not stalled then: a count of these ticks would ask for
        // the same frames again and spend the attempts of the session.
        if self.metadata_frames_wait_for_trim() {
            return;
        }

        // Stall retry (mirrors `tick_partitions`): a lost frame must not wedge it.
        let repair_retry_ticks = self.repair_retry_ticks.get();
        let stalled = {
            let mut session = self.metadata_repair.borrow_mut();
            session.as_mut().and_then(|session| {
                session.idle_ticks += 1;
                if session.idle_ticks < repair_retry_ticks {
                    return None;
                }
                session.idle_ticks = 0;
                Some((session.peer, session.nonce, session.from_op, session.to_op))
            })
        };
        if let Some((peer, nonce, session_from_op, to_op)) = stalled {
            let from_op = consensus.view_log_repair_op().unwrap_or_else(|| {
                stalled_repair_from_op(session_from_op, consensus.commit_min(), repairing_view)
            });
            if from_op > to_op {
                // `from_op` past `to_op` without `commit_min` reaching it: the
                // primary-elect window above starts at the merged log's commit
                // point, which can sit above what this replica has walked. The
                // top-of-tick check closes the ordinary case; this closes the
                // one it cannot see. Leaving it armed wedges the replica: no
                // `RepairDone` clears a window the walk is already past, and the
                // `is_none` gate then blocks the session the ops above it need.
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    to_op,
                    peer,
                    "metadata repair window fully requested; closing the stalled session"
                );
                *self.metadata_repair.borrow_mut() = None;
                self.note_metadata_repair_walked();
            } else if self.burn_metadata_repair_attempt(consensus.view()) {
                self.rotate_stalled_metadata_repair(consensus, peer, from_op, to_op)
                    .await;
            } else {
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    from_op,
                    to_op,
                    peer,
                    "metadata repair stalled; re-requesting remaining window"
                );
                self.send_request_prepares(
                    consensus,
                    PreparesRequest {
                        target: peer,
                        nonce,
                        from_op,
                        to_op,
                        namespace: consensus.group(),
                        partition_incarnation: consensus.partition_incarnation(),
                        held_below_hole: None,
                    },
                )
                .await;
            }
        }
    }

    /// Re-arm a repair session that spent its stall budget against another replica.
    ///
    /// A session pins its peer and fences every arming site while it stands, so a
    /// peer that cannot answer wedges the walk harder than having no session at
    /// all. Past the budget the session is dropped and re-armed one step on; an
    /// ordinary lost frame is re-requested long before that. Mirrors the partition
    /// rotation in [`Self::tick_partitions`].
    ///
    /// Two rings, because two things decide who can serve. A `Normal` backup is
    /// repairing its committed tail and any replica ahead of it will do, so it
    /// walks the whole cluster ring ([`next_stalled_repair_peer`]). A primary-elect is
    /// repairing toward a merged log, and only the `DoViewChange` senders that
    /// named the op can serve it: walking the whole ring lands on a replica that
    /// answers `RangeEvicted` for a range it never held.
    ///
    /// Does NOT spend the budget. It lives on the shard so rotation cannot reset it
    /// (see [`Self::metadata_repair_attempts`]); clearing it here would bound one
    /// round and re-target forever.
    pub(super) async fn rotate_stalled_metadata_repair<P>(
        &self,
        consensus: &VsrConsensus<B, P>,
        peer: u8,
        from_op: u64,
        to_op: u64,
    ) where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        *self.metadata_repair.borrow_mut() = None;

        if consensus.is_primary_elect() {
            let sources = view_repair_sources(consensus, from_op);
            let Some(next_peer) = next_view_repair_peer(&sources, Some(peer)) else {
                // Only the quiet peer named this op. The session is dropped either
                // way: `advance_pending_metadata_view` re-scans on the next tick and
                // re-requests it, and a peer that never comes back leaves the
                // view-change timeout to escalate.
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    peer,
                    from_op,
                    "no other replica offers op {from_op} for the merged log; \
                     view change is stalled"
                );
                return;
            };
            tracing::warn!(
                target: "shard",
                shard = self.id,
                peer,
                next_peer,
                from_op,
                to_op,
                "merged-log repair stalled past its retry budget; re-arming from \
                 another do_view_change sender"
            );
            self.arm_metadata_repair_session(consensus, next_peer, from_op, to_op)
                .await;
            return;
        }

        let next_peer = next_stalled_repair_peer(consensus, peer);
        if next_peer == peer {
            // The ring had nobody else to offer (a solo group, or a two-replica
            // cluster whose only peer went quiet). Dropping the session is still
            // right: it unfences the level trigger below, which re-requests the
            // window on the next tick.
            return;
        }
        tracing::warn!(
            target: "shard",
            shard = self.id,
            peer,
            next_peer,
            from_op,
            to_op,
            "metadata repair stalled past its retry budget; re-arming from another replica"
        );
        self.maybe_request_metadata_repair(consensus, next_peer)
            .await;
    }

    /// Re-request the metadata repair window from the view's primary after a
    /// repaired prepare the view log does not vouch for.
    ///
    /// The frame names no sender, so it cannot be blamed on the session's peer,
    /// but the primary's log is the view's log. A fresh nonce fences the replaced
    /// peer's late terminator, and the window restarts where a stall retry would.
    /// Nothing to do once the primary serves the session: a refused frame then
    /// comes from an earlier peer's late stream.
    pub(super) async fn retarget_metadata_repair<P>(&self, consensus: &VsrConsensus<B, P>)
    where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
    {
        let primary = consensus.primary_index(consensus.view());
        if !consensus.is_normal() || primary == consensus.replica() {
            return;
        }
        let retarget = self
            .metadata_repair
            .borrow_mut()
            .as_mut()
            .filter(|session| session.peer != primary)
            .map(|session| {
                session.peer = primary;
                session.nonce = iggy_common::random_id::get_uuid();
                session.idle_ticks = 0;
                session.transfer_refused = false;
                (session.nonce, session.from_op, session.to_op)
            });
        let Some((nonce, session_from_op, to_op)) = retarget else {
            return;
        };
        // Only a primary-elect repairs toward its own merged log, and it never
        // gets here.
        let from_op = consensus.view_log_repair_op().unwrap_or_else(|| {
            stalled_repair_from_op(session_from_op, consensus.commit_min(), false)
        });
        tracing::warn!(
            target: "shard",
            shard = self.id,
            primary,
            from_op,
            to_op,
            "metadata repair served a prepare the view log does not vouch for; re-requesting \
             the window from the primary"
        );
        self.send_request_prepares(
            consensus,
            PreparesRequest {
                target: primary,
                nonce,
                from_op,
                to_op,
                namespace: consensus.group(),
                partition_incarnation: consensus.partition_incarnation(),
                held_below_hole: None,
            },
        )
        .await;
    }

    // The journal's drain guard excludes concurrent compaction, but does not
    // exclude append itself, and an in-process submit appends on its caller's
    // task, not the pump's. The journal gate serializes these rewrites with it:
    // a write in flight lands first and is reconciled, and none starts during.
    pub(super) async fn reconcile_metadata_view_divergence(&self)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let metadata = self.plane.metadata();
        let (Some(consensus), Some(journal)) = (&metadata.consensus, &metadata.journal) else {
            return;
        };
        // Each repaired prepare asks for a reconcile, and with a proven view
        // log there is nothing to do. A wait for the gate would then hold the
        // pump for the WAL rewrite of a checkpoint job for no reason.
        if !consensus.view_log_unproven() {
            return;
        }
        let _journal_writes = metadata.hold_journal_writes().await;
        while reconcile_metadata_view_log(self.id, consensus, journal.handle()).await
            == MetadataViewLogStep::PersistFirst
        {
            if !metadata.persist_superblock_if_needed(consensus).await {
                return;
            }
        }
    }

    /// Drive a parked view change to completion.
    ///
    /// A DVC quorum decides the log before this replica necessarily holds it, so
    /// the merged log parks in consensus and this replica stays in `ViewChange`,
    /// announcing and preparing nothing: `StartView` promises it can serve every
    /// op it names, and a backup adopting that head asks for the bodies at once.
    ///
    /// Check coverage, then start the view or pull missing bodies from a peer that
    /// offered them in its DVC. Only those peers: a cleared present bit means the
    /// body was never held or cannot be read back.
    pub(super) async fn advance_pending_metadata_view(&self)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let metadata = self.plane.metadata();
        let Some(ref consensus) = metadata.consensus else {
            return;
        };
        // Primary-elect only. A backup's parked `StartView` suffix is only what
        // its ingest verifies bodies against; driving repair from it would put a
        // rejoining node on the tail-repair path when its gap sits below every
        // peer's retention floor, racing the view probe that picks state transfer.
        if !consensus.is_primary_elect() {
            return;
        }
        // Before the coverage scan, and a primary-elect's only shot at it: the repair
        // ingest skips an op it already holds a header for, so a diverging entry would
        // never be replaced. No-op when nothing diverges.
        //
        // It also waits for a submit admitted before the election and still in its
        // append. Nothing awaits from here to `start_pending_view`, so the view
        // starts on a journal no prepare of an earlier view can still land in.
        self.reconcile_metadata_view_divergence().await;
        if consensus.view_log_unproven() && consensus.view_log_repair_op().is_none() {
            return;
        }
        let Some(pending) = consensus.pending_view_log() else {
            return;
        };
        let Some(journal) = metadata.journal.as_ref() else {
            return;
        };

        // Floor on what this replica can be asked to hold before starting the view.
        // Entries at or below the snapshot watermark are compacted, so no repair puts
        // one back: demanding one parks the view change forever on an op already
        // applied and durable in the snapshot.
        let repair_floor = journal.handle().snapshot_op();
        let floor = ScanFloor {
            repair_floor,
            commit_min: consensus.commit_min(),
        };
        let missing = consensus.view_log_repair_op().or_else(|| {
            first_op_not_covered(&pending, floor, |op| {
                usize::try_from(op)
                    .ok()
                    .and_then(|slot| journal.handle().header(slot))
                    .map(|header| *header)
            })
        });

        let Some(missing_op) = missing else {
            // The journal covers the merged log, so a fetch armed before the
            // election is no longer needed. An install under the started view
            // would raise `commit_min` past the pipeline rebuilt below, and
            // nothing pops a head at or below it.
            self.abandon_metadata_fetch(consensus);
            let actions = consensus.start_pending_view(PlaneKind::Metadata);
            let (local_actions, wire_actions) = split_local_actions(actions);
            tracing::info!(
                target: "shard",
                shard = self.id,
                view = consensus.view(),
                op_head = pending.op_head,
                commit_max = pending.commit_max,
                "merged log is locally serveable; starting the view"
            );
            // Locals run BEFORE the persist await. `start_pending_view` has
            // already flipped this replica into a Normal primary, so yielding
            // with a still-empty pipeline lets a concurrent client submit mint
            // the next op below the inherited suffix, and the later rebuild
            // then pushes out of sequence. The locals must also survive a
            // failed persist, which fences only the wire sends.
            dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &local_actions).await;
            if metadata.persist_superblock_if_needed(consensus).await {
                dispatch_vsr_actions(consensus, metadata.journal.as_ref(), &wire_actions).await;
            }
            if local_actions
                .iter()
                .any(|action| matches!(action, VsrAction::CommitJournal))
                && !consensus.is_transferring()
            {
                let _: CommitWalkStop = metadata.commit_journal().await;
            }
            return;
        };

        if self.metadata_repair.borrow().is_some() {
            // Stream already running; the stall retry covers it drying up.
            return;
        }
        // Level-triggered, so it would re-arm against the head of the same source
        // list next tick -- including the sender that just answered `RangeEvicted`,
        // which is how the budget got spent. Once every sender has been asked and
        // charged, asking again is not progress; the view-change timeout is.
        //
        // Per view. A later view is a new merged log from a new quorum, so the
        // senders that refused this one say nothing about it.
        if self.metadata_repair_exhausted(consensus.view()) {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                missing_op,
                view = consensus.view(),
                "merged-log repair is out of retries for this view; not re-arming"
            );
            return;
        }
        let sources = view_repair_sources(consensus, missing_op);
        let Some(peer) = sources.first().copied() else {
            // The merge only returns a startable log when some replica offered each
            // body, so an empty source list means that offer was withdrawn (peer
            // restarted, or moved on). Let the view-change timeout escalate.
            tracing::warn!(
                target: "shard",
                shard = self.id,
                missing_op,
                "no replica offers op {missing_op} for the merged log; view change is stalled"
            );
            return;
        };

        tracing::info!(
            target: "shard",
            shard = self.id,
            missing_op,
            peer,
            to_op = pending.op_head,
            "repairing toward the merged log before starting the view"
        );
        self.arm_metadata_repair_session(consensus, peer, missing_op, pending.op_head)
            .await;
    }

    /// Mint a metadata repair session and send its first request.
    ///
    /// Three sites arm one (the view-change scan, the tail-repair funnel, the
    /// stall rotation). Keeping the invariant here -- fresh nonce, arming view,
    /// clock from zero, a `from_op` the retry can reopen at -- stops a re-arm from
    /// shipping a window its own retry cannot reproduce.
    ///
    /// Callers decide whether to arm; this decides what an armed session is.
    async fn arm_metadata_repair_session<P>(
        &self,
        consensus: &VsrConsensus<B, P>,
        peer: u8,
        from_op: u64,
        to_op: u64,
    ) where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
    {
        let nonce = iggy_common::random_id::get_uuid();
        *self.metadata_repair.borrow_mut() = Some(MetadataRepairSession {
            nonce,
            from_op,
            to_op,
            view: consensus.view(),
            peer,
            idle_ticks: 0,
            transfer_refused: false,
        });
        self.send_request_prepares(
            consensus,
            PreparesRequest {
                target: peer,
                nonce,
                from_op,
                to_op,
                namespace: consensus.group(),
                partition_incarnation: consensus.partition_incarnation(),
                held_below_hole: None,
            },
        )
        .await;
    }

    /// Start metadata tail journal-repair from `peer` when the commit walk
    /// gap-stopped below the known frontier.
    ///
    /// Every TAIL arming site funnels through here -- `StartView` adoption, the
    /// commit-heartbeat backstop, the state-transfer fallbacks, and
    /// `tick_metadata`'s gap detector -- so the guards below are what make the
    /// level-triggered one idempotent.
    ///
    /// It does not decide the merged-log sessions:
    /// [`Self::advance_pending_metadata_view`] arms them and
    /// [`Self::rotate_stalled_metadata_repair`] re-targets them. Those repair
    /// toward a parked merged log rather than the commit frontier, from a sender
    /// that named the op rather than the primary, so none of the guards below fit.
    /// All three share [`Self::arm_metadata_repair_session`].
    pub(super) async fn maybe_request_metadata_repair<P>(
        &self,
        consensus: &VsrConsensus<B, P>,
        peer: u8,
    ) where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        if !consensus.is_transferring()
            && consensus.view_log_unproven()
            && consensus.view_log_repair_op().is_none()
        {
            self.reconcile_metadata_view_divergence().await;
            if consensus.view_log_unproven() && consensus.view_log_repair_op().is_none() {
                return;
            }
        }
        // Never against self. A self-addressed `RequestPrepares` cannot be
        // delivered (the replica registry holds no entry for this node), and the
        // send fails AFTER the session is recorded, so the session would stand
        // forever: nothing advances `commit_min` to close it, the stall retry
        // re-sends to the same place, and `metadata_repair.is_some()` fences
        // every other arming site meanwhile.
        if peer == consensus.replica() {
            return;
        }
        // A kept prepare is not a gap, and a repair armed now would only
        // add frames to keep. The gap detector of the tick asks again once
        // the trim ended.
        if self.metadata_frames_wait_for_trim() {
            return;
        }
        if consensus.is_normal()
            && !consensus.is_transferring()
            && (consensus.commit_min() < consensus.commit_max() || consensus.view_log_unproven())
            && self.metadata_repair.borrow().is_none()
        {
            let from_op = consensus
                .view_log_repair_op()
                .unwrap_or_else(|| consensus.commit_min() + 1);
            let to_op = if consensus.view_log_unproven() {
                consensus
                    .sequencer()
                    .current_sequence()
                    .max(
                        consensus
                            .with_pending_view_log(|pending| pending.op_head)
                            .unwrap_or(0),
                    )
                    .max(from_op)
            } else {
                consensus.commit_max()
            };
            // Spent here rather than at the detector, so the edge-triggered
            // sites spend it too: an edge-armed repair that completes before
            // the next tick would otherwise leave the count saturated and hand
            // the next real gap an arm on its first tick.
            self.metadata_gap_ticks.set(0);
            tracing::info!(
                target: "shard",
                shard = self.id,
                from_op,
                to_op,
                peer,
                "metadata behind the group frontier; requesting repair"
            );
            self.arm_metadata_repair_session(consensus, peer, from_op, to_op)
                .await;
        }
    }

    pub(super) async fn apply_heartbeat(
        &self,
        consensus: &VsrConsensus<B>,
        header: &CommitEntry,
    ) -> CommitOutcome
    where
        B: MessageBus,
    {
        consensus.observe_primary(header.view, header.replica);
        if consensus.is_learner()
            && header.replica == consensus.primary_index(header.view)
            && (consensus.status() != Status::Normal || header.view > consensus.view())
        {
            // Each answer is a `StartView` of up to a whole suffix, so ask once
            // per retransmit interval, not once per heartbeat.
            let now = self.ticks();
            let due = self
                .learner_start_view_requested_at
                .borrow()
                .get(&header.group)
                .is_none_or(|sent| {
                    now.saturating_sub(*sent) >= consensus.request_start_view_ticks()
                });
            if due {
                let _: Option<u64> = self
                    .learner_start_view_requested_at
                    .borrow_mut()
                    .insert(header.group, now);
                let request =
                    request_start_view_message(consensus, consensus.view(), consensus.group());
                // A lost request is not sent again here: a later heartbeat of
                // the primary asks again once `request_start_view_ticks` passed.
                let _: Option<()> = consensus.send_to_member(header.replica, request).await.ok();
            }
            return CommitOutcome::Ignored;
        }
        if consensus.is_learner() {
            let _: Option<u64> = self
                .learner_start_view_requested_at
                .borrow_mut()
                .remove(&header.group);
        }
        consensus.handle_commit(header)
    }

    /// Answer a pull of the learner node `learner` at that node, for the
    /// metadata group or a partition group that stages it.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants, and a learner is served only the four requests \
                  named here; every other frame is logged and dropped"
    )]
    pub(crate) async fn on_learner_pull(&self, message: MessageBag, learner: u8)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        match message {
            MessageBag::RequestStateTransfer(ref request) => {
                self.on_request_state_transfer(request, TransferPeer::Learner(learner))
                    .await;
            }
            MessageBag::RequestStateChunk(ref request) => {
                self.on_request_state_chunk(request, TransferPeer::Learner(learner))
                    .await;
            }
            MessageBag::RequestPrepares(ref request) => {
                let _: Option<u64> = self
                    .serve_prepares(request, false, None, Some(learner))
                    .await;
            }
            MessageBag::RequestStartView(ref request) => {
                self.serve_learner_start_view(request, learner).await;
            }
            message => tracing::debug!(
                shard = self.id,
                learner,
                command = ?message.command(),
                "Node {learner} learns group {:#x}, which serves it no {:?}.",
                message.routing().1,
                message.command()
            ),
        }
    }

    /// Send `learner` the `StartView` of the current view once it is durable.
    async fn serve_learner_start_view(&self, request: &Message<RequestStartViewHeader>, learner: u8)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let header = *request.header();
        let planes = self.plane.inner();
        let namespace = IggyNamespace::from_raw(header.group);
        let (consensus, answer) = if let Some(consensus) = planes
            .0
            .consensus
            .as_ref()
            .filter(|group| group.group() == header.group)
        {
            if !consensus.is_primary() {
                return;
            }
            refresh_metadata_dvc_suffix(consensus, planes.0.journal.as_ref());
            let Some(answer) = consensus.learner_start_view(&header) else {
                return;
            };
            if !planes.0.persist_superblock_if_needed(consensus).await {
                return;
            }
            (consensus, answer)
        } else {
            let Some(partition) = planes.1.0.get_mut_by_ns(&namespace) else {
                return;
            };
            if !self.partition_incarnation_matches(
                partition,
                header.partition_incarnation,
                Command::RequestStartView,
            ) {
                return;
            }
            let consensus = partition.consensus();
            if !consensus.is_primary()
                || !consensus.is_normal()
                || consensus.log_view() != consensus.view()
                || partition.read_history_is_changing()
                || partition.requires_state_transfer()
            {
                return;
            }
            refresh_partition_dvc_suffix(partition);
            let Some(answer) = partition.consensus().learner_start_view(&header) else {
                return;
            };
            if !partition.persist_superblock_if_needed().await {
                return;
            }
            (partition.consensus(), answer)
        };
        if let VsrAction::SendStartView {
            view,
            op,
            commit,
            incarnation,
            group,
            suffix,
            ..
        } = answer
        {
            let frame =
                start_view_message(consensus, view, op, commit, incarnation, group, &suffix);
            // A lost `StartView` is not sent again here: the learner asks
            // again with its next `RequestStartView`.
            let _: Option<()> = self.bus.send_to_replica(learner, frame).await.ok();
        }
    }
}
