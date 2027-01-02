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
    IggyShard, PARTITION_REPAIRS_INFLIGHT_MAX, PARTITION_TRANSFERS_INFLIGHT_MAX,
    STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE, TRANSFER_REFUSALS_BEFORE_ESCALATION, next_transfer_peer,
    next_view_repair_peer, partition_applied_divergence, partition_missing_suffix_through,
    partition_repair_fetch_to_op, partition_view_divergence_from, pending_commit_max,
    reconcile_partition_view_divergence, transfer_offer_is_behind, transfer_rearm_backoff,
    view_repair_sources,
};

use crate::metadata_transfer::StateChunkRequest;
use crate::prepare_repair::PreparesRequest;
use crate::shards_table::ShardsTable;
#[cfg(feature = "simulator")]
use crate::transfer_history::InstallResult;
use crate::view_changes::drop_transfer_of_older_view;
use consensus::{
    ChunkProgress, Consensus, MetadataHandle, PartitionsHandle, Sequencer, StateArtifact,
    StateTransferStage,
};
use iggy_binary_protocol::{Command, StateChunkHeader, StateTransferTargetHeader};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::{IggyPartition, PartitionsConfig};

use partitions::state_transfer::{
    PartitionTransferSession, SpillError, SpilledSegment, StagedSegmentMeta, TransferArtifact,
};
use server_common::sharding::IggyNamespace;
use server_common::{Message, MessageBag};

/// What a complete partition transfer installs: the consumer offsets table,
/// the segment chain if the manifest held one, and the staged segments.
type VerifiedPartitionArtifacts = (Vec<u8>, Option<Vec<u8>>, Vec<StagedSegmentMeta>);

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Arm a fresh partition transfer session against `peer` and request its
    /// descriptor. A live journal gap can still heal while it waits for a slot.
    ///
    /// When [`PARTITION_TRANSFERS_INFLIGHT_MAX`] is reached, the receiver
    /// schedules a retry without charging the peer a failure.
    ///
    /// Refuses the same way while the partition is tiered and this node
    /// cannot read its object store: the peer sends stored segments as chain
    /// records alone, and this replica could not read them after the install.
    pub(super) async fn arm_partition_transfer(
        &self,
        partition: &mut IggyPartition<B, SB>,
        peer: u8,
    ) {
        if self.shutting_down.get() || partition.is_shutting_down() {
            return;
        }
        let partitions = self.plane.partitions();
        let namespace = IggyNamespace::from_raw(partition.consensus().group());
        let applied_frontier = self.plane.metadata().applied_frontier();
        if partition.transfer_reads_store() && !applied_frontier.tiered_storage_ready() {
            if partition.note_transfer_waits_for_store(true) {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = partition.consensus().group(),
                    peer,
                    "this node cannot read its object store, so the tiered partition waits for \
                     it before it requests a state transfer"
                );
            }
            partitions.yield_transfer_turn(namespace);
            partition.schedule_transfer_rearm(peer, self.repair_retry_ticks.get());
            return;
        }
        if partition.note_transfer_waits_for_store(false) {
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = partition.consensus().group(),
                peer,
                "this node can read its object store, so the tiered partition requests its \
                 state transfer"
            );
        }
        partition.set_transfer(None);
        let slot = if partition.requires_state_transfer() {
            let Some(node) = partition.consensus().members().node(peer) else {
                partition.transfer_rearm = None;
                partition.consensus().begin_view_probe();
                return;
            };
            partitions.try_recovery_slot(PARTITION_TRANSFERS_INFLIGHT_MAX, node, namespace)
        } else {
            partitions.try_transfer_slot(PARTITION_TRANSFERS_INFLIGHT_MAX)
        };
        let Some(slot) = slot else {
            let consensus = partition.consensus();
            if partition
                .transfer_rearm
                .is_none_or(|pending| pending.peer != peer)
            {
                let delay = if partition.requires_state_transfer() {
                    0
                } else {
                    self.repair_retry_ticks.get()
                };
                partition.schedule_transfer_rearm(peer, delay);
            } else if !partition.requires_state_transfer()
                && consensus.state_transfer_stage() == StateTransferStage::AwaitingTarget
            {
                // Live prepares can still fill the gap while this retry keeps its turn.
                consensus.set_state_transfer_stage(StateTransferStage::Idle);
            }
            self.note_transfer_slot_deferral(partition);
            return;
        };
        if partition.consensus().state_transfer_stage() == StateTransferStage::Idle {
            partition.consensus().begin_state_transfer_await();
        }
        #[cfg(not(feature = "simulator"))]
        let nonce = iggy_common::random_id::get_uuid();
        #[cfg(feature = "simulator")]
        let nonce = self
            .transfer_history
            .get()
            .map_or_else(iggy_common::random_id::get_uuid, |history| {
                history.start(partition, peer)
            });
        partition.transfer_rearm = None;
        partition.set_repair(None);
        partition.restart_repair_budget();
        partition.set_transfer(Some(partitions::state_transfer::PartitionTransferSession {
            nonce,
            peer,
            commit_op: 0,
            offer_view: 0,
            artifacts: Vec::new(),
            target_accepted: false,
            hash_seals: false,
            idle_ticks: 0,
            spill: None,
            scan: None,
            seed: None,
            pulled_len: 0,
            slot,
        }));
        self.send_request_state_transfer(partition.consensus(), peer, nonce)
            .await;
    }

    pub(super) fn note_transfer_slot_deferral(&self, partition: &mut IggyPartition<B, SB>) {
        if let Some(pending) = &mut partition.transfer_rearm
            && !pending.slot_deferred
        {
            pending.slot_deferred = true;
            let peer = pending.peer;
            self.metrics.record_transfer_slot_deferral();
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace_raw = partition.consensus().group(),
                peer,
                cap = PARTITION_TRANSFERS_INFLIGHT_MAX,
                "Waiting for a local transfer slot or source."
            );
        }
    }

    /// Reserve room for what the reuse scan left to pull, `false` when the arm was put off.
    pub(super) fn reserve_transfer_staging(
        &self,
        partition: &mut IggyPartition<B, SB>,
        namespace: u64,
    ) -> bool {
        let Some(session) = partition.transfer() else {
            return false;
        };
        let buffer_limit = self
            .partition_artifact_len_max
            .get()
            .saturating_add(Self::CONSUMER_OFFSETS_ARTIFACT_LEN_MAX)
            .saturating_add(partitions::segment_chain::CHAIN_ARTIFACT_LEN_MAX);
        if session.reserve_missing(buffer_limit) {
            return true;
        }
        #[cfg(feature = "simulator")]
        if let Some(history) = self.transfer_history.get() {
            history.record_staging_refusal(session.staging_bytes());
        }
        let peer = session.peer;
        tracing::info!(
            shard = self.id,
            namespace_raw = namespace,
            peer,
            missing_len = session.missing_len(),
            "The partition transfer awaits staging capacity on this node."
        );
        partition.schedule_transfer_rearm(peer, self.repair_retry_ticks.get());
        false
    }

    /// Arm partition journal repair when this replica is lagging its group
    /// and nothing else is recovering it. The idempotence guards mirror
    /// `maybe_request_metadata_repair`: no-op unless Normal, not
    /// transferring, behind the frontier, and no session live.
    /// Open a journal-repair session against `peer`, if this partition needs
    /// one and the shard has room for it. `true` when a session was recorded.
    ///
    /// THE funnel: the tick sweep and the four edge-triggered sites
    /// (`StartView` adoption, the commit heartbeat, the post-transfer tail, the
    /// post-repair walk) all arrive here, so the concurrency ceiling and the
    /// debounce reset live here rather than in any one caller. A node-wide view
    /// change drives `on_start_view` for every group at once, which is exactly
    /// the burst the sweep's own rate cap would not see.
    pub(super) async fn maybe_request_partition_repair(
        &self,
        partition: &mut IggyPartition<B, SB>,
        peer: u8,
    ) -> bool
    where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        // A scheduled transfer re-arm owns recovery, as at the gap detector and
        // the floor-refused arm: it exists because repair could not fill the
        // gap, and frames that a session journals above the gap meanwhile only
        // wait for the install to wipe them.
        if !partition.consensus().is_normal()
            || partition.consensus().is_transferring()
            || partition.transfer_rearm.is_some()
            || partition.repair().is_some()
            || partition.view_truncation_pending()
        {
            return false;
        }
        if partition.consensus().view_log_unproven()
            && partition.consensus().view_log_repair_op().is_none()
        {
            let pending = partition.consensus().pending_view_log();
            // Truncation below only reaches ops above the applied floor.
            if let Some((diverged_op, agreed_op)) = pending
                .as_ref()
                .and_then(|pending| partition_applied_divergence(partition, pending))
            {
                self.resync_diverged_partition(
                    IggyNamespace::from_raw(partition.consensus().group()),
                    partition,
                    diverged_op,
                    agreed_op,
                );
                return false;
            }
            if partition.has_io_dispatcher()
                && let Some(from_op) = partition_view_divergence_from(partition, pending.as_ref())
            {
                partition.defer_view_truncation(from_op..=u64::MAX, Vec::new(), Some(peer));
                return false;
            }
            reconcile_partition_view_divergence(self.id, partition, pending.as_ref()).await;
            if partition.view_truncation_pending()
                || (partition.consensus().view_log_unproven()
                    && partition.consensus().view_log_repair_op().is_none())
            {
                return false;
            }
        }
        let consensus = partition.consensus();
        // Read, never scanned: the tally is republished by each sweep (see
        // `tick_partitions`), so it is at worst one tick stale, which is all a
        // concurrency ceiling needs. Callers here hold a `&mut` to one
        // partition, so a scan over the plane would alias it.
        if self.partition_repairs_inflight.get() >= PARTITION_REPAIRS_INFLIGHT_MAX {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace_raw = consensus.group(),
                peer,
                "partition repair not armed: shard is at its live-session ceiling"
            );
            return false;
        }
        // Never against self. The session is recorded below BEFORE the send,
        // and a self-addressed `RequestPrepares` cannot be delivered (the
        // replica registry holds no entry for this node), so the session would
        // stand forever: `repair_finished` needs a `commit_min` only the reply
        // can advance, the stall retry re-sends to the same peer, and
        // `repair.is_some()` fences every other arming site meanwhile.
        if peer == consensus.replica() {
            return false;
        }
        // The window ends at the group head when suffix bodies are missing,
        // not at the commit point. A backup that adopted a StartView holds
        // suffix HEADERS above `commit_max` whose bodies it may never have
        // received: its ack for them is withheld until the body is journaled,
        // and the primary's retransmit is dropped by the backup gap check
        // because adoption already advanced the sequencer to the head. With a
        // commit-bounded window nothing ever delivers those bodies, the
        // primary cannot gather quorum for the suffix, and the group wedges
        // one op below its head with the client write never confirmed.
        let commit_to_op = consensus.commit_max();
        let commit_lag = consensus.commit_min() < commit_to_op;
        let head = consensus.sequencer().current_sequence();
        if !commit_lag && head <= commit_to_op && !consensus.view_log_unproven() {
            return false;
        }
        let missing_suffix = partition_missing_suffix_through(partition);
        // Fetch the adopted suffix even while committed operations lag. Later
        // live prepares can advance the head while an adopted body is missing.
        let Some(fetch_to_op) = consensus
            .view_log_repair_op()
            .map(|_| head.max(commit_to_op))
            .or_else(|| {
                partition_repair_fetch_to_op(consensus.commit_min(), commit_to_op, missing_suffix)
            })
        else {
            return false;
        };
        // A resident window may only be waiting for persistence or a bounded commit walk.
        if !consensus.view_log_unproven()
            && partition
                .log
                .journal()
                .inner
                .repaired_window_shape(consensus.commit_min(), fetch_to_op)
                .complete
        {
            return false;
        }
        self.arm_partition_repair_session(partition, peer, commit_to_op, fetch_to_op)
            .await;
        true
    }

    /// Mint a repair session for the window from the next op the partition
    /// needs up to `fetch_to_op`, and send its first request to `peer`. The
    /// caller checked that the window is missing and that the shard has room
    /// for one more session.
    async fn arm_partition_repair_session(
        &self,
        partition: &mut IggyPartition<B, SB>,
        peer: u8,
        commit_to_op: u64,
        fetch_to_op: u64,
    ) where
        B: MessageBus,
    {
        let consensus = partition.consensus();
        let nonce = iggy_common::random_id::get_uuid();
        // A held run above `commit_min` waits only for the commit walk.
        let from_op = consensus.view_log_repair_op().unwrap_or_else(|| {
            if partition.repair_skips_held_ops() {
                partition.held_through() + 1
            } else {
                consensus.commit_min() + 1
            }
        });
        // Spent here for the same reason the ceiling is: the four edge-triggered
        // sites never touch it, so a short edge-armed repair would leave the
        // count saturated and hand the next real gap an arm on its first tick.
        partition.gap_ticks.set(0);
        self.partition_repairs_inflight
            .set(self.partition_repairs_inflight.get() + 1);
        partition.set_repair(Some(partitions::RepairSession {
            nonce,
            view: consensus.view(),
            from_op,
            commit_to_op,
            fetch_to_op,
            floor: None,
            peer,
            idle_ticks: 0,
            floor_pulled_from: 0,
            requested_from: Some(from_op),
        }));
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = partition.consensus().group(),
            from_op,
            commit_to_op,
            fetch_to_op,
            peer,
            "partition behind the group frontier; requesting repair"
        );
        let to_op = partition.repair_request_to_op(from_op, fetch_to_op);
        self.send_request_prepares(
            partition.consensus(),
            PreparesRequest {
                target: peer,
                nonce,
                from_op,
                to_op,
                namespace: partition.consensus().group(),
                partition_incarnation: partition.created_revision(),
                held_below_hole: partition.note_requested_ops(from_op, to_op),
            },
        )
        .await;
    }

    /// Request the op the view-log proof names once it climbed above the one the
    /// live session last asked for. The walk runs downward, so it climbs only after
    /// everything below is held and nothing of that request is still in flight.
    /// `RepairDone` pulls the same op, but a body that lands after its `RepairDone`
    /// moves the proof when nothing is left to notice, and the op would wait out
    /// the retry timer.
    pub(super) async fn request_moved_proof_op(&self, partition: &mut IggyPartition<B, SB>)
    where
        B: MessageBus,
    {
        let Some(proof_op) = partition.consensus().view_log_repair_op() else {
            return;
        };
        let next = partition
            .repair_mut()
            .filter(|live| proof_op > live.from_op)
            .map(|live| {
                live.from_op = proof_op;
                live.requested_from = Some(proof_op);
                (live.peer, live.nonce, live.fetch_to_op)
            });
        let Some((peer, nonce, to_op)) = next else {
            return;
        };
        partition.note_repair_request();
        self.send_request_prepares(
            partition.consensus(),
            PreparesRequest {
                target: peer,
                nonce,
                from_op: proof_op,
                to_op,
                namespace: partition.consensus().group(),
                partition_incarnation: partition.created_revision(),
                held_below_hole: partition.note_requested_ops(proof_op, to_op),
            },
        )
        .await;
    }

    /// Partition twin of [`Self::retarget_metadata_repair`]: re-request the
    /// window from the view's primary after a repaired prepare the view log does
    /// not vouch for.
    pub(super) async fn retarget_partition_repair(&self, partition: &mut IggyPartition<B, SB>)
    where
        B: MessageBus,
    {
        let consensus = partition.consensus();
        let primary = consensus.primary_index(consensus.view());
        if !consensus.is_normal() || primary == consensus.replica() {
            return;
        }
        let from_op = consensus
            .view_log_repair_op()
            .unwrap_or_else(|| consensus.commit_min() + 1);
        let Some(replaced) = partition
            .repair()
            .copied()
            .filter(|session| session.peer != primary)
        else {
            return;
        };
        let (nonce, to_op) = (iggy_common::random_id::get_uuid(), replaced.fetch_to_op);
        // A session of its own: what the replaced peer served, how long it
        // took and the floor it compacted to say nothing about the primary. A
        // floor kept from that peer would turn the repair into a transfer.
        partition.set_repair(Some(partitions::RepairSession {
            peer: primary,
            nonce,
            from_op,
            requested_from: Some(from_op),
            idle_ticks: 0,
            floor: None,
            floor_pulled_from: 0,
            ..replaced
        }));
        tracing::warn!(
            target: "shard",
            shard = self.id,
            namespace_raw = partition.consensus().group(),
            primary,
            from_op,
            to_op,
            "partition repair served a prepare the view log does not vouch for; re-requesting \
             the window from the primary"
        );
        self.send_request_prepares(
            partition.consensus(),
            PreparesRequest {
                target: primary,
                nonce,
                from_op,
                to_op,
                namespace: partition.consensus().group(),
                partition_incarnation: partition.created_revision(),
                held_below_hole: partition.note_requested_ops(from_op, to_op),
            },
        )
        .await;
    }

    /// Repair a primary-elect's merged log before it starts the view.
    ///
    /// Sibling of [`Self::maybe_request_partition_repair`], which refuses outside
    /// `Normal` because its window comes from the live commit frontier. This window
    /// comes from the parked merged log, so it runs in `ViewChange` for the replica
    /// that parked it. Without it the coverage scan in
    /// [`Self::advance_pending_partition_view`] reports an op that nothing fetches.
    /// The sweep's gap detector also requires `probe.normal`, so only the view
    /// change timeout moves the replica.
    ///
    /// `avoid` is the peer a stall just gave up on, so rotation lands on a
    /// different sender instead of the head of the same list.
    pub(super) async fn request_partition_view_repair(
        &self,
        partition: &mut IggyPartition<B, SB>,
        from_op: u64,
        to_op: u64,
        avoid: Option<u8>,
    ) where
        B: MessageBus,
    {
        if partition.repair().is_some() || from_op > to_op {
            return;
        }
        if self.partition_repairs_inflight.get() >= PARTITION_REPAIRS_INFLIGHT_MAX {
            return;
        }
        let consensus = partition.consensus();
        let sources = view_repair_sources(consensus, from_op);
        let Some(peer) = next_view_repair_peer(&sources, avoid) else {
            // Nobody else named this op. The view-change timeout escalates;
            // re-arming the same silent sender would pin the scan behind a
            // session for nothing.
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = consensus.group(),
                from_op,
                to_op,
                "no replica offers op {from_op} for the merged partition log; view change is \
                 stalled"
            );
            return;
        };
        let nonce = iggy_common::random_id::get_uuid();
        let namespace = consensus.group();
        let view = consensus.view();
        self.partition_repairs_inflight
            .set(self.partition_repairs_inflight.get() + 1);
        partition.set_repair(Some(partitions::RepairSession {
            nonce,
            view,
            from_op,
            // Merged-log numbers, not the live frontier: `commit_to_op` is what
            // the walk must reach to finish the session, `fetch_to_op` the head
            // the view will announce.
            commit_to_op: pending_commit_max(consensus),
            fetch_to_op: to_op,
            floor: None,
            peer,
            idle_ticks: 0,
            floor_pulled_from: 0,
            requested_from: Some(from_op),
        }));
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace,
            from_op,
            to_op,
            peer,
            "repairing toward the merged partition log before starting the view"
        );
        self.send_request_prepares(
            partition.consensus(),
            PreparesRequest {
                target: peer,
                nonce,
                from_op,
                to_op,
                namespace,
                partition_incarnation: partition.created_revision(),
                held_below_hole: partition.note_requested_ops(from_op, to_op),
            },
        )
        .await;
    }

    /// Receiver side of a partition descriptor: accept the manifest, adopt
    /// any reusable staged segments from an earlier attempt, and start
    /// pulling, or fall back to journal repair when the peer cannot serve.
    pub(super) async fn on_partition_state_transfer_target(
        &self,
        msg: &Message<StateTransferTargetHeader>,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
        M: StreamsFrontend,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        let Some(partition) = planes
            .1
            .0
            .get_mut_by_ns(&IggyNamespace::from_raw(header.group))
        else {
            return;
        };
        if !self.partition_incarnation_matches(
            partition,
            header.partition_incarnation,
            Command::StateTransferTarget,
        ) {
            return;
        }
        // The peer id reaches `next_transfer_peer`'s ring arithmetic through the
        // re-arm below, so it is validated before anything uses it.
        if !self.member_is_known(
            partition.consensus().replica_count(),
            header.replica,
            "StateTransferTarget",
        ) {
            return;
        }
        // Ahead of the deferral, which cancels a planned primary transfer: a
        // descriptor of no session changes nothing.
        let session_matches = partition
            .transfer()
            .is_some_and(|session| session.nonce == header.nonce);
        if !session_matches {
            return;
        }
        // A pull that holds every byte waits only for its install and asks
        // its donor for nothing meanwhile, so a descriptor that still arrives
        // is a late answer to an earlier renewal. A refusal or a rebuilt
        // offer would throw the pull away, though the install checks each
        // artifact against the accepted manifest. A pull whose offer an older
        // view served is dropped on adoption or before its install.
        if partition
            .transfer()
            .is_some_and(PartitionTransferSession::holds_every_artifact)
        {
            return;
        }
        if partition.history_is_busy() {
            self.defer_partition_transfer_target(partition, msg, &header)
                .await;
            return;
        }
        // Offers only: a refusal is sent by whoever was asked, primary or not,
        // and stamps the sender's own view, which climbs alone while it lags.
        if header.available == 1 {
            partition
                .consensus()
                .observe_primary(header.view, header.replica);
        }
        if header.available == 0 {
            self.on_partition_transfer_refused(partition, &header).await;
            return;
        }
        if partition
            .transfer()
            .is_some_and(|session| session.target_accepted)
        {
            // A crossed stall-retry descriptor: first-wins already served the
            // same offer, and re-accepting would discard in-flight progress
            // and re-run the staging scan for nothing. Ahead of the freshness
            // check: a repeat stamps the donor's progress now, which can trail
            // what a newer primary told this node, and the offer it repeats
            // passed that check when it was accepted.
            self.on_repeated_partition_offer(partition, msg, &header)
                .await;
            return;
        }
        if self
            .refuse_untrusted_partition_offer(partition, &header)
            .await
        {
            return;
        }
        let Some(entries) = self.decoded_partition_manifest(msg, &header) else {
            return;
        };
        let scan = partition.begin_reuse_scan(&entries);
        let Some(session) = partition.transfer_mut() else {
            return;
        };
        session.target_accepted = true;
        session.hash_seals = entries
            .iter()
            .any(|entry| entry.kind == consensus::artifact_kind::SEGMENT_CHAIN);
        session.commit_op = header.commit_op;
        session.offer_view = header.view;
        session.scan = Some(scan);
        // No reservation here: the manifest's total is bounded only by
        // `PARTITION_TRANSFER_TOTAL_LEN_MAX` (1 TiB), so reserving every
        // artifact up front is an eager address-space commit of the whole
        // manifest -- times the in-flight cap -- which turns fatal under strict
        // overcommit, `RLIMIT_AS`, or cgroup accounting, and contradicts the
        // session's own promise to bound receiver memory to ONE in-flight
        // artifact. Artifacts that the reuse scan adopts would also be
        // reserved and then overwritten with `Staged`, making the retry path's
        // reservation pure waste. `append_chunk` reserves the declared length on
        // an artifact's FIRST chunk instead, and only ever for the artifact the
        // cursor is actually pulling.
        session.artifacts = entries
            .iter()
            .map(|&entry| {
                TransferArtifact::Pending(consensus::ArtifactProgress {
                    entry,
                    buf: Vec::new(),
                })
            })
            .collect();
        session.idle_ticks = 0;
        #[cfg(feature = "simulator")]
        if let Some(mut record) = self.transfer_record(partition) {
            record.accepted_target = Some(header.commit_op);
        }
        let consensus = partition.consensus();
        if consensus.state_transfer_stage() == consensus::StateTransferStage::AwaitingTarget {
            consensus.set_state_transfer_stage(consensus::StateTransferStage::Fetching);
        }
        self.on_partition_transfer_progress(header.group).await;
    }

    /// Holds a descriptor until the partition's history writes land. The pull
    /// keeps asking for chunks meanwhile, and a donor that swapped the
    /// accepted offer serves them from its new one, so a repeat of that offer
    /// restarts the pull at once. A repeat is settled here either way: held,
    /// it would take the place of a refusal from the same donor in the same
    /// view that waits already.
    async fn defer_partition_transfer_target(
        &self,
        partition: &mut IggyPartition<B, SB>,
        msg: &Message<StateTransferTargetHeader>,
        header: &StateTransferTargetHeader,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        if header.available == 1
            && partition
                .transfer()
                .is_some_and(|session| session.target_accepted)
        {
            partition
                .consensus()
                .observe_primary(header.view, header.replica);
            self.on_repeated_partition_offer(partition, msg, header)
                .await;
            return;
        }
        partition.defer_view_transition(MessageBag::StateTransferTarget(msg.clone()));
    }

    /// A repeat of the offer that the session accepted. A donor that lost
    /// that offer, to a restart or a removal of its segments, builds another
    /// under the same nonce, and a chunk request names only a position in the
    /// manifest. Pulling on would mix the bytes of both offers and charge the
    /// donor for the failed checksum, so a repeat that names other artifacts
    /// restarts the pull from the same donor without a charge.
    async fn on_repeated_partition_offer(
        &self,
        partition: &mut IggyPartition<B, SB>,
        msg: &Message<StateTransferTargetHeader>,
        header: &StateTransferTargetHeader,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        let swapped = self
            .decoded_partition_manifest(msg, header)
            .is_some_and(|entries| {
                partition
                    .transfer()
                    .is_some_and(|session| session.pulls_other_artifacts(&entries))
            });
        if !swapped {
            return;
        }
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = header.group,
            peer = header.replica,
            "the donor repeated an accepted partition offer with other artifacts; \
             restarting the pull"
        );
        self.rearm_partition_transfer_after_refusal(partition, header.replica, false)
            .await;
    }

    /// The peer refused the descriptor: schedule a re-arm. A transient refusal
    /// charges nothing and stays on the peer while it is the hinted primary;
    /// a hard refusal charges a transfer failure and rotates to the next peer.
    async fn on_partition_transfer_refused(
        &self,
        partition: &mut IggyPartition<B, SB>,
        header: &StateTransferTargetHeader,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        // A refusal the peer marked transient (its offer build is still
        // flushing or hashing, which is routine under produce load) must
        // not charge the consecutive-failure count:
        // that count is reset only by a completed install, so ten routine
        // refusals pin the re-arm backoff at its 1024x ceiling while nothing
        // else recovers the partition -- repair keeps hitting the refused
        // floor and will not arm while a re-arm is pending. A hard refusal
        // (unreadable segment, failed flush) still charges.
        let transient = header.unavailable_transient == 1;
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = header.group,
            peer = header.replica,
            transient,
            "partition transfer peer cannot serve; backing off before re-arming"
        );
        if transient {
            // Keep asking the refusing peer only while it is the primary
            // this replica last heard from: only the primary serves, and its
            // partial offer-build progress is memoized per node. The
            // refusal's own view proves nothing, since a lagging replica
            // stamps a view that climbed alone.
            let is_hinted_primary = partition.consensus().primary_hint() == Some(header.replica);
            self.rearm_partition_transfer_after_refusal(
                partition,
                header.replica,
                !is_hinted_primary,
            )
            .await;
        } else {
            self.abandon_or_rearm_partition_transfer(partition, header.replica)
                .await;
        }
    }

    /// Refuse an offer whose `commit_op` exceeds the sender's own commit
    /// frontier, that comes from a replica behind this one, or that the
    /// install would refuse for its view, and schedule the re-arm. Returns
    /// `true` when it refused the offer.
    async fn refuse_untrusted_partition_offer(
        &self,
        partition: &mut IggyPartition<B, SB>,
        header: &StateTransferTargetHeader,
    ) -> bool
    where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        // The serving replica's own progress, carried by every descriptor: an
        // offer from a replica that knows LESS than this one does is the phantom
        // view-0 primary signature (a group whose directory vanished boots
        // `init()`, comes up Normal at view 0, and an empty log is trivially
        // caught up). Installing it would unlink a chain this replica already
        // holds; nonce match alone cannot tell the two apart.
        let local_view = partition.consensus().view();
        let local_log_view = partition.consensus().log_view();
        let local_commit_max = partition.consensus().commit_max();
        // `commit_op` past the sender's OWN `commit_max` is self-contradictory:
        // the offer cannot be built past the frontier its builder had. Nothing
        // downstream bounds it above -- the install only refuses values BELOW
        // the local floor, and the offsets-artifact cross-check compares two
        // numbers the same peer chose -- so without this a peer offering
        // `commit_op = u64::MAX` drives this replica's commit floor, sequencer
        // and `commit_max` there and it reports itself fully committed.
        if header.commit_op > header.commit_max {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                peer = header.replica,
                serving_commit_op = header.commit_op,
                serving_commit_max = header.commit_max,
                "refusing a partition transfer offer whose commit_op exceeds the sender's \
                 own commit frontier"
            );
            self.abandon_or_rearm_partition_transfer(partition, header.replica)
                .await;
            return true;
        }
        if transfer_offer_is_behind(
            header.view,
            header.commit_max,
            local_log_view,
            local_commit_max,
        ) {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                peer = header.replica,
                serving_view = header.view,
                serving_commit_max = header.commit_max,
                local_view,
                local_log_view,
                local_commit_max,
                "refusing a partition transfer offer from a replica behind this one"
            );
            // ALWAYS rotate: this refusal is evidence about the peer, not about
            // its timing, so re-asking it is the one thing that cannot help.
            self.rearm_partition_transfer_after_refusal(partition, header.replica, true)
                .await;
            return true;
        }
        // The install would refuse it after the whole pull, so the reuse scan
        // and the download never start.
        if partition.offer_predates_acked_view(header.view) {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                peer = header.replica,
                serving_view = header.view,
                local_view,
                "refusing a partition transfer offer that a view older than one this replica \
                 voted in served"
            );
            self.rearm_partition_transfer_after_refusal(partition, header.replica, true)
                .await;
            return true;
        }
        false
    }

    /// The manifest of an offered partition descriptor, or `None` when it does
    /// not decode, names an unknown artifact kind, or exceeds a cap.
    fn decoded_partition_manifest(
        &self,
        msg: &Message<StateTransferTargetHeader>,
        header: &StateTransferTargetHeader,
    ) -> Option<Vec<StateArtifact>> {
        let manifest_bytes =
            &msg.as_slice()[size_of::<StateTransferTargetHeader>()..header.size as usize];
        let entries = match consensus::decode_state_manifest(manifest_bytes) {
            Ok(entries) => entries,
            Err(error) => {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    %error,
                    "partition transfer manifest rejected"
                );
                return None;
            }
        };
        // Saturating: 65k entries of hostile lengths must refuse, not
        // overflow-panic the debug-build sum before the cap check fires.
        let total_len = entries
            .iter()
            .fold(0u64, |total, entry| total.saturating_add(entry.len));
        // Per-KIND ceilings: only SEGMENT_LOG artifacts spill to disk as
        // they complete, so anything else accumulates whole in memory and
        // must be bounded by what its decoder could ever accept, not by the
        // segment cap. An unknown kind is refused here rather than pulled:
        // the install cannot represent it anyway.
        let kind_capped = entries.iter().all(|entry| match entry.kind {
            consensus::artifact_kind::SEGMENT_LOG => {
                entry.len <= self.partition_artifact_len_max.get()
            }
            consensus::artifact_kind::CONSUMER_OFFSETS => {
                entry.len <= Self::CONSUMER_OFFSETS_ARTIFACT_LEN_MAX
            }
            consensus::artifact_kind::SEGMENT_CHAIN => {
                entry.len <= partitions::segment_chain::CHAIN_ARTIFACT_LEN_MAX
            }
            _ => false,
        });
        if !kind_capped || total_len > Self::PARTITION_TRANSFER_TOTAL_LEN_MAX {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                total_len,
                "partition transfer manifest exceeds artifact caps; refusing descriptor"
            );
            return None;
        }
        Some(entries)
    }

    /// Receive one partition chunk; spill a completed segment artifact, and
    /// on the last artifact verify + install + hand the tail to repair.
    pub(super) async fn on_partition_state_chunk(&self, msg: &Message<StateChunkHeader>)
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        M: StreamsFrontend,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        let Some(partition) = planes
            .1
            .0
            .get_mut_by_ns(&IggyNamespace::from_raw(header.group))
        else {
            return;
        };
        if !self.partition_incarnation_matches(
            partition,
            header.partition_incarnation,
            Command::StateChunk,
        ) {
            return;
        }
        {
            let Some(session) = partition.transfer_mut() else {
                return;
            };
            if session.nonce != header.nonce || !session.target_accepted {
                return;
            }
            // The sender too, not the nonce alone. The other three
            // partition-transfer handlers all validate theirs; this one
            // authenticated payload bytes by a 128-bit capability only, which
            // is thin but real once a peer has seen one frame -- a rotated-away
            // peer still holds the nonce until the session is re-minted. Its
            // own `if` because folded into the condition above, clippy's
            // `suspicious_operation_groupings` reads the operand asymmetry as a
            // typo and proposes a `header.peer` that does not exist.
            if session.peer != header.replica {
                return;
            }
            if session.spill.is_some() {
                return;
            }
            let payload = &msg.as_slice()[size_of::<StateChunkHeader>()..header.size as usize];
            if !consensus::append_chunk(
                &mut session.artifacts,
                header.artifact,
                header.offset,
                payload,
            ) {
                return;
            }
            session.idle_ticks = 0;
            session.pulled_len += payload.len() as u64;
            #[cfg(feature = "simulator")]
            if let Some(mut record) = self.transfer_record(partition) {
                record.fetched_bytes += payload.len() as u64;
            }
            self.metrics
                .record_partition_state_chunk_received(payload.len() as u64);
        }
        partition.note_transfer_progress();
        self.on_partition_transfer_progress(header.group).await;
    }

    /// Drive an in-flight partition transfer: spill newly completed segment
    /// artifacts, request the next missing chunk, or -- with everything
    /// complete -- install and hand the tail to journal repair.
    pub(super) async fn on_partition_transfer_progress(&self, namespace: u64)
    where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        let planes = self.plane.inner();
        let config = planes.1.0.config().clone();
        let target_namespace = IggyNamespace::from_raw(namespace);
        let Some(partition) = planes.1.0.get_mut_with_remote(&target_namespace) else {
            return;
        };
        if self.shutting_down.get() || partition.is_shutting_down() {
            return;
        }
        // Stage/session desync bail: the probe-exhausted election fallback in
        // core/consensus clears the stage without being able to reach this
        // session; completing into an illegal Idle -> Installing transition
        // would assert. Detect the out-from-under abandon and drop the
        // session here (staging files are KEPT for reuse).
        if partition.consensus().state_transfer_stage() != consensus::StateTransferStage::Fetching {
            if partition.transfer().is_some() {
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace,
                    "partition state transfer was abandoned out from under its session; dropping it"
                );
                partition.set_transfer(None);
            }
            return;
        }
        let Some(entry_session) = partition.transfer() else {
            return;
        };
        if !entry_session.target_accepted {
            return;
        }
        // The reuse scan writes the staging names that a spill writes, so
        // nothing spills or installs before it lands.
        if self.drive_reuse_scan(partition, namespace) {
            return;
        }
        let landed_spill = partition.transfer_mut().and_then(|session| {
            let spill = session.spill.as_ref()?;
            let result = spill.work.result.borrow_mut().take()?;
            let artifact = spill.artifact;
            let seeded = spill.seeded;
            session.spill = None;
            Some((artifact, seeded, session.peer, result))
        });
        if let Some((index, seeded, peer, result)) = landed_spill {
            if self
                .land_partition_spill(partition, namespace, index, seeded, peer, result)
                .await
            {
                return Box::pin(self.on_partition_transfer_progress(namespace)).await;
            }
            return;
        }
        let Some(spill_session) = partition.transfer() else {
            return;
        };

        if spill_session.spill.is_some() {
            return;
        }

        // Spill any segment artifact that just completed, freeing its buffer.
        let spill_candidate =
            spill_session
                .artifacts
                .iter()
                .enumerate()
                .find_map(|(index, artifact)| {
                    artifact
                        .pending()
                        .is_some_and(|progress| {
                            progress.entry.kind == consensus::artifact_kind::SEGMENT_LOG
                                && progress.complete()
                        })
                        .then_some(index)
                });
        if let Some(index) = spill_candidate {
            begin_partition_segment_spill(partition, index);
            return;
        }

        let Some(session) = partition.transfer() else {
            return;
        };
        let all_done = session.artifacts.iter().all(ChunkProgress::complete);
        if !all_done {
            self.request_pending_partition_chunk(namespace).await;
            return;
        }

        if partition.history_is_busy() {
            partition.notify_io();
            return;
        }
        if drop_transfer_of_older_view(self.id, partition, transfer_peer_of_view(partition)) {
            return;
        }

        self.install_pulled_partition_transfer(partition, namespace, &config)
            .await;
    }

    /// Apply the result of a segment spill that finished: stage the verified
    /// segment, or let the artifact pull again from its first byte when the
    /// local prefix did not match, or re-arm the transfer when the segment
    /// failed validation. Returns `true` when the transfer goes on and must be
    /// driven again.
    async fn land_partition_spill(
        &self,
        partition: &mut IggyPartition<B, SB>,
        namespace: u64,
        index: usize,
        seeded: bool,
        peer: u8,
        result: Result<SpilledSegment, SpillError>,
    ) -> bool
    where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        match result {
            Ok(spilled) => {
                let meta = partition.accept_transfer_segment_spill(spilled);
                if let Some(session) = partition.transfer_mut() {
                    session
                        .slot
                        .staged(meta.size.saturating_add(meta.index_size));
                    session.artifacts[index] = TransferArtifact::Staged(meta);
                    #[cfg(feature = "simulator")]
                    if let Some(mut record) = self.transfer_record(partition) {
                        record.spilled(seeded);
                    }
                }
                true
            }
            // The local prefix is not a prefix of the offered segment. The
            // spill took the buffer, so the artifact pulls again from its
            // first byte, and nothing about the peer is charged.
            Err(partitions::state_transfer::SpillError::ManifestChecksum { .. }) if seeded => {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace,
                    artifact = index,
                    "the local segment prefix does not match the offered artifact, \
                     so the pull fetches the whole artifact"
                );
                true
            }
            Err(reason) => {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace,
                    artifact = index,
                    %reason,
                    "partition transfer segment failed validation at spill"
                );
                self.abandon_or_rearm_partition_transfer(partition, peer)
                    .await;
                false
            }
        }
    }

    /// Take the complete session, verify its artifacts and install them, or
    /// re-arm the transfer when they fail verification. With an I/O
    /// dispatcher the install is queued and finishes later; without one it
    /// runs here and hands the tail to journal repair.
    async fn install_pulled_partition_transfer(
        &self,
        partition: &mut IggyPartition<B, SB>,
        namespace: u64,
        config: &PartitionsConfig,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        // Everything present: verify + decode the offsets artifact, install.
        let Some(session) = partition.take_transfer() else {
            return;
        };
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace,
            artifacts = session.artifacts.len(),
            pulled_len = session.pulled_len,
            partition_io_wait_depth = self.partition_io.wait_depth(),
            "partition transfer pulled every artifact"
        );
        // The installed history can start below the start this voter
        // reported, so the report goes before the install can.
        self.retract_retention_start(IggyNamespace::from_raw(namespace), partition);
        let commit_op = session.commit_op;
        let peer = session.peer;
        let Some((offsets_bytes, chain_bytes, staged)) =
            self.verified_partition_artifacts(namespace, commit_op, session.artifacts)
        else {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace,
                "partition transfer artifacts failed verification; refusing install"
            );
            self.abandon_or_rearm_partition_transfer(partition, peer)
                .await;
            return;
        };
        partition
            .consensus()
            .set_state_transfer_stage(consensus::StateTransferStage::Installing);
        #[cfg(feature = "simulator")]
        if let Some(history) = self.transfer_history.get()
            && let Some(mut record) =
                history.record(namespace, partition.consensus().node_id(), session.nonce)
        {
            record.install = Some(InstallResult::Installing);
        }
        let outcome = if partition.has_io_dispatcher() {
            match partition.queue_state_transfer_install_with_chain(
                commit_op,
                staged,
                &offsets_bytes,
                chain_bytes.as_deref(),
                peer,
            ) {
                Ok(()) => {
                    partition.hold_install_slot(session.slot);
                    return;
                }
                Err(error) => Err(error),
            }
        } else {
            partition
                .install_state_transfer_with_chain(
                    config,
                    commit_op,
                    staged,
                    &offsets_bytes,
                    chain_bytes.as_deref(),
                )
                .await
        };
        self.finish_partition_install(namespace, peer, outcome)
            .await;
    }

    /// Check the artifacts of a complete transfer: keep the staged segments,
    /// and take exactly one offsets table and at most one segment chain that
    /// pass their checksums. `None` when an artifact is damaged, of an unknown
    /// kind or a duplicate, the offsets table is missing, or its frontier
    /// disagrees with `commit_op`.
    fn verified_partition_artifacts(
        &self,
        namespace: u64,
        commit_op: u64,
        artifacts: Vec<TransferArtifact>,
    ) -> Option<VerifiedPartitionArtifacts> {
        let mut offsets_bytes: Option<Vec<u8>> = None;
        let mut offsets_frontier: Option<u64> = None;
        let mut chain_bytes: Option<Vec<u8>> = None;
        let mut damaged = false;
        let mut staged = Vec::new();
        for artifact in artifacts {
            let progress = match artifact {
                TransferArtifact::Staged(meta) => {
                    staged.push(meta);
                    continue;
                }
                TransferArtifact::Pending(progress) => progress,
            };
            match progress.entry.kind {
                consensus::artifact_kind::CONSUMER_OFFSETS
                    if consensus::verify_state_artifact(&progress.entry, &progress.buf) =>
                {
                    // Exactly one offsets table per manifest; a second one is
                    // a peer bug and is refused, never last-wins.
                    if offsets_bytes.is_some() {
                        damaged = true;
                    } else {
                        offsets_frontier = Some(progress.entry.frontier);
                        offsets_bytes = Some(progress.buf);
                    }
                }
                consensus::artifact_kind::SEGMENT_CHAIN
                    if consensus::verify_state_artifact(&progress.entry, &progress.buf) =>
                {
                    if chain_bytes.is_some() {
                        damaged = true;
                    } else {
                        chain_bytes = Some(progress.buf);
                    }
                }
                // An unknown kind is refused, never skipped: skipping would
                // install a state this build cannot fully represent.
                _ => damaged = true,
            }
        }
        // Free self-consistency check on a durable input: the builder sets the
        // descriptor's `commit_op` and the offsets artifact's frontier from ONE
        // binding, and `commit_op` goes on to drive `set_commit_floor`,
        // `set_sequence`, `advance_commit_max` and the reported
        // `applied_commit_op`, while nothing else ever reads that frontier back.
        if let Some(frontier) = offsets_frontier
            && frontier != commit_op
        {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace,
                commit_op,
                offsets_frontier = frontier,
                "descriptor commit_op disagrees with its offsets artifact frontier; \
                 refusing the install"
            );
            damaged = true;
        }
        let offsets_bytes = offsets_bytes.filter(|_| !damaged)?;
        Some((offsets_bytes, chain_bytes, staged))
    }

    pub(super) async fn finish_partition_install(
        &self,
        namespace: u64,
        peer: u8,
        outcome: Result<
            partitions::state_transfer::PartitionInstallOutcome,
            partitions::state_transfer::PartitionInstallError,
        >,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        let partitions = self.plane.partitions();
        let config = partitions.config().clone();
        let Some(partition) = partitions.get_mut_by_ns(&IggyNamespace::from_raw(namespace)) else {
            return;
        };
        let consensus = partition.consensus();
        consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
        #[cfg(feature = "simulator")]
        if let Some(history) = self.transfer_history.get() {
            let applied_op = outcome.is_ok().then(|| consensus.commit_min());
            history.finish(consensus, peer, applied_op);
        }
        match outcome {
            Ok(outcome) => {
                // The installed chain can start below the committed delete
                // watermark, and only the reconciler trims to it.
                let _: bool = self
                    .reconcile_needed
                    .borrow_mut()
                    .insert(IggyNamespace::from_raw(namespace));
                partition.note_transfer_progress();
                partition.note_transfer_installed();
                partition.transfer_rearm = None;
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace,
                    applied_commit_op = outcome.applied_commit_op,
                    "partition state transfer installed; handing tail to journal repair"
                );
                partition.commit_journal(&config).await;
                let _: bool = self.maybe_request_partition_repair(partition, peer).await;
            }
            Err(
                error @ partitions::state_transfer::PartitionInstallError::ConvergeFailed {
                    frontier,
                    ..
                },
            ) => {
                // The partition holds no serviceable segment chain and its
                // next append or poll would panic the shard. Fence exactly
                // this group (a failed converge sweep can leave strays that
                // `build_partition_fresh` would never clear and the boot
                // contiguity guard would then trip on). The reconciler
                // re-materialises a fresh partition from committed metadata;
                // its first repair floor refusal re-arms a transfer, which
                // re-seeds the offset frontier from the offsets artifact.
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace,
                    %error,
                    "partition unserviceable after failed install; fencing it for rebuild"
                );
                // Served state first: the quarantine below moves the chain
                // those offers and cached payloads describe into `.fenced.N`,
                // and a requester holding one would otherwise pull bytes that
                // no longer exist.
                self.drop_partition_transfer_state(IggyNamespace::from_raw(namespace), partition);
                self.fence_partition_for_rebuild(
                    IggyNamespace::from_raw(namespace),
                    partition,
                    frontier,
                );
            }
            Err(error) => {
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace,
                    %error,
                    "partition state transfer install failed; scheduling a re-arm"
                );
                self.abandon_or_rearm_partition_transfer(partition, peer)
                    .await;
            }
        }
    }

    /// Charge one transfer failure and schedule a backed-off re-arm against
    /// the NEXT peer in the ring. Immediate same-peer retries were a
    /// failure amplifier: a deterministic local failure (ENOSPC, an
    /// undecodable artifact) re-ran the full pull -- including the serving
    /// primary's whole-segment reads -- at network round-trip rate, and the
    /// generation-keyed budget never exhausted on a committing cluster.
    /// Journal repair does not run meanwhile: the re-arm owns recovery (see
    /// [`Self::maybe_request_partition_repair`]).
    pub(super) async fn abandon_or_rearm_partition_transfer(
        &self,
        partition: &mut IggyPartition<B, SB>,
        peer: u8,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        let failures = partition.record_transfer_failure();
        let after_ticks = transfer_rearm_backoff(self.repair_retry_ticks.get(), failures);
        self.schedule_partition_transfer_rearm(partition, peer, failures, after_ticks, true)
            .await;
    }

    /// Re-arm after a refusal the serving peer marked TRANSIENT: schedule the
    /// next attempt on a flat interval and charge nothing.
    ///
    /// "The peer's offer build is still flushing or hashing" is the common case
    /// under produce load, and `transfer_failures` is reset only by a completed
    /// install, so charging it turns a transient into a stall measured in re-arm
    /// ceilings: nothing else recovers the partition meanwhile, since repair
    /// keeps hitting the refused floor and will not arm while a re-arm is
    /// pending.
    ///
    /// `rotate` belongs to the CALLER because the two refusal sites mean
    /// opposite things by it. A peer saying "not right now" is the node that
    /// would otherwise serve, so staying on it is right. This replica refusing
    /// a descriptor from a peer that knows LESS than it does is the one case
    /// where the peer is provably the wrong one, and rotating is the whole
    /// remedy: a restarted primary comes back at `commit_max = 0` (the
    /// partition journal is memory-only), so a rejoining backup would otherwise
    /// pin itself to it at a flat interval until the group's next election.
    async fn rearm_partition_transfer_after_refusal(
        &self,
        partition: &mut IggyPartition<B, SB>,
        peer: u8,
        rotate: bool,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        // A transient refusal keeps a flat interval, even on a slow offer build.
        let after_ticks = self.repair_retry_ticks.get();
        let refusals = partition.record_transfer_refusal();
        self.metrics.record_partition_transfer_refusal();
        if refusals >= TRANSFER_REFUSALS_BEFORE_ESCALATION
            && refusals.is_multiple_of(TRANSFER_REFUSALS_BEFORE_ESCALATION)
        {
            // Deliberately not phrased as "not rejoining": a serving primary
            // building a large offer refuses one round per budget slice, so a
            // healthy multi-GiB rejoin reaches this count while progressing
            // normally. The descriptor carries no reason code, so this side
            // cannot tell the two apart; the serving node's own logs can.
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace_raw = partition.consensus().group(),
                peer,
                refusals,
                "partition state transfer has been refused {refusals} times in a row; the peer \
                 may be building a large offer or rate-limiting concurrent transfers, or it may \
                 be unable to serve at all -- check its logs before intervening"
            );
        }
        let previous = if !rotate && refusals > 1 {
            partition.take_transfer().map(|session| session.slot)
        } else {
            None
        };
        self.schedule_partition_transfer_rearm(partition, peer, 0, after_ticks, rotate)
            .await;
        if let Some(previous) = previous {
            self.plane.partitions().reserve_recovery_retry(
                partition,
                &previous,
                STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE,
            );
        } else if !rotate && let Some(rearm) = &mut partition.transfer_rearm {
            rearm.priority = true;
        }
    }

    /// Drop the session, pick the next peer, and schedule the re-arm; shared by
    /// the charged and uncharged paths.
    ///
    /// `rotate` is false where the refusing peer is the only one that could
    /// have served: only the primary serves, so rotating off it asks a backup
    /// that can answer nothing but another refusal, and the serving side's
    /// partial offer-build progress is memoized PER NODE, so the round spent on
    /// the backup also advances no hashing.
    async fn schedule_partition_transfer_rearm(
        &self,
        partition: &mut IggyPartition<B, SB>,
        peer: u8,
        failures: u32,
        after_ticks: u32,
        rotate: bool,
    ) where
        B: MessageBus + 'static,
    {
        let consensus = partition.consensus();
        let next_peer = if rotate {
            consensus.forget_primary(peer);
            next_transfer_peer(
                consensus.replica(),
                peer,
                consensus.replica_count(),
                consensus.primary_hint(),
            )
        } else {
            peer
        };
        tracing::info!(
            target: "shard",
            shard = self.id,
            namespace_raw = partition.consensus().group(),
            failures,
            next_peer,
            after_ticks,
            "partition transfer did not land; scheduling a re-arm"
        );
        partition.schedule_transfer_rearm(next_peer, after_ticks);
        let config = self.plane.partitions().config().clone();
        partition.commit_journal(&config).await;
    }

    /// Ask for the next missing partition chunk (first unspilled, incomplete
    /// artifact in manifest order).
    ///
    /// LOCKSTEP by design: one chunk in flight, re-driven per reply, so transfer
    /// throughput is `state_chunk_len_max / RTT` -- roughly 26 MB/s at a 10 ms
    /// link, about 41 s for a 1 GiB segment. `state_chunk_len_max` only clamps
    /// downward, so no operator knob raises that ceiling; it is worth knowing
    /// when sizing `segment.size` and retention, since rejoin time scales with
    /// retained bytes per partition. A small in-flight window would lift it, but
    /// it has to grow `[partition] transfer_served_cache_bytes_max` in step -- that
    /// budget is sized for exactly the concurrent lockstep pulls the in-flight
    /// cap allows.
    pub(super) async fn request_pending_partition_chunk(&self, namespace: u64)
    where
        B: MessageBus,
    {
        let planes = self.plane.inner();
        let chunk_len_max = self.state_chunk_len_max() as u64;
        let Some(partition) = planes
            .1
            .0
            .get_mut_by_ns(&IggyNamespace::from_raw(namespace))
        else {
            return;
        };
        if partition
            .transfer()
            .is_some_and(|session| session.spill.is_some())
        {
            return;
        }
        if self.drive_reuse_scan(partition, namespace) || partition.drive_prefix_seed() {
            return;
        }
        let request = partition.transfer_mut().and_then(|session| {
            if !session.target_accepted {
                return None;
            }
            let (index, offset, len) =
                consensus::next_pending_chunk(&session.artifacts, chunk_len_max)?;
            // The serving offer ages from the last chunk that it served, and
            // the bound on local work counts the same span.
            session.idle_ticks = 0;
            Some((session.nonce, session.peer, index, offset, len))
        });
        let consensus_ids = {
            let consensus = partition.consensus();
            (
                consensus.cluster(),
                consensus.replica(),
                consensus.members(),
            )
        };
        if let Some((nonce, peer, artifact, offset, len)) = request
            && let Some(node) = consensus_ids.2.node(peer)
        {
            #[cfg(feature = "simulator")]
            if let Some(mut record) = self.transfer_record(partition) {
                record.request(artifact, offset, len);
            }
            self.send_request_state_chunk(StateChunkRequest {
                cluster: consensus_ids.0,
                self_id: consensus_ids.1,
                node,
                nonce,
                namespace,
                partition_incarnation: partition.created_revision(),
                configuration_epoch: partition.consensus().configuration_epoch(),
                artifact,
                offset,
                len,
            })
            .await;
        }
    }
}

/// Start the spill of the completed segment artifact `index`: hand its
/// buffer, with the local prefix seeded for it, to a spill and record the spill
/// on the session.
fn begin_partition_segment_spill<B, SB>(partition: &mut IggyPartition<B, SB>, index: usize)
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let (entry, bytes, prefix) = {
        let Some(session) = partition.transfer_mut() else {
            return;
        };
        let prefix = match session.seed.take() {
            Some(partitions::state_transfer::PrefixSeed::Seeded { artifact, prefix })
                if artifact as usize == index =>
            {
                Some(prefix)
            }
            seed => {
                session.seed = seed;
                None
            }
        };
        let Some(progress) = session.artifacts[index].pending_mut() else {
            return;
        };
        let bytes = std::mem::take(&mut progress.buf);
        (progress.entry, bytes, prefix)
    };
    let seeded = prefix.is_some();
    let work = partition.begin_transfer_segment_spill(&entry, bytes, prefix);
    if let Some(session) = partition.transfer_mut() {
        session.idle_ticks = 0;
        session.spill = Some(partitions::state_transfer::SegmentSpill {
            artifact: index,
            seeded,
            work,
        });
    }
}

/// Where a pull that an older view served starts again: the primary of this
/// replica's view, or the donor of the pull when this replica is that
/// primary's candidate, as it asks no transfer of itself. An adoption moves
/// the re-arm to the primary that starts the view.
fn transfer_peer_of_view<B, SB>(partition: &IggyPartition<B, SB>) -> u8
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    let primary = consensus.primary_index(consensus.view());
    if primary == consensus.replica() {
        partition.transfer().map_or(primary, |session| session.peer)
    } else {
        primary
    }
}
