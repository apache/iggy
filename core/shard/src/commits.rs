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
    IggyShard, MetadataStm, commit_batch, dispatch_partition_wire_actions,
    refresh_metadata_dvc_suffix, refresh_partition_dvc_suffix, respond_start_view,
    split_local_actions,
};
use partitions::IggyPartition;
use partitions::state_transfer::TransferPeer;
use server_common::sharding::METADATA_GROUP;

use crate::primary_rebalance::NodeHandoffState;
use crate::served_reads::{LandedRead, ServedReadKey};
use crate::shards_table::ShardsTable;
use crate::vsr_dispatch::{dispatch_partition_journal_actions, dispatch_vsr_actions};
use crate::{MAX_PARKED_BYTES, MAX_PARKED_VOTES, ParkedVote, parked_footprint};
use consensus::{
    BackupPrefix, CommitOutcome, Consensus, MetadataHandle, PartitionsHandle, PlaneKind,
    ReplicaSet, ReplicationProgress, ReplicationStats, Sequencer, Status, VsrConsensus,
    unmounted_storage_view_reply,
};
use iggy_binary_protocol::{
    Command, CommitEntry, CommitHeader, CommitReplyEntry, CommitReplyHeader, ConsensusHeader,
    DoViewChangeHeader, PrepareHeader, PrepareProgressHeader, RequestPreparesHeader,
    RequestStartViewHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle, stop_on_poisoned_journal};
use message_bus::MessageBus;
use metadata::CommitWalkStop;
use metadata::impls::metadata::StreamsFrontend;
use server_common::sharding::IggyNamespace;
use server_common::{Message, MessageBag};

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Handle each entry of a Commit batch alone. A bad entry does not stop
    /// the other entries.
    pub(super) async fn on_commit(&self, msg: &Message<CommitHeader>)
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
        T: ShardsTable,
    {
        let Some(entries) =
            commit_batch::verified_entries::<_, CommitEntry>(msg, msg.header().checksum_body)
        else {
            return;
        };
        let sender = msg.header().replica;
        let node = self.node_handoff_state();
        for entry in &entries {
            self.on_commit_entry(entry, sender, node).await;
        }
    }

    async fn on_commit_entry(&self, header: &CommitEntry, sender: u8, node: NodeHandoffState)
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
        T: ShardsTable,
    {
        let header = *header;
        let planes = self.plane.inner();

        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
            self.on_metadata_commit_entry(consensus, &header, sender)
                .await;
            return;
        }

        let config = planes.1.0.config();
        let Some(partition) = self.resolve_partition_target(
            &planes.1.0,
            header.group,
            header.partition_incarnation,
            header.view,
            header.replica,
            Command::Commit,
        ) else {
            return;
        };
        let consensus = partition.consensus();
        if !self.batch_entry_is_bound(
            consensus,
            sender,
            header.replica,
            header.configuration_epoch,
        ) {
            return;
        }
        // Ahead of `handle_commit`: a replica whose view climbed through
        // elections nobody joined drops the real primary's lower-view
        // heartbeats there, and they are how it learns whom to repair from.
        let outcome = self.apply_heartbeat(consensus, &header).await;
        if let Some(reply) = outcome.reply(&header) {
            if partition.persist_superblock_if_needed().await {
                commit_batch::queue_commit_reply(
                    &self.reply_outbox,
                    consensus,
                    &reply,
                    node.partition_reply_flags(partition),
                );
            } else {
                partition.defer_wire_actions(vec![reply]);
            }
        }
        match outcome {
            CommitOutcome::Advanced => {
                if !partition.consensus().is_transferring() {
                    partition.commit_journal(config).await;
                    // Same-view late-joiner backstop: a lagging backup drops
                    // out-of-order prepares silently, and this arms its
                    // repair before the debounce of the gap sweep runs out.
                    // If the primary compacted past the gap, repair answers
                    // RangeEvicted and the refusal path converts to transfer.
                    if !self.leaves_gap_to_sweep(
                        IggyNamespace::from_raw(header.group),
                        partition,
                        node.overloaded,
                    ) {
                        let _: bool = self
                            .maybe_request_partition_repair(partition, header.replica)
                            .await;
                    }
                }
            }
            CommitOutcome::RespondStartView => {
                // Durable-before-send, as the metadata arm above: the StartView
                // advertises this replica's current view. Withhold on failure;
                // the stale peer keeps heartbeating, so it re-triggers once a
                // later persist succeeds.
                if !partition.requires_state_transfer()
                    && partition.persist_superblock_if_needed().await
                {
                    refresh_partition_dvc_suffix(partition);
                    respond_start_view::<B, _, MJ>(consensus).await;
                }
            }
            CommitOutcome::Accepted | CommitOutcome::Ignored => {}
        }
    }

    async fn on_metadata_commit_entry(
        &self,
        consensus: &VsrConsensus<B>,
        header: &CommitEntry,
        sender: u8,
    ) where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
        T: ShardsTable,
    {
        let planes = self.plane.inner();
        if !self.batch_entry_is_bound(
            consensus,
            sender,
            header.replica,
            header.configuration_epoch,
        ) {
            if header.configuration_epoch > consensus.configuration_epoch() {
                self.request_metadata_cut_history(consensus, sender).await;
            }
            return;
        }
        // Ahead of `handle_commit`, which drops a lower-view heartbeat from
        // the real primary once this replica's view climbed alone.
        let outcome = self.apply_heartbeat(consensus, header).await;
        if let Some(reply) = outcome.reply(header) {
            {
                let mut pending = self.pending_metadata_reply.borrow_mut();
                if pending
                    .as_ref()
                    .is_none_or(|held| reply.supersedes_commit_reply(held))
                {
                    *pending = Some(reply);
                }
            }
            if planes.0.persist_superblock_if_needed(consensus).await {
                self.queue_metadata_commit_reply(consensus);
            }
        }
        match outcome {
            CommitOutcome::Advanced => {
                // Mid-transfer the pre-install STM must not walk: the snapshot
                // being installed already contains those ops. `commit_max`
                // still advanced inside `handle_commit`, so the post-install
                // repair targets the right frontier.
                if !consensus.is_transferring() {
                    let _: CommitWalkStop = planes.0.commit_journal().await;
                    self.maybe_request_metadata_repair(consensus, header.replica)
                        .await;
                }
            }
            CommitOutcome::RespondStartView => {
                // Durable-before-send: the StartView advertises this replica's
                // current view, so persist before answering, as the view-change
                // dispatch gate does. Withhold on failure; the stale peer keeps
                // heartbeating, so it re-triggers once the tick persists.
                if planes.0.persist_superblock_if_needed(consensus).await {
                    refresh_metadata_dvc_suffix(consensus, planes.0.journal.as_ref());
                    respond_start_view::<B, _, MJ>(consensus).await;
                }
            }
            CommitOutcome::Accepted | CommitOutcome::Ignored => {}
        }
    }

    pub(super) fn queue_metadata_commit_reply(&self, consensus: &VsrConsensus<B>) {
        if let Some(reply) = self.pending_metadata_reply.take() {
            commit_batch::queue_commit_reply(
                &self.reply_outbox,
                consensus,
                &reply,
                self.node_handoff_state().metadata_reply_flags(),
            );
        }
    }

    /// Whether the commit heartbeat leaves the gap of `partition` to the
    /// debounced gap sweep. The primary paces its prepares to a backup that
    /// falls behind but not its commits, so an overloaded node hears of each
    /// op long before the op leaves its own inbox. While its prepares still
    /// arrive in order, or while the primary still probes it and so replays
    /// what it lacks, a repair would fetch the same ops a second time, and
    /// the sweep restarts its debounce for as long as that lasts.
    fn leaves_gap_to_sweep(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        node_overloaded: bool,
    ) -> bool {
        (node_overloaded && partition.receives_prepares_in_order())
            || self
                .plane
                .partitions()
                .primary_replays_missing_ops(namespace, partition)
    }

    /// Count each valid entry of a reply batch. An invalid entry does not stop
    /// the other entries.
    pub(super) fn on_commit_reply(&self, msg: &Message<CommitReplyHeader>)
    where
        B: MessageBus + 'static,
        M: StreamsFrontend,
        T: ShardsTable,
    {
        let Some(entries) =
            commit_batch::verified_entries::<_, CommitReplyEntry>(msg, msg.header().checksum_body)
        else {
            return;
        };
        let planes = self.plane.inner();
        let sender = msg.header().replica;
        let answers_wanted = self.heartbeat_answers_wanted();
        for entry in &entries {
            if entry.validate().is_err() {
                continue;
            }
            if let Some(consensus) = &planes.0.consensus
                && consensus.group() == entry.group
            {
                if !self.batch_entry_is_bound(
                    consensus,
                    sender,
                    entry.replica,
                    entry.configuration_epoch,
                ) {
                    continue;
                }
                consensus.handle_commit_reply(entry);
            } else if let Some(partition) = self.resolve_partition_target(
                &planes.1.0,
                entry.group,
                entry.partition_incarnation,
                entry.view,
                entry.replica,
                Command::CommitReply,
            ) {
                let consensus = partition.consensus();
                if !self.batch_entry_is_bound(
                    consensus,
                    sender,
                    entry.replica,
                    entry.configuration_epoch,
                ) {
                    continue;
                }
                let namespace = IggyNamespace::from_raw(entry.group);
                let awaits_lease = self.holds_reads(namespace) && !consensus.has_quorum_lease();
                consensus.handle_commit_reply(entry);
                if awaits_lease && consensus.has_quorum_lease() {
                    self.release_settled_reads(namespace);
                }
                if answers_wanted
                    && consensus.is_primary()
                    && consensus.is_normal()
                    && entry.view == consensus.view()
                    && let Some(node) = consensus.members().node(entry.replica)
                {
                    self.note_heartbeat_answer(node, entry);
                }
            }
        }
    }

    /// Send each peer node every Commit queued for it, in as few frames as
    /// `[message_bus] max_message_size` allows: the receiving transport closes
    /// the replica link on a larger frame. Each group then records whether its
    /// send reached a connected link.
    pub(crate) async fn flush_commit_outbox(&self)
    where
        B: MessageBus,
    {
        let Some(batches) = self.commit_outbox.take() else {
            return;
        };
        let tick = self.shard_ticks.get();
        debug_assert_ne!(
            self.last_commit_flush_tick.replace(Some(tick)),
            Some(tick),
            "shard {} sent two Commit batches in shard tick {tick}",
            self.id
        );
        let frame_entries =
            commit_batch::entries_per_frame::<CommitEntry>(self.bus_max_message_size.get());
        for (peer, peer_queue) in batches.peers {
            self.note_heartbeats_sent(peer, &peer_queue);
            for frame in peer_queue.chunks(frame_entries) {
                let entries: Vec<CommitEntry> = frame.iter().map(|queued| queued.entry).collect();
                let Some(message) =
                    commit_batch::encode_commit_batch(batches.cluster, batches.sender, &entries)
                else {
                    continue;
                };
                let sent = self
                    .bus
                    .send_to_replica(peer, message.into_generic().into_frozen())
                    .await;
                if sent.is_ok() {
                    self.metrics.record_commit_batch_sent(entries.len());
                }
                let planes = self.plane.inner();
                for queued in frame {
                    let group = queued.entry.group;
                    if let Some(consensus) = &planes.0.consensus
                        && consensus.group() == group
                    {
                        consensus.record_member_send(queued.member, &sent);
                    } else if let Some(partition) =
                        planes.1.0.get_by_ns(&IggyNamespace::from_raw(group))
                    {
                        partition
                            .consensus()
                            .record_member_send(queued.member, &sent);
                    }
                }
            }
        }
    }

    /// Send each peer node its queued replies, in as few frames as
    /// `[message_bus] max_message_size` allows. A frame that fails to send is
    /// dropped: the next Commit from the primary brings a new reply.
    pub(crate) async fn flush_reply_outbox(&self)
    where
        B: MessageBus,
    {
        let Some(batches) = self.reply_outbox.take() else {
            return;
        };
        let frame_entries =
            commit_batch::entries_per_frame::<CommitReplyEntry>(self.bus_max_message_size.get());
        for (peer, entries) in batches.peers {
            for frame in entries.chunks(frame_entries) {
                let Some(message) =
                    commit_batch::encode_commit_reply_batch(batches.cluster, batches.sender, frame)
                else {
                    continue;
                };
                match self
                    .bus
                    .send_to_replica(peer, message.into_generic().into_frozen())
                    .await
                {
                    Ok(()) => self.metrics.record_commit_reply_batch_sent(frame.len()),
                    Err(error) => {
                        tracing::debug!(target: "shard", shard = self.id, peer, "reply batch dropped: {error}");
                    }
                }
            }
        }
    }

    /// `RequestStartView` probe from a restarted peer: the probed group's
    /// current primary answers with a `StartView`; a probe from the replica
    /// that IS the current primary-by-index makes backups elect immediately,
    /// and one from a newer view makes the primary lead the group up to it
    /// (the consensus handler decides; everyone else stays silent).
    pub(super) async fn on_request_start_view(&self, msg: &Message<RequestStartViewHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
            refresh_metadata_dvc_suffix(consensus, planes.0.journal.as_ref());
            let actions = consensus.handle_request_start_view(PlaneKind::Metadata, &header);
            self.fence_rebalance_authority_after_consensus(
                consensus,
                Command::RequestStartView,
                header.view,
            );
            let (local_actions, wire_actions) = split_local_actions(actions);
            dispatch_vsr_actions(consensus, planes.0.journal.as_ref(), &local_actions).await;
            if planes.0.persist_superblock_if_needed(consensus).await {
                dispatch_vsr_actions(consensus, planes.0.journal.as_ref(), &wire_actions).await;
            }
            return;
        }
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
            Command::RequestStartView,
        ) {
            return;
        }
        let probed = partition.consensus();
        // A probe from a newer view moves the group, so it waits for the
        // history like any other view change.
        let serving_primary = probed.is_primary()
            && probed.is_normal()
            && probed.log_view() == probed.view()
            && header.view <= probed.view()
            && !partition.read_history_is_changing();
        if partition.history_is_busy() && !serving_primary {
            partition.defer_view_transition(MessageBag::RequestStartView(msg.clone()));
            return;
        }
        refresh_partition_dvc_suffix(partition);
        let consensus = partition.consensus();
        let actions = consensus.handle_request_start_view(PlaneKind::Partitions, &header);
        let (local_actions, wire_actions) = split_local_actions(actions);
        // Locals go to the partition dispatcher ONLY: `RebuildPipeline`
        // executes there (`dispatch_vsr_actions` bails on `journal: None`)
        // and `CommitJournal` is a no-op in both.
        dispatch_partition_journal_actions(consensus, partition, &local_actions).await;
        // Wire to BOTH, like every other partition site: the journal
        // dispatcher owns SendPrepareOk and the debug durable-before-send
        // tripwire, and skipping it would drop both silently the day this
        // handler emits one.
        dispatch_partition_wire_actions::<B, _, MJ, _>(consensus, partition, wire_actions).await;
    }

    pub(super) async fn on_prepare_progress(&self, msg: &Message<PrepareProgressHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm + StreamsFrontend,
    {
        let header = *msg.header();
        if matches!(
            header.kind,
            PrepareProgressHeader::RECOVERY_PROBE | PrepareProgressHeader::RECOVERY_REPLY
        ) {
            self.on_storage_view(&header).await;
            return;
        }
        let planes = self.plane.inner();
        let (consensus, progress, probed_partition) = if let Some(consensus) = &planes.0.consensus
            && consensus.group() == header.group
        {
            if header.kind == PrepareProgressHeader::REPLY {
                let _: Option<ReplicationProgress> = consensus.handle_prepare_progress(&header);
                return;
            }
            if !planes.0.persist_superblock_if_needed(consensus).await {
                return;
            }
            let ready = consensus.is_normal()
                && !consensus.is_transferring()
                && !consensus.has_untrusted_log()
                && consensus.history_certified();
            let mut received = consensus.commit_min();
            if ready && let Some(journal) = &planes.0.journal {
                let journal = journal.handle();
                stop_on_poisoned_journal(journal);
                while received < consensus.sequencer().current_sequence() {
                    let next = received + 1;
                    let Ok(index) = usize::try_from(next) else {
                        break;
                    };
                    if !consensus.view_log_entry_proven(next) || journal.header(index).is_none() {
                        break;
                    }
                    received = next;
                }
            }
            // The metadata walk has no durability test, so one value is both prefixes.
            let prefix = BackupPrefix {
                held_op: received,
                received_op: received,
            };
            (consensus, ready.then_some(prefix), None)
        } else {
            let Some(partition) = planes.1.0.get_by_ns(&IggyNamespace::from_raw(header.group))
            else {
                return;
            };
            let consensus = partition.consensus();
            if header.kind == PrepareProgressHeader::REPLY {
                if let Some(progress) = consensus.handle_prepare_progress(&header) {
                    partition.advance_transfer_tail(
                        TransferPeer::Member(header.replica),
                        progress,
                        self.ticks(),
                    );
                }
                return;
            }
            if !partition.persist_superblock_if_needed().await {
                return;
            }
            let (progress, probed) = partition_probe_progress(partition);
            (consensus, progress, probed)
        };
        if header.kind != PrepareProgressHeader::PROBE
            || header.nonce == 0
            || header.cluster != consensus.cluster()
            || header.view != consensus.view()
            || header.partition_incarnation != consensus.partition_incarnation()
            || header.replica != consensus.primary_index(consensus.view())
            || header.replica == consensus.replica()
        {
            return;
        }
        if consensus.is_learner() && !self.learner_probe_matches_active_move(&header, consensus) {
            return;
        }
        if consensus.is_normal() && !consensus.is_transferring() {
            consensus.advance_commit_max(header.commit_op);
        }
        let reply = Self::prepare_progress_reply(consensus, header, progress);
        // A lost reply is not sent again here: the primary keeps its
        // checkpoint and sends the probe again with the same nonce.
        let sent = consensus
            .send_to_member(header.replica, reply.into_generic().into_frozen())
            .await
            .is_ok();
        // The primary replays only past a held prefix that reached it.
        if let Some(partition) = probed_partition {
            let held_op = progress
                .filter(|_| sent && partition.consensus().view() == header.view)
                .map(|prefix| prefix.held_op);
            planes.1.0.note_primary_probe_answer(
                IggyNamespace::from_raw(header.group),
                partition,
                held_op,
            );
        }
    }

    fn learner_probe_matches_active_move(
        &self,
        header: &PrepareProgressHeader,
        consensus: &VsrConsensus<B>,
    ) -> bool
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm + StreamsFrontend,
    {
        header.observed_op != 0
            && self.plane.inner().0.mux_stm.streams().read(|state| {
                state
                    .cluster
                    .moves
                    .get(&header.observed_op)
                    .is_some_and(|record| {
                        record.is_active()
                            && record.namespace == header.group
                            && record.partition_incarnation == consensus.partition_incarnation()
                            && record.source.epoch == consensus.configuration_epoch()
                            && 1u32
                                .checked_shl(u32::from(consensus.node_id()))
                                .is_some_and(|bit| record.incoming_nodes() & bit != 0)
                    })
            })
    }

    fn prepare_progress_reply(
        consensus: &VsrConsensus<B>,
        header: PrepareProgressHeader,
        progress: Option<BackupPrefix>,
    ) -> Message<PrepareProgressHeader> {
        Message::<PrepareProgressHeader>::new(size_of::<PrepareProgressHeader>()).transmute_header(
            |_, reply: &mut PrepareProgressHeader| {
                *reply = header;
                reply.replica = consensus.replica();
                reply.configuration_epoch = consensus.configuration_epoch();
                reply.kind = PrepareProgressHeader::REPLY;
                reply.ready = u8::from(progress.is_some());
                let prefix = progress.unwrap_or_default();
                reply.held_op = prefix.held_op;
                reply.received_op = prefix.received_op;
                reply.seal();
            },
        )
    }

    async fn on_storage_view(&self, header: &PrepareProgressHeader)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let Some(consensus) = self.group_consensus(header.group) else {
            if let Some((members, view)) = self.refused_copy_members(header) {
                self.answer_storage_view_unmounted(header, members, view)
                    .await;
            }
            return;
        };
        consensus.note_retired_nodes(self.bus.retired_nodes());
        self.note_retirement_frame(consensus, header);
        let reply = consensus.handle_storage_view(header);
        let reregistered = consensus.take_reregistered();
        if reregistered != 0 {
            let namespace = IggyNamespace::from_raw(header.group);
            for member in (0..consensus.replica_count()).filter(|m| reregistered & (1 << m) != 0) {
                if let Some(node) = consensus.members().node(member) {
                    self.forget_heartbeat_answer(namespace, node);
                }
            }
        }
        if let Some(reply) = reply {
            // A lost reply is not sent again here: the next probe of the peer
            // draws a new one.
            let _: Option<()> = consensus
                .send_to_member(header.replica, reply.into_generic().into_frozen())
                .await
                .ok();
        }
        if header.kind == PrepareProgressHeader::RECOVERY_REPLY {
            self.replay_parked_vote(consensus, header.replica).await;
        }
    }

    pub(super) fn forget_parked_votes(&self, group: u64) {
        let freed: usize = self
            .parked_votes
            .borrow_mut()
            .extract_if((group, 0, 0)..=(group, u8::MAX, u128::MAX), |_, _| true)
            .map(|(_, vote)| vote.footprint())
            .sum();
        self.parked_vote_bytes
            .set(self.parked_vote_bytes.get() - freed);
    }

    /// Keep a `DoViewChange` refused only because its sender's boot is not
    /// registered yet. The first of a view stays, as a seated vote does: a
    /// retransmit can carry a suffix the sender has since emptied.
    pub(super) fn park_unregistered_vote(
        &self,
        consensus: &VsrConsensus<B>,
        msg: &Message<DoViewChangeHeader>,
    ) where
        B: MessageBus,
    {
        let header = msg.header();
        if consensus.is_learner()
            || consensus.status() == Status::Recovering
            || header.incarnation == 0
            || header.replica >= consensus.replica_count()
            || header.view < consensus.view()
            || consensus.admits_vote_of(header.replica, header.incarnation)
        {
            return;
        }
        let key = (header.group, header.replica, header.incarnation);
        let installed_at = consensus.installed_at();
        let mut parked = self.parked_votes.borrow_mut();
        match parked.get(&key) {
            Some(kept)
                if kept.installed_at == installed_at
                    && kept.message.header().view >= header.view => {}
            None if parked.len() >= MAX_PARKED_VOTES => {}
            previous => {
                let bytes = self.parked_vote_bytes.get()
                    - previous.map_or(0, ParkedVote::footprint)
                    + parked_footprint(msg.as_slice().len());
                if bytes > MAX_PARKED_BYTES {
                    return;
                }
                self.parked_vote_bytes.set(bytes);
                let _: Option<ParkedVote> = parked.insert(
                    key,
                    ParkedVote {
                        parked_at: self.ticks(),
                        installed_at,
                        message: msg.clone(),
                    },
                );
            }
        }
    }

    /// Seat the vote parked for `member` once the boot it was stamped with is
    /// registered, without waiting for the sender's retransmit.
    pub(super) async fn replay_parked_vote(&self, consensus: &VsrConsensus<B>, member: u8)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let vote = {
            let mut parked = self.parked_votes.borrow_mut();
            if parked.is_empty() {
                return;
            }
            let Some(incarnation) = consensus.confirmed_peer_incarnation(member) else {
                return;
            };
            let group = consensus.group();
            let confirmed_vote = parked.remove(&(group, member, incarnation));
            let freed: usize = parked
                .extract_if((group, member, 0)..=(group, member, u128::MAX), |_, _| true)
                .map(|(_, vote)| vote.footprint())
                .sum();
            self.parked_vote_bytes.set(
                self.parked_vote_bytes.get()
                    - freed
                    - confirmed_vote.as_ref().map_or(0, ParkedVote::footprint),
            );
            confirmed_vote
        };
        if let Some(vote) = vote
            && vote.installed_at == consensus.installed_at()
        {
            Box::pin(self.on_do_view_change(vote.message)).await;
        }
    }

    pub(super) async fn answer_storage_view_unmounted(
        &self,
        probe: &PrepareProgressHeader,
        members: ReplicaSet,
        view: u32,
    ) where
        B: MessageBus,
        M: StreamsFrontend,
    {
        let (Some(member), Some(prober)) = (
            members.member(self.partition_consensus.self_replica_id),
            members.node(probe.replica),
        ) else {
            return;
        };
        let retired = if probe.group == METADATA_GROUP {
            0
        } else {
            self.bus.retired_nodes()
        };
        if let Some(reply) = unmounted_storage_view_reply(probe, member, view, retired) {
            // A lost reply is not sent again here: the next probe of the peer
            // draws a new one.
            let _: Option<()> = self
                .partition_consensus
                .bus
                .send_to_replica(prober, reply.into_generic().into_frozen())
                .await
                .ok();
        }
    }

    pub(super) fn refused_copy_members(
        &self,
        probe: &PrepareProgressHeader,
    ) -> Option<(ReplicaSet, u32)>
    where
        M: StreamsFrontend,
    {
        let namespace = IggyNamespace::from_raw(probe.group);
        if probe.cluster != self.partition_consensus.cluster_id {
            return None;
        }
        let view = self
            .plane
            .partitions()
            .refused_view(&namespace, probe.partition_incarnation)?;
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .with_committed_partition(namespace, |partition| {
                (partition.created_revision == probe.partition_incarnation).then(|| {
                    (
                        partition.replica_set(self.partition_consensus.replica_count),
                        view,
                    )
                })
            })
            .flatten()
    }

    pub(super) async fn drive_replication(&self, namespaces: &[IggyNamespace])
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let metadata_group = self
            .plane
            .metadata()
            .consensus
            .as_ref()
            .map(VsrConsensus::group);
        let groups = metadata_group
            .into_iter()
            .chain(namespaces.iter().map(IggyNamespace::inner));
        let cursor = self.replication_replay_cursor.get();
        // Prefer keys after the cursor even when the commit-walk order rotates.
        let rank = |key| (cursor.is_some_and(|last| key <= last), key);
        let mut replay: Option<(u64, u8, u64)> = None;
        let mut stats = ReplicationStats::default();
        for group in groups {
            let Some(consensus) = self.replication_consensus(group) else {
                continue;
            };
            let taken = consensus.take_replication_stats();
            stats.live_refusals += taken.live_refusals;
            stats.replayed += taken.replayed;
            for replica in 0..consensus.replica_count() {
                if replica == consensus.replica() {
                    continue;
                }
                match consensus.replication_work(replica) {
                    Some(consensus::ReplicationWork::Probe { nonce, through, .. }) => {
                        consensus
                            .send_replication_probe(replica, nonce, through)
                            .await;
                    }
                    Some(consensus::ReplicationWork::Replay { from_op, .. })
                        if !self.served_reads.reading(ServedReadKey::Prepares {
                            group,
                            target: replica,
                            learner: None,
                            live: true,
                        }) && replay.is_none_or(|(selected_group, selected_peer, _)| {
                            rank((group, replica)) < rank((selected_group, selected_peer))
                        }) =>
                    {
                        replay = Some((group, replica, from_op));
                    }
                    Some(consensus::ReplicationWork::Replay { .. }) | None => {}
                }
            }
        }
        self.metrics.record_replication(stats);
        // One bounded range per tick keeps replay I/O independent of group count.
        let Some((group, replica, from_op)) = replay else {
            return;
        };
        self.replication_replay_cursor.set(Some((group, replica)));
        #[expect(
            clippy::expect_used,
            reason = "the frame is one `RequestPreparesHeader`, which a const assert of \
                      `iggy_binary_protocol` pins at `HEADER_SIZE` (256 bytes)"
        )]
        let request = {
            let Some(consensus) = self.replication_consensus(group) else {
                return;
            };
            Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>())
                .transmute_header(|_, header: &mut RequestPreparesHeader| {
                    header.command = Command::RequestPrepares;
                    header.size = u32::try_from(size_of::<RequestPreparesHeader>())
                        .expect("header size fits u32");
                    header.replica = replica;
                    header.group = group;
                    header.partition_incarnation = consensus.partition_incarnation();
                    header.configuration_epoch = consensus.configuration_epoch();
                    header.from_op = from_op;
                    header.to_op = consensus.sequencer().current_sequence();
                })
        };
        let served = self.serve_prepares(&request, true, None, None).await;
        self.defer_unserved_replay(group, replica, from_op, served);
    }

    /// A replay that served nothing waits before the next one, so a body or a
    /// peer that is not there is not asked for on every tick.
    fn defer_unserved_replay(&self, group: u64, replica: u8, from_op: u64, served: Option<u64>)
    where
        B: MessageBus,
    {
        if served.is_some_and(|served| served < from_op)
            && let Some(consensus) = self.replication_consensus(group)
        {
            consensus.defer_replication(replica);
        }
    }

    /// Serve the oldest request whose disk read landed, against the state of
    /// now, as the pump serves any request.
    pub(crate) async fn serve_landed_read(&self)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        match self.served_reads.take_landed() {
            Some(LandedRead::Prepares {
                request,
                live,
                learner,
                mut bodies,
            }) => {
                let header = request.header();
                if self.group_consensus(header.group).is_none_or(|consensus| {
                    consensus.configuration_epoch() != header.configuration_epoch
                        || consensus.partition_incarnation() != header.partition_incarnation
                }) {
                    return;
                }
                let served = self
                    .serve_prepares(&request, live, Some(&mut bodies), learner)
                    .await;
                if live {
                    self.defer_unserved_replay(
                        header.group,
                        header.replica,
                        header.from_op,
                        served,
                    );
                }
            }
            Some(LandedRead::Chunk {
                header,
                requester,
                artifact,
                load,
            }) => {
                self.serve_partition_chunk(header, requester, Some((artifact, load)))
                    .await;
            }
            None => {}
        }
    }

    /// Serve landed reads, as the pump does, until no read runs or waits.
    #[cfg(test)]
    pub(crate) async fn settle_served_reads(&self)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        while !self.served_reads.is_empty() {
            self.served_reads.landed().await;
            self.serve_landed_read().await;
        }
    }

    fn replication_consensus(&self, group: u64) -> Option<&VsrConsensus<B>>
    where
        B: MessageBus,
    {
        let planes = self.plane.inner();
        if let Some(consensus) = &planes.0.consensus
            && consensus.group() == group
        {
            return (!consensus.needs_superblock_persist()).then_some(consensus);
        }
        let partition = planes.1.0.get_by_ns(&IggyNamespace::from_raw(group))?;
        (!partition.read_history_is_changing() && !partition.consensus().needs_superblock_persist())
            .then(|| partition.consensus())
    }
}

fn partition_probe_progress<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
) -> (Option<BackupPrefix>, Option<&IggyPartition<B, SB>>) {
    if partition.consensus().is_learner() {
        let prefix = partition.durable_applied_op().map(|op| BackupPrefix {
            held_op: op,
            received_op: op,
        });
        (prefix, None)
    } else {
        (partition.replication_progress(), Some(partition))
    }
}
