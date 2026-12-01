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

use super::IggyShard;
use super::MetadataStm;
use super::commit_batch;

use super::dispatch_partition_wire_actions;

use super::refresh_metadata_dvc_suffix;
use super::refresh_partition_dvc_suffix;
use super::respond_start_view;

use super::split_local_actions;
use crate::served_reads::LandedRead;
use crate::served_reads::ServedReadKey;
use crate::shards_table::ShardsTable;
use crate::vsr_dispatch::dispatch_partition_journal_actions;
use crate::vsr_dispatch::dispatch_vsr_actions;
use consensus::BackupPrefix;
use consensus::CommitOutcome;
use consensus::Consensus;
use consensus::MetadataHandle;
use consensus::PlaneKind;
use consensus::ReplicationStats;
use consensus::Sequencer;
use consensus::VsrConsensus;
use iggy_binary_protocol::Command;
use iggy_binary_protocol::CommitEntry;
use iggy_binary_protocol::CommitHeader;
use iggy_binary_protocol::CommitReplyEntry;
use iggy_binary_protocol::CommitReplyHeader;
use iggy_binary_protocol::ConsensusHeader;
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::PrepareProgressHeader;
use iggy_binary_protocol::RequestPreparesHeader;
use iggy_binary_protocol::RequestStartViewHeader;
use journal::Journal;
use journal::JournalHandle;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use server_common::Message;
use server_common::MessageBag;
use server_common::sharding::IggyNamespace;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Handle each entry of a Commit batch alone. A bad entry does not stop
    /// the other entries.
    #[allow(clippy::future_not_send)]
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
        for entry in &entries {
            self.on_commit_entry(entry).await;
        }
    }

    #[allow(clippy::future_not_send)]
    async fn on_commit_entry(&self, header: &CommitEntry)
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
            // Ahead of `handle_commit`, which drops a lower-view heartbeat from
            // the real primary once this replica's view climbed alone.
            consensus.observe_primary(header.view, header.replica);
            let outcome = consensus.handle_commit(&header);
            if outcome.reply(&header).is_some() {
                commit_batch::queue_commit_reply(&self.reply_outbox, consensus, &header);
            }
            match outcome {
                CommitOutcome::Advanced => {
                    // Mid-transfer the pre-install STM must not walk: the
                    // snapshot being installed already contains those ops.
                    // `commit_max` still advanced inside `handle_commit`, so
                    // the post-install repair targets the right frontier.
                    if !consensus.is_transferring() {
                        planes.0.commit_journal().await;
                        // A heartbeat is the only signal a behind-but-same-view
                        // replica gets that the frontier moved: it advances
                        // `commit_max`, but the walk above cannot cross a gap in
                        // its own WAL (a late joiner missed the ops below the
                        // primary's active window; the primary only retransmits
                        // uncommitted ops, never the committed prefix). Without
                        // this, such a replica waits out `tick_metadata`'s
                        // debounced gap detector; this edge is the fast path,
                        // for the runs where a heartbeat does land as
                        // `Advanced`. Request repair from the primary; if it
                        // has checkpointed past the gap the repair floor evicts
                        // and the handler above converts to state transfer.
                        // Idempotent: `maybe_request_metadata_repair` no-ops
                        // when caught up, already transferring, or a session is
                        // live, so a caught-up replica and a cold-start node
                        // (commit_max == commit_min == 0) both skip it.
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
        if !self.member_is_known(consensus.replica_count(), header.replica, "Commit entry") {
            return;
        }
        // Ahead of `handle_commit`: a replica whose view climbed through
        // elections nobody joined drops the real primary's lower-view
        // heartbeats there, and they are how it learns whom to repair from.
        consensus.observe_primary(header.view, header.replica);
        let outcome = consensus.handle_commit(&header);
        if outcome.reply(&header).is_some() {
            commit_batch::queue_commit_reply(&self.reply_outbox, consensus, &header);
        }
        match outcome {
            CommitOutcome::Advanced => {
                if !partition.consensus().is_transferring() {
                    partition.commit_journal(config).await;
                    // Same-view late-joiner backstop: a lagging backup drops
                    // out-of-order prepares silently and StartView adoption
                    // is otherwise the only repair-arming site, so without
                    // this a same-view gap wedges until a view change. If
                    // the primary compacted past the gap, repair answers
                    // RangeEvicted and the refusal path converts to
                    // transfer.
                    self.maybe_request_partition_repair(partition, header.replica)
                        .await;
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

    /// Count each valid entry of a reply batch. An invalid entry does not stop
    /// the other entries.
    pub(super) fn on_commit_reply(&self, msg: &Message<CommitReplyHeader>)
    where
        M: StreamsFrontend,
    {
        let Some(entries) =
            commit_batch::verified_entries::<_, CommitReplyEntry>(msg, msg.header().checksum_body)
        else {
            return;
        };
        let planes = self.plane.inner();
        for entry in &entries {
            if let Some(consensus) = &planes.0.consensus
                && consensus.group() == entry.group
            {
                consensus.handle_commit_reply(entry);
            } else if let Some(partition) = self.resolve_partition_target(
                &planes.1.0,
                entry.group,
                entry.partition_incarnation,
                entry.view,
                entry.replica,
                Command::CommitReply,
            ) && self.member_is_known(
                partition.consensus().replica_count(),
                entry.replica,
                "CommitReply entry",
            ) {
                partition.consensus().handle_commit_reply(entry);
            }
        }
    }

    /// Send each peer node every Commit queued for it, in as few frames as
    /// `[message_bus] max_message_size` allows: the receiving transport closes
    /// the replica link on a larger frame. Each group then records whether its
    /// send reached a connected link.
    #[allow(clippy::future_not_send)]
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
        for (peer, queued) in batches.peers {
            for frame in queued.chunks(frame_entries) {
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
    #[allow(clippy::future_not_send)]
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
                        tracing::debug!(shard = self.id, peer, "reply batch dropped: {error}");
                    }
                }
            }
        }
    }

    /// `RequestStartView` probe from a restarted peer: the probed group's
    /// current primary answers with a `StartView`; a probe from the replica
    /// that IS the current primary-by-index makes backups elect immediately
    /// (the consensus handler decides; everyone else stays silent).
    #[allow(clippy::future_not_send)]
    pub(super) async fn on_request_start_view(&self, msg: &Message<RequestStartViewHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
            refresh_metadata_dvc_suffix(consensus, planes.0.journal.as_ref());
            let actions = consensus.handle_request_start_view(PlaneKind::Metadata, &header);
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
        let consensus = partition.consensus();
        let serving_primary = consensus.is_primary()
            && consensus.is_normal()
            && consensus.log_view() == consensus.view()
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

    #[allow(clippy::future_not_send)]
    pub(super) async fn on_prepare_progress(&self, msg: &Message<PrepareProgressHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        let (consensus, progress) = if let Some(consensus) = &planes.0.consensus
            && consensus.group() == header.group
        {
            if header.kind == PrepareProgressHeader::REPLY {
                let _ = consensus.handle_prepare_progress(&header);
                return;
            }
            let ready = consensus.is_normal()
                && !consensus.is_transferring()
                && !consensus.has_untrusted_log()
                && consensus.history_certified();
            let mut received = consensus.commit_min();
            if ready && let Some(journal) = &planes.0.journal {
                let journal = journal.handle();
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
            (consensus, ready.then_some(prefix))
        } else {
            let Some(partition) = planes.1.0.get_by_ns(&IggyNamespace::from_raw(header.group))
            else {
                return;
            };
            let consensus = partition.consensus();
            if header.kind == PrepareProgressHeader::REPLY {
                if let Some(progress) = consensus.handle_prepare_progress(&header) {
                    partition.advance_transfer_tail(header.replica, progress, self.ticks());
                }
                return;
            }
            (consensus, partition.replication_progress())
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
        if consensus.is_normal() && !consensus.is_transferring() {
            consensus.advance_commit_max(header.commit_op);
        }
        let reply = Message::<PrepareProgressHeader>::new(size_of::<PrepareProgressHeader>())
            .transmute_header(|_, reply: &mut PrepareProgressHeader| {
                *reply = header;
                reply.replica = consensus.replica();
                reply.kind = PrepareProgressHeader::REPLY;
                reply.ready = u8::from(progress.is_some());
                let prefix = progress.unwrap_or_default();
                reply.held_op = prefix.held_op;
                reply.received_op = prefix.received_op;
                reply.seal();
            });
        let _ = consensus
            .send_to_member(header.replica, reply.into_generic().into_frozen())
            .await;
    }

    #[allow(clippy::future_not_send)]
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
                    header.from_op = from_op;
                    header.to_op = consensus.sequencer().current_sequence();
                })
        };
        let served = self.serve_prepares(&request, true, None).await;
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
    #[allow(clippy::future_not_send)]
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
                mut bodies,
            }) => {
                let served = self.serve_prepares(&request, live, Some(&mut bodies)).await;
                if live {
                    let header = request.header();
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
                artifact,
                load,
            }) => {
                self.serve_partition_chunk(header, Some((artifact, load)))
                    .await;
            }
            None => {}
        }
    }

    /// Serve landed reads, as the pump does, until no read runs or waits.
    #[cfg(test)]
    #[allow(clippy::future_not_send)]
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
            return Some(consensus);
        }
        let partition = planes.1.0.get_by_ns(&IggyNamespace::from_raw(group))?;
        (!partition.read_history_is_changing()).then(|| partition.consensus())
    }
}
