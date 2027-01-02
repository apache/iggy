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
    IggyShard, MetadataRepairSession, MetadataStm, REPAIR_BYTES_MAX, claims_metadata_group,
    fenced_serve_admits, partition_repair_next_chunk, prove_partition_view_log_again,
    repair_chunk_walked, repair_op_in_scope, repair_serve_ceiling, send_replayed_prepare,
};
use crate::metrics::PrepareDelivery;
use crate::served_reads::{LandedRead, ServedReadKey};
use consensus::{
    Consensus, DvcHeaderKind, Pipeline, RepairEvidence, ReplicationSend, Sequencer, Status,
    VsrConsensus, dvc_header_kind, repaired_frontier_update, repaired_prepare_evidence,
    verify_prepare_integrity,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, GenericHeader, PrepareHeader, RepairPrepareHeader,
    RepairRangeReplyHeader, RequestPreparesHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle, stop_on_poisoned_journal};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::{CommitWalkStop, IggyMetadata};
use partitions::state_transfer::TransferPeer;
use partitions::{IggyPartition, PartitionsConfig, RepairIngest};
use server_common::iobuf::Frozen;
use server_common::sharding::IggyNamespace;
use server_common::{MESSAGE_ALIGN, Message};
use std::io;
use std::ops::RangeInclusive;

/// A `RequestPrepares` frame for [`IggyShard::send_request_prepares`].
pub struct PreparesRequest {
    /// The replica asked to serve the prepares.
    pub target: u8,
    pub nonce: u128,
    pub from_op: u64,
    pub to_op: u64,
    /// The consensus group the ops belong to.
    pub namespace: u64,
    pub partition_incarnation: u64,
    /// The highest op that a partition holds below the hole of its unproven
    /// proof walk.
    pub held_below_hole: Option<u64>,
}

/// A `RangeEvicted` or `RepairDone` frame for
/// [`IggyShard::send_repair_range_reply`].
pub struct RepairRangeReply {
    pub cluster: u128,
    /// The replica that answers.
    pub self_id: u8,
    /// The replica that the frame goes to.
    pub node: u8,
    /// `RangeEvicted` or `RepairDone`.
    pub command: Command,
    /// The nonce of the request that this frame answers.
    pub nonce: u128,
    pub op: u64,
    /// The consensus group of the request.
    pub namespace: u64,
    pub partition_incarnation: u64,
    pub configuration_epoch: u64,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// `node` is the requester's node, `target` its member index, which only a
    /// replay to a voter reads.
    async fn send_range_prepare(
        &self,
        consensus: &VsrConsensus<B>,
        (node, target): (u8, u8),
        op: u64,
        entry: Frozen<MESSAGE_ALIGN>,
        live: bool,
    ) -> bool
    where
        B: MessageBus,
    {
        if !live {
            return self.send_repair_prepare(node, entry).await;
        }
        send_replayed_prepare(consensus, target, op, entry, ReplicationSend::Replay).await
    }

    pub(super) async fn on_request_prepares(&self, msg: &Message<RequestPreparesHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let _: Option<u64> = self.serve_prepares(msg, false, None, None).await;
    }

    /// Serve a repair range from this replica's journal: stream
    /// `RepairPrepare` frames (stored prepares verbatim, command byte
    /// rewritten) in op order, prefixed by `RangeEvicted` when the front of
    /// the range is no longer retained, terminated by `RepairDone`.
    ///
    /// Returns the last op served. A partition range that needs bodies the
    /// ring released sends nothing and returns `None`: a detached read brings
    /// the bodies back, and the pump serves the request again with them in
    /// `landed`. A metadata `learner` node names no member index.
    pub(super) async fn serve_prepares(
        &self,
        msg: &Message<RequestPreparesHeader>,
        live: bool,
        landed: Option<&mut partitions::ReleasedBodies>,
        learner: Option<u8>,
    ) -> Option<u64>
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let header = *msg.header();
        // Pull repair keeps its configured operation limit. Live partition
        // replay uses the byte bound so small prepares can fill each turn.
        let repair_chunk_max = self.repair_chunk_max.get();
        let planes = self.plane.inner();
        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
            return self
                .serve_metadata_prepares(
                    &planes.0,
                    consensus,
                    &header,
                    live,
                    learner,
                    repair_chunk_max,
                )
                .await;
        }
        let namespace = IggyNamespace::from_raw(header.group);
        let Some(partition) = planes.1.0.get_mut_by_ns(&namespace) else {
            return Some(header.from_op.saturating_sub(1));
        };
        self.serve_partition_prepares(msg, partition, live, landed, learner, repair_chunk_max)
            .await
    }

    /// [`Self::serve_prepares`] from the metadata journal.
    async fn serve_metadata_prepares(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        header: &RequestPreparesHeader,
        live: bool,
        learner: Option<u8>,
        repair_chunk_max: u64,
    ) -> Option<u64>
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let target = header.replica;
        let Some(node) = learner.or_else(|| consensus.members().node(target)) else {
            return Some(header.from_op.saturating_sub(1));
        };
        // A primary-elect can need bodies held only by ViewChange peers.
        // Other requesters may receive only those peers' committed prefix.
        if consensus.is_transferring() {
            // Transfer can replace these entries.
            return Some(header.from_op.saturating_sub(1));
        }
        if !matches!(consensus.status(), Status::Normal | Status::ViewChange) {
            return Some(header.from_op.saturating_sub(1));
        }
        let Some(journal) = metadata.journal.as_ref() else {
            return Some(header.from_op.saturating_sub(1));
        };
        let journal = journal.handle();
        stop_on_poisoned_journal(journal);
        let cluster = consensus.cluster();
        let self_id = consensus.replica();
        let range_reply = |command, op| RepairRangeReply {
            cluster,
            self_id,
            node,
            command,
            nonce: header.nonce,
            op,
            namespace: header.group,
            partition_incarnation: consensus.partition_incarnation(),
            configuration_epoch: consensus.configuration_epoch(),
        };
        let to_op = if live {
            header.to_op.min(consensus.sequencer().current_sequence())
        } else {
            repair_serve_ceiling(header, consensus)
        };
        // Skip the compacted prefix (below the snapshot floor) in one
        // RangeEvicted notice, then serve contiguously until the range
        // ends or the WAL runs out.
        //
        // Floored, not just walked up to: `validate` asks only for
        // `1 <= from_op <= to_op`, and the walk steps op by op with no `.await`,
        // so a peer sending `from_op = 1` against a large compacted frontier pins
        // the pump against a 10 ms tick. Nothing at or below the watermark is
        // servable anyway. `take_partition_range` jumps to `retained_from` likewise.
        let mut from_op = header.from_op.max(journal.snapshot_op() + 1);
        if !consensus.view_log_entry_proven(from_op) {
            return Some(header.from_op.saturating_sub(1));
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
                      targets the server builds for"
        )]
        while from_op <= to_op && journal.header(from_op as usize).is_none() {
            from_op += 1;
        }
        if from_op > to_op {
            if live {
                return Some(header.from_op.saturating_sub(1));
            }
            // Nothing in the requested range is retained. Answer the
            // eviction honestly: a bare `RepairDone(to_op)` here would
            // claim full coverage while serving zero prepares, and the
            // requester would clear its session and gap-stop silently.
            self.send_repair_range_reply(range_reply(Command::RangeEvicted, from_op))
                .await;
            self.send_repair_range_reply(range_reply(
                Command::RepairDone,
                header.from_op.saturating_sub(1),
            ))
            .await;
            return Some(header.from_op.saturating_sub(1));
        }
        if from_op > header.from_op {
            if live {
                return Some(header.from_op.saturating_sub(1));
            }
            self.send_repair_range_reply(range_reply(Command::RangeEvicted, from_op))
                .await;
        }
        let chunk_end = to_op.min(from_op.saturating_add(repair_chunk_max - 1));
        let served_through = self
            .send_journal_range(consensus, journal, (node, target), from_op, chunk_end, live)
            .await;
        if let Some(learner) = learner {
            metadata.note_staged(learner, served_through);
        }
        if !live {
            self.send_repair_range_reply(range_reply(Command::RepairDone, served_through))
                .await;
        }
        Some(served_through)
    }

    /// Send the journaled prepares of `from_op..=chunk_end` in op order, and
    /// return the last op sent. The serve stops at the first op that the view
    /// log does not prove, that the journal lacks or that a send drops.
    async fn send_journal_range(
        &self,
        consensus: &VsrConsensus<B>,
        journal: &<MJ as JournalHandle>::Target,
        (node, target): (u8, u8),
        from_op: u64,
        chunk_end: u64,
        live: bool,
    ) -> u64
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let mut served_through = from_op.saturating_sub(1);
        for op in from_op..=chunk_end {
            if !consensus.view_log_entry_proven(op) {
                break;
            }
            #[expect(
                clippy::cast_possible_truncation,
                reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
                          targets the server builds for"
            )]
            let Some(entry_header) = journal.header(op as usize).map(|h| *h) else {
                break;
            };
            // Each earlier frame of this loop is already sent.
            if live && !consensus.replication_window_takes(target, 0, u64::from(entry_header.size))
            {
                break;
            }
            let Some(entry) = journal.entry(&entry_header).await else {
                break;
            };
            if !self
                .send_range_prepare(
                    consensus,
                    (node, target),
                    op,
                    entry.into_generic().into_frozen(),
                    live,
                )
                .await
            {
                break;
            }
            served_through = op;
        }
        served_through
    }

    /// [`Self::serve_prepares`] from the journal of `partition`.
    async fn serve_partition_prepares(
        &self,
        msg: &Message<RequestPreparesHeader>,
        partition: &IggyPartition<B, SB>,
        live: bool,
        mut landed: Option<&mut partitions::ReleasedBodies>,
        learner: Option<u8>,
        repair_chunk_max: u64,
    ) -> Option<u64>
    where
        B: MessageBus,
    {
        let header = *msg.header();
        let target = header.replica;
        if !self.partition_incarnation_matches(
            partition,
            header.partition_incarnation,
            Command::RequestPrepares,
        ) {
            return Some(header.from_op.saturating_sub(1));
        }
        if !matches!(
            partition.consensus().status(),
            Status::Normal | Status::ViewChange
        ) || partition.view_truncation_pending()
        {
            return Some(header.from_op.saturating_sub(1));
        }
        // A learner only pulls repair, which never touches the member-indexed
        // replication window.
        if learner.is_some() && live {
            return Some(header.from_op.saturating_sub(1));
        }
        let Some(node) = learner.or_else(|| partition.consensus().members().node(target)) else {
            return Some(header.from_op.saturating_sub(1));
        };
        let read_key = ServedReadKey::Prepares {
            group: header.group,
            target,
            learner,
            live,
        };
        if landed.is_none() && self.served_reads.reading(read_key) {
            return None;
        }
        let peer = learner.map_or(TransferPeer::Member(target), TransferPeer::Learner);
        if !live {
            partition.renew_transfer_tail_for_repair(peer, self.ticks());
        }
        let cluster = partition.consensus().cluster();
        let self_id = partition.consensus().replica();
        let Some(taken) = take_partition_range(
            partition,
            &header,
            live,
            landed.as_deref_mut(),
            repair_chunk_max,
        ) else {
            return Some(header.from_op.saturating_sub(1));
        };
        if landed.is_none() && !taken.released.is_empty() {
            // Bodies that lie back to back in a segment take one read. Nothing
            // goes out before they land, so the frames keep op order.
            let read =
                partitions::ReleasedRead::new(&partition.log, taken.released, partition.storage());
            let request = msg.clone();
            self.served_reads.start(&self.bus, read_key, async move {
                LandedRead::Prepares {
                    request,
                    live,
                    learner,
                    bodies: read.read().await,
                }
            });
            return None;
        }
        let serve = PartitionServe {
            node,
            cluster,
            self_id,
            live,
        };
        self.send_partition_range(&header, partition, serve, taken, landed)
            .await
    }

    /// Send what [`take_partition_range`] took: `RangeEvicted` first when the
    /// front of the range is gone, then the prepares, then `RepairDone` when
    /// the serve is a pull repair. Returns the last op sent.
    async fn send_partition_range(
        &self,
        header: &RequestPreparesHeader,
        partition: &IggyPartition<B, SB>,
        PartitionServe {
            node,
            cluster,
            self_id,
            live,
        }: PartitionServe,
        TakenRange {
            from_op,
            to_op,
            retained_from,
            range_evicted,
            entries,
            released,
        }: TakenRange,
        mut landed: Option<&mut partitions::ReleasedBodies>,
    ) -> Option<u64>
    where
        B: MessageBus,
    {
        let target = header.replica;
        let journal = &partition.log.journal().inner;
        if range_evicted {
            self.send_repair_range_reply(RepairRangeReply {
                cluster,
                self_id,
                node,
                command: Command::RangeEvicted,
                nonce: header.nonce,
                op: retained_from,
                namespace: header.group,
                partition_incarnation: partition.created_revision(),
                configuration_epoch: partition.consensus().configuration_epoch(),
            })
            .await;
        }
        // The serve ends at the first body that no read brought back.
        let failed = released.first().and_then(|unread| {
            let error = landed.as_mut()?.take_failure(unread)?;
            Some((unread.header().op, error))
        });
        let mut served_through = from_op.saturating_sub(1);
        for (op, entry) in (from_op..).zip(entries) {
            let Some(entry) = entry else {
                break;
            };
            if !self
                .send_range_prepare(partition.consensus(), (node, target), op, entry, live)
                .await
            {
                break;
            }
            served_through = op;
        }
        if let Some((op, error)) = failed {
            // Bytes that are not the body and a body that left its file stay
            // that way. Any other error can pass, so a later round reads again.
            if matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof | io::ErrorKind::NotFound
            ) {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    op,
                    %error,
                    "cannot serve a repair body from its segment, so ops up to it answer RangeEvicted"
                );
                journal.forget_released_through(op);
            } else {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    op,
                    %error,
                    "cannot read a repair body from its segment, so a later round reads it again"
                );
            }
        }
        if !live {
            self.send_repair_range_reply(RepairRangeReply {
                cluster,
                self_id,
                node,
                command: Command::RepairDone,
                nonce: header.nonce,
                op: served_through,
                namespace: header.group,
                partition_incarnation: partition.created_revision(),
                configuration_epoch: partition.consensus().configuration_epoch(),
            })
            .await;
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                target,
                from_op = header.from_op,
                to_op,
                served_through,
                "served partition repair range"
            );
        }
        Some(served_through)
    }

    /// Ingest one repaired prepare. Metadata journals it into the WAL (the
    /// commit walk at `RepairDone` applies it); partitions journal + stage it
    /// through the same apply path as live replication, minus fence and ack.
    pub(super) async fn on_repair_prepare(&self, msg: Message<RepairPrepareHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StreamsFrontend,
    {
        tracing::debug!(
            target: "shard",
            shard = self.id,
            op = msg.header().0.op,
            namespace_raw = msg.header().0.group,
            "repair prepare received"
        );
        // Convert to a live-prepare frame exactly once, here at the apply
        // site (the frame must stay `RepairPrepare` up to this point: the
        // router round-trips bags through generic bytes, and a live-Prepare
        // command byte would land the re-parse on the view fence). The
        // inner layout IS a stored prepare; downstream journal/apply paths
        // run full prepare validation on it.
        let msg = msg.transmute_header(|old: RepairPrepareHeader, new: &mut PrepareHeader| {
            *new = old.0;
            new.command = Command::Prepare;
        });
        let header = *msg.header();
        if !self.admits_partition_activation(
            header.operation,
            header.group,
            header.partition_incarnation,
            Some(header.configuration_epoch),
            msg.body(),
        ) && !self.admits_evicted_migration_repair(&msg)
        {
            return;
        }
        let planes = self.plane.inner();
        // Legacy acceptance: pre-upgrade metadata WAL entries were journaled
        // before prepares stamped `consensus.group()`, and repair ships
        // stored bytes verbatim, so without it a mixed-version metadata repair
        // re-ships the same 0-stamped entries forever.
        //
        // Keyed on the OPERATION, not on whether partition 0/0/0 exists: raw
        // namespace 0 is `IggyNamespace::new(0, 0, 0)` and ids slab-allocate
        // from 0, so 0/0/0 is the first partition every cluster creates -- on a
        // single-shard node a "no partition 0 materialised" conjunct goes false
        // the moment one topic exists and disables this migration exactly where
        // it is needed. `is_metadata_plane` is the plane's OWN applicability
        // predicate (the session ops `Register`/`Logout` replicate here without
        // being metadata mutations, so `is_metadata` alone is too narrow), which
        // is why both sites share it rather than re-deriving the set.
        let metadata_plane_op = header.operation.is_metadata_plane();
        if let Some(ref consensus) = planes.0.consensus
            && claims_metadata_group(consensus.group(), &header)
        {
            self.on_repair_metadata_prepare(&planes.0, consensus, msg)
                .await;
            return;
        }
        // A metadata-plane op that did not match above (no metadata consensus on
        // this shard, or a namespace neither plane claims) is DROPPED, never
        // offered to the partition arm. Falling through would let a metadata
        // prepare reach `apply_repaired_prepare`: it journals nothing and never
        // reaches the frontier update, but it resets the partition repair
        // session's idle ticks, masking a genuine stall.
        if metadata_plane_op {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                op = header.op,
                operation = ?header.operation,
                namespace_raw = header.group,
                "dropping a metadata-plane repair prepare this shard cannot journal"
            );
            return;
        }
        let Some(partition) = planes
            .1
            .0
            .get_mut_by_ns(&IggyNamespace::from_raw(header.group))
        else {
            return;
        };
        // The partition arm reaches the WAL via `apply_repaired_prepare` with no
        // view fence and no ack, so this is its only integrity gate. Without it a
        // repaired partition prepare is journaled on the serving peer's word alone.
        if let Err(reason) = verify_prepare_integrity(&header, msg.as_slice()) {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                op = header.op,
                namespace_raw = header.group,
                "discarding repaired partition prepare: {reason}"
            );
            return;
        }
        self.metrics.record_partition_prepare_received(
            PrepareDelivery::Repair,
            u64::from(header.size),
            partition.holds_prepare(&header),
        );
        let closes_proof_gap = partition
            .consensus()
            .view_log_repair_op()
            .is_none_or(|op| op == header.op);
        let ingest = partition.apply_repaired_prepare(msg).await;
        if let RepairIngest::NeedsSnapshot { peer } = ingest {
            tracing::debug!(
                target: "iggy.placement",
                namespace_raw = header.group,
                op = header.op,
                "learner repair cannot cross the source's newer reserved gap; refreshing the snapshot"
            );
            self.arm_partition_transfer(partition, peer).await;
            return;
        }
        if closes_proof_gap {
            prove_partition_view_log_again(self.id, partition).await;
        }
        if ingest == RepairIngest::Unvouched {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                op = header.op,
                namespace_raw = header.group,
                "refusing a repaired partition prepare the view log does not vouch for"
            );
            self.retarget_partition_repair(partition).await;
        } else if closes_proof_gap {
            self.request_moved_proof_op(partition).await;
        }
    }

    /// [`Self::on_repair_prepare`] for the metadata journal.
    async fn on_repair_metadata_prepare(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        msg: Message<PrepareHeader>,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let header = *msg.header();
        let session = *self.metadata_repair.borrow();
        let Some(session) = session else {
            return;
        };
        if header.op > session.to_op {
            return;
        }
        let is_primary_elect = consensus.is_primary_elect();
        let commit_min = consensus.commit_min();
        let closes_proof_gap = consensus
            .view_log_repair_op()
            .is_none_or(|op| op == header.op);
        // In place: runs once per repaired prepare, and the clone is two Vecs.
        let in_scope = consensus
            .with_pending_view_log(|pending| {
                repair_op_in_scope(Some(pending), is_primary_elect, commit_min, header.op)
            })
            .unwrap_or_else(|| repair_op_in_scope(None, is_primary_elect, commit_min, header.op));
        if !in_scope {
            return;
        }
        // Applies to both planes, and is why a backup parks a log at all. The
        // view already decided which prepare belongs at this op; a different
        // one forks the log. An op the parked log omits is unconstrained.
        //
        // Which covers most of the range under `pending.commit_max`: the merged
        // log names headers only from the DVC suffixes, and those span
        // `commit..=op` per sender. Identity below that rests on crash-stop --
        // a committed op is the quorum's op. `verify_prepare_integrity` below
        // guards corruption; neither guards Byzantine faults.
        let disagrees = disagrees_with_merged_log(consensus, &header);
        if disagrees {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                op = header.op,
                "discarding repaired prepare that disagrees with the merged log"
            );
            return;
        }
        // Recompute both integrity fields before durable storage: everything
        // above treats `header.checksum` as an opaque token, so a corrupted
        // frame passes whenever its flipped value satisfies the comparisons.
        if let Err(reason) = verify_prepare_integrity(&header, msg.as_slice()) {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                op = header.op,
                "discarding repaired prepare: {reason}"
            );
            return;
        }
        let Some(journal) = metadata.journal.as_ref() else {
            return;
        };
        let journal = journal.handle();
        stop_on_poisoned_journal(journal);
        #[expect(
            clippy::cast_possible_truncation,
            reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
                      targets the server builds for"
        )]
        let resident_checksum = journal.header(header.op as usize).map(|held| held.checksum);
        // Even a resident body needs current-view evidence before it can close a proof gap.
        let evidence = repaired_metadata_evidence(consensus, journal, &header);
        if evidence == RepairEvidence::Contradicted
            || (evidence == RepairEvidence::Unproven && !consensus.view_log_proof_covers(header.op))
        {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                op = header.op,
                ?evidence,
                "refusing a repaired metadata prepare the view log does not vouch for"
            );
            self.retarget_metadata_repair(consensus).await;
            return;
        }
        // Below the divergence, integrity and evidence returns, above the two
        // under it.
        //
        // Only silence should age the stream, and only a frame this replica
        // would have accepted proves anything is being served. A forked or
        // corrupted frame is neither: the peer re-serves the same stored bytes
        // every re-request, so crediting those holds off the retry forever.
        //
        // Still above the dedup return: a re-request re-serves ops already
        // held, and a stream re-covering ground is still a stream.
        //
        // Clock only -- the frame has no sender and no nonce, so it cannot be
        // attributed. The budget is cleared from the terminator and the walk.
        self.note_metadata_repair_clock();
        if let Some(resident_checksum) = resident_checksum {
            consensus.note_repaired_view_header(header, evidence);
            if resident_checksum != header.checksum {
                self.note_metadata_repair_conflict(&header, resident_checksum);
            }
            // Also on a conflict: a divergent removal that failed (a busy or
            // failed WAL rewrite) leaves the fence on this op, and on a backup
            // only this op's repair proves the log again.
            if closes_proof_gap {
                self.reconcile_metadata_view_divergence().await;
            }
            return;
        }
        self.journal_repaired_metadata_prepare(
            metadata,
            consensus,
            journal,
            msg,
            evidence,
            closes_proof_gap,
        )
        .await;
    }

    /// Count a repaired metadata prepare whose slot holds another entry, and
    /// warn at a paced rate.
    fn note_metadata_repair_conflict(&self, header: &PrepareHeader, resident_checksum: u128) {
        let conflicts = self.metadata_repair_conflicts.get() + 1;
        self.metadata_repair_conflicts.set(conflicts);
        let mut pace = self.metadata_repair_conflict_warn.get();
        // Paced: a slot nothing removes is re-served every retry round.
        let admitted = pace.admit(self.ticks());
        self.metadata_repair_conflict_warn.set(pace);
        if admitted {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                op = header.op,
                resident_checksum,
                repaired_checksum = header.checksum,
                conflicts,
                "dropping a repaired metadata prepare whose slot holds a different \
                 entry; repair cannot fill it until reconcile removes that entry"
            );
        }
    }

    /// Journal a repaired metadata prepare that the view log vouches for, and
    /// move the history certificate and the frontier past it.
    async fn journal_repaired_metadata_prepare(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        journal: &<MJ as JournalHandle>::Target,
        msg: Message<PrepareHeader>,
        evidence: RepairEvidence,
        closes_proof_gap: bool,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let header = *msg.header();
        // Journal only in a state the superblock holds. A refill toward a view
        // this replica has not proven is no history of its certified view, and a
        // restart drops it only when it finds that later view recorded.
        if !metadata.persist_superblock_if_needed(consensus).await {
            return;
        }
        // A WAL trim can start during the superblock write above, and the
        // append would wait for it on the pump. Dropped as a lost frame is:
        // the repair fetches the op again.
        if metadata.checkpoint_trim_pending() {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                op = header.op,
                "dropping a repaired metadata prepare that a WAL trim got ahead of"
            );
            return;
        }
        // A WAL rewrite or checkpoint trim running under the append would drop
        // it from the rewritten file. Released before the reconcile below, which
        // takes the gate itself.
        let appended = {
            let _journal_writes = metadata.hold_journal_writes().await;
            journal.append(msg).await
        };
        if let Err(error) = appended {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                op = header.op,
                %error,
                "failed to journal repaired metadata prepare"
            );
            return;
        }
        consensus.extend_history_certificate(header.op, header.checksum);
        // The body landing is invisible to the head and the commit point: a
        // backup repairing under a `StartView` it already adopted sits at the
        // announced head with its commit point unmoved. Leave the suffix
        // snapshot tagged as current and the next `DoViewChange` reports this
        // op header-only, which the merge reads as proof this replica never
        // journaled it, one nack away from truncating an op it is about to
        // acknowledge.
        consensus.note_journal_mutation();
        consensus.note_repaired_view_header(header, evidence);
        advance_repaired_frontier(consensus, journal);
        if closes_proof_gap {
            self.reconcile_metadata_view_divergence().await;
        }
    }

    /// Repair stream terminator: `RangeEvicted` settles the partition commit
    /// floor candidate; `RepairDone` runs the commit walk over the repaired
    /// window and closes the session.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "a typed `RepairRangeReplyHeader` passed its `validate`, which admits only the \
                  commands `RepairDone` and `RangeEvicted`"
    )]
    pub(super) async fn on_repair_range_reply(&self, msg: &Message<RepairRangeReplyHeader>)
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
            let session = *self.metadata_repair.borrow();
            let Some(session) = session else {
                return;
            };
            if (header.replica, header.nonce) != (session.peer, session.nonce) {
                return;
            }
            match header.command {
                Command::RepairDone => {
                    self.on_metadata_repair_done(&planes.0, consensus, &header, session)
                        .await;
                }
                Command::RangeEvicted => {
                    self.on_metadata_range_evicted(consensus, &header, session)
                        .await;
                }
                _ => {}
            }
            return;
        }
        let config = planes.1.0.config().clone();
        let namespace = IggyNamespace::from_raw(header.group);
        let Some(partition) = planes.1.0.get_mut_by_ns(&namespace) else {
            return;
        };
        if !self.partition_incarnation_matches(
            partition,
            header.partition_incarnation,
            header.command,
        ) {
            return;
        }
        // Repair replies do not replace history. complete_repair waits for
        // file results; fencing live prepares here would create another gap.
        let Some(session) = partition.repair().copied() else {
            return;
        };
        if (header.replica, header.nonce) != (session.peer, session.nonce) {
            return;
        }
        // Twin of the `apply_repaired_prepare` gate: a primary-elect's merged-log
        // session legitimately runs outside `Normal`, and dropping it here would
        // discard the terminator that closes the window it is repairing.
        if !consensus::repair_session_live(partition.consensus())
            || partition.consensus().view() != session.view
        {
            partition.set_repair(None);
            return;
        }
        match header.command {
            Command::RangeEvicted => partition.note_repair_floor(header.op.saturating_sub(1)),
            Command::RepairDone => {
                self.on_partition_repair_done(partition, &header, &config)
                    .await;
            }
            _ => {}
        }
    }

    /// The `RepairDone` of a metadata repair round: walk what the round
    /// repaired, then close the session or pull the next chunk.
    async fn on_metadata_repair_done(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        header: &RepairRangeReplyHeader,
        session: MetadataRepairSession,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let before = consensus.commit_min();
        let _: CommitWalkStop = metadata.commit_journal().await;
        // Completion is decided by the LOCAL walk, not the
        // peer's served-through claim: repair frames ride a
        // lossy best-effort bus, so a fully-served stream can
        // still arrive with holes. Anything short keeps the
        // session armed; the next chunk is pulled as soon as this
        // one is walked (the window is served in
        // `REPAIR_CHUNK_MAX` slices), and a window still holed
        // below `served_through` is left to the retry timer.
        let commit_min = consensus.commit_min();
        let done = commit_min >= session.to_op;
        let proof_advanced = consensus
            .view_log_repair_op()
            .is_some_and(|op| op != session.from_op);
        tracing::info!(
            target: "shard",
            shard = self.id,
            through_op = header.op,
            commit_min,
            done,
            "metadata journal repair walked"
        );
        // The one attributable credit: fenced on nonce and peer
        // above, so it came from the targeted peer, and the walk moved.
        // Gating on the walk and not the frame keeps a peer that
        // terminates every round while serving nothing useful from
        // clearing its own budget and becoming un-rotatable.
        if done || commit_min > before || proof_advanced {
            self.note_metadata_repair_walked();
        }
        if done {
            *self.metadata_repair.borrow_mut() = None;
        } else if proof_advanced || repair_chunk_walked(before, commit_min, header.op) {
            let from_op = consensus.view_log_repair_op().unwrap_or(commit_min + 1);
            if let Some(live) = self.metadata_repair.borrow_mut().as_mut() {
                live.from_op = from_op;
            }
            self.send_request_prepares(
                consensus,
                PreparesRequest {
                    target: session.peer,
                    nonce: session.nonce,
                    from_op,
                    to_op: session.to_op,
                    namespace: header.group,
                    partition_incarnation: consensus.partition_incarnation(),
                    held_below_hole: None,
                },
            )
            .await;
        }
    }

    /// The `RangeEvicted` of a metadata repair peer, which compacted the
    /// requested range away.
    async fn on_metadata_range_evicted(
        &self,
        consensus: &VsrConsensus<B>,
        header: &RepairRangeReplyHeader,
        session: MetadataRepairSession,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        // Journal repair cannot close this gap: the serving peer
        // compacted past it, so the ops this replica is missing no
        // longer exist as WAL entries anywhere. This is the one
        // authoritative "repair is impossible" signal, and it is
        // shape-identical for every way a replica falls behind a
        // checkpoint -- a fresh node joining an already-checkpointed
        // cluster, a node whose partition healed after the quorum
        // moved on, or a restart whose gap sits below the floor. All
        // three convert here to state transfer against the peer that
        // just announced the eviction (it has the checkpoint by
        // definition), which replaces the snapshot-shaped state
        // wholesale rather than replaying ops that are gone.
        //
        // Drop the repair session and arm the transfer only from
        // `Idle`: a transfer already in flight owns the stage, and
        // its own post-install tail repair can legitimately hit
        // `RangeEvicted` again if the primary checkpointed mid
        // transfer -- that reraises through the same path, and each
        // round lifts the local floor, so it converges.
        //
        // Never as primary-elect. A transfer replaces snapshot-shaped
        // state wholesale, and this replica has a merged log parked
        // against that state naming ops it was just told it cannot
        // serve; installing under it starts the view over a log the new
        // state no longer matches. Re-target instead, and let the
        // view-change timeout escalate if nobody can serve it.
        //
        // DROP the session before returning. The serving peer follows
        // `RangeEvicted` with `RepairDone(from_op - 1)` on the same
        // nonce, and a `RepairDone` at or below `commit_min` walks
        // nothing, so `repair_chunk_walked` is trivially true and that
        // arm re-requests at once: no tick gate, no debounce, no attempt
        // burned -- an unthrottled request/reply loop across two pumps.
        // Dropping first lands the trailing frame on the `is_none`
        // guard, as it did before this arm existed.
        if consensus.is_primary_elect() {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                retained_from = header.op,
                local_commit = consensus.commit_min(),
                "merged-log repair peer evicted the requested range; \
                 re-targeting rather than transferring state mid view change"
            );
            // Definitive, not a stall: this sender has said it cannot
            // serve the window, so rotate now rather than spend a retry
            // interval on a stream that will not come. Still charge a
            // round, so a quorum that all answer this way stops asking
            // instead of cycling the ring until the timeout.
            if self.burn_metadata_repair_attempt(consensus.view()) {
                *self.metadata_repair.borrow_mut() = None;
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    from_op = session.from_op,
                    to_op = session.to_op,
                    "merged-log repair exhausted its senders; leaving the view \
                     change to its timeout"
                );
                return;
            }
            self.rotate_stalled_metadata_repair(
                consensus,
                header.replica,
                session.from_op,
                session.to_op,
            )
            .await;
            return;
        }

        // The floor must also be ABOVE the op this replica needs. A
        // peer behind the requested window walks its serve range off
        // the end and answers `RangeEvicted` at the requested floor
        // itself, having retained nothing and evicted nothing;
        // converting on that arms a transfer against a replica with
        // less state than this one and fences repair for a full
        // transfer backoff. Drop the session and let the level trigger
        // re-request from the primary instead.
        //
        // The same for a peer that has just refused this replica a
        // transfer (see `MetadataRepairSession::transfer_refused`),
        // whatever its floor: converting asks it again.
        if header.op <= consensus.commit_min() + 1 || session.transfer_refused {
            // Charge the round, and ACT on exhaustion. `gap_repair_peer`
            // re-picks the primary deterministically, so dropping the
            // session on its own re-arms the same peer at the debounce
            // interval forever: the stall path never runs, so rotation
            // is never reached and the state-transfer escalation this
            // guard replaced stays out of reach.
            let budget_spent = self.burn_metadata_repair_attempt(consensus.view());
            tracing::warn!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                retained_from = header.op,
                local_commit = consensus.commit_min(),
                transfer_refused = session.transfer_refused,
                budget_spent,
                "metadata repair peer cannot serve the requested range; dropping \
                 the session, or rotating after one retry interval once the budget \
                 is spent"
            );
            if budget_spent {
                // Not at once: when no peer can serve, each rotation ends in
                // another direct refusal and the ring cycles at network rate.
                // Hold the session for one stall round, as against a silent
                // peer, under a nonce no reply carries: the trailing
                // `RepairDone` cannot re-request, and only the stall sweep
                // rotates it.
                if let Some(live) = self.metadata_repair.borrow_mut().as_mut() {
                    live.nonce = iggy_common::random_id::get_uuid();
                    live.idle_ticks = 0;
                }
                return;
            }
            *self.metadata_repair.borrow_mut() = None;
            return;
        }
        // Only a caught-up primary serves a transfer, so no peer can serve the
        // primary itself. It leaves the view as after a lost heartbeat quorum,
        // and the next primary holds the range or can fetch it.
        if consensus.is_acting_primary() {
            *self.metadata_repair.borrow_mut() = None;
            tracing::warn!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                retained_from = header.op,
                local_commit = consensus.commit_min(),
                view = consensus.view(),
                "metadata primary needs a state transfer that no backup can serve, \
                 relinquishing leadership and probing the view"
            );
            consensus.begin_view_probe();
            return;
        }
        if consensus.state_transfer_stage() == consensus::StateTransferStage::Idle {
            *self.metadata_repair.borrow_mut() = None;
            consensus.begin_state_transfer_await();
            self.primary_rebalance.borrow_mut().reset_authority();
            tracing::info!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                retained_from = header.op,
                local_commit = consensus.commit_min(),
                attempts = self.metadata_transfer_attempts.get(),
                "metadata repair floor evicted; converting to state transfer"
            );
            if let Some(node) = consensus.members().node(header.replica) {
                self.arm_metadata_transfer(consensus, node).await;
            }
        } else {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                retained_from = header.op,
                stage = ?consensus.state_transfer_stage(),
                "metadata repair range evicted while a transfer is already in flight"
            );
        }
    }

    /// The `RepairDone` of a partition repair round: complete the repair, turn
    /// a refused floor into a state transfer, or pull the next chunk.
    async fn on_partition_repair_done(
        &self,
        partition: &mut IggyPartition<B, SB>,
        header: &RepairRangeReplyHeader,
        config: &PartitionsConfig,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        // `complete_repair` walks the window and clears the session
        // only when the LOCAL commit frontier reached the requested
        // op (the peer's served-through claim proves nothing about
        // delivery on a lossy bus). Proof moves backward through gaps,
        // then may need a higher canonical header's body. Either change
        // pulls the next chunk without waiting for the retry timer, and so
        // do a held run that reached the chunk just requested, a
        // floor-held resident prefix that grew and an unproven walk that
        // gained ops below its hole. A shorter run is left to the retry
        // timer.
        let refused = partition.repair().copied();
        if let partitions::RepairConclusion::FloorRefused { floor, to_op } =
            partition.complete_repair(config).await
        {
            self.on_partition_floor_refused(partition, header, (floor, to_op), refused)
                .await;
            return;
        }
        if let Some(live) = partition.repair() {
            let repaired_through = partition.held_through();
            let proof_op = partition.consensus().view_log_repair_op();
            let pull_from = proof_op
                .filter(|&op| op != live.from_op)
                .or_else(|| {
                    partition_repair_next_chunk(
                        live.requested_from,
                        repaired_through,
                        live.fetch_to_op,
                    )
                })
                .or_else(|| partition.next_proof_walk_pull())
                .or_else(|| partition.next_floor_pull());
            let flow_replays = self
                .plane
                .inner()
                .1
                .0
                .primary_replays_missing_ops(IggyNamespace::from_raw(header.group), partition);
            let next = pull_from.and_then(|from_op| {
                // The stall retry pulls the window once the flow of the
                // primary stops bringing it.
                if !partition.repair_fetch_ready() || flow_replays {
                    partition.repair_mut()?.requested_from = None;
                    return None;
                }
                let repair = partition.repair_mut()?;
                repair.from_op = from_op;
                repair.requested_from = Some(from_op);
                repair.idle_ticks = 0;
                Some((repair.peer, repair.nonce, from_op, repair.fetch_to_op))
            });
            if let Some((peer, nonce, from_op, to_op)) = next {
                partition.note_repair_request();
                let to_op = partition.repair_request_to_op(from_op, to_op);
                self.send_request_prepares(
                    partition.consensus(),
                    PreparesRequest {
                        target: peer,
                        nonce,
                        from_op,
                        to_op,
                        namespace: header.group,
                        partition_incarnation: partition.created_revision(),
                        held_below_hole: partition.note_requested_ops(from_op, to_op),
                    },
                )
                .await;
            }
        } else {
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                through_op = header.op,
                "partition journal repair complete"
            );
        }
    }

    /// Act on a repair floor that `header.replica` refused: re-target the
    /// merged-log repair of a primary-elect, or convert a backup's repair to a
    /// state transfer.
    async fn on_partition_floor_refused(
        &self,
        partition: &mut IggyPartition<B, SB>,
        header: &RepairRangeReplyHeader,
        (floor, to_op): (u64, u64),
        refused: Option<partitions::RepairSession>,
    ) where
        B: MessageBus,
    {
        // A source refused the merged log's window. A walk over its memory
        // budget refuses at `commit_min` instead and keeps its transfer.
        if let Some(refused) = refused
            && partition.consensus().is_primary_elect()
            && floor > partition.consensus().commit_min()
            && !partition.requires_state_transfer()
        {
            self.retarget_refused_view_repair(partition, refused, header.replica)
                .await;
            return;
        }
        if partition.consensus().state_transfer_stage() == consensus::StateTransferStage::Idle
            && partition.transfer_rearm.is_none()
        {
            // Repair proved the gap below the floor is neither
            // locally durable nor repairable: the one authoritative
            // "repair is impossible" signal. Arm from Idle only; a
            // transfer already in flight owns the stage, and its own
            // post-install tail repair can re-raise through this
            // path, each round lifting the floor, so it converges.
            // A pending scheduled re-arm owns recovery likewise --
            // arming here would defeat its backoff.
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                floor,
                to_op,
                peer = header.replica,
                attempts = partition.transfer_attempts(),
                "partition repair floor unreachable; converting to state transfer"
            );
            // Same reason as the StartView arm: this id becomes
            // `session.peer` and later reaches the peer rotation.
            if self.member_is_known(
                partition.consensus().replica_count(),
                header.replica,
                "RepairRangeReply",
            ) {
                self.arm_partition_transfer(partition, header.replica).await;
                #[cfg(feature = "simulator")]
                if let Some(mut record) = self.transfer_record(partition) {
                    record.refused_floor(floor);
                }
            }
        } else {
            // The refusal cleared the repair session, so falling
            // through would log "repair complete" right after
            // the refusal diagnostic. The in-flight transfer (or
            // the scheduled re-arm) owns recovery from here.
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                floor,
                to_op,
                "partition repair floor refused; transfer in flight or scheduled"
            );
        }
    }

    /// Re-target a primary-elect's merged-log repair after `refusing` answered
    /// that it compacted the window, as the metadata plane does.
    ///
    /// Never a transfer: only a settled primary serves one, and the session
    /// would drop the repaired prepares this view needs. The refusal is
    /// definitive, not a stall, so the next source is asked at once. Each one
    /// still charges a round of the repair budget, which a new view restarts.
    /// Once the rounds are spent, the session stays with the refusing source,
    /// so its stall retry paces the asking until the view-change timeout moves
    /// the group on.
    async fn retarget_refused_view_repair(
        &self,
        partition: &mut IggyPartition<B, SB>,
        refused: partitions::RepairSession,
        refusing: u8,
    ) where
        B: MessageBus,
    {
        let spent = partition.burn_repair_attempt();
        tracing::warn!(
            target: "shard",
            shard = self.id,
            namespace_raw = partition.consensus().group(),
            peer = refusing,
            from_op = refused.from_op,
            spent,
            "merged-log repair peer evicted the requested range; re-targeting rather than \
             transferring state mid view change"
        );
        if spent {
            partition.set_repair(Some(partitions::RepairSession {
                floor: None,
                floor_pulled_from: 0,
                idle_ticks: 0,
                ..refused
            }));
            return;
        }
        // The last recount or arming site counted the refused session, which
        // the refusal cleared. Its slot goes back first, as a backup's
        // rotation in `rotate_stalled_repair` gives it back, or at the ceiling
        // the request below would ask nobody.
        self.partition_repairs_inflight
            .set(self.partition_repairs_inflight.get().saturating_sub(1));
        self.request_partition_view_repair(
            partition,
            refused.from_op,
            refused.fetch_to_op,
            Some(refusing),
        )
        .await;
    }

    /// Ask `target` to stream its journaled prepares in `[from_op, to_op]`
    /// for `namespace`; answered by `RepairPrepare` frames terminated with
    /// `RepairDone` (prefixed by `RangeEvicted` when the front of the range
    /// is no longer retained). `held_below_hole` is the highest op that a
    /// partition holds below the hole of its unproven proof walk.
    pub(super) async fn send_request_prepares<P>(
        &self,
        consensus: &VsrConsensus<B, P>,
        mut request: PreparesRequest,
    ) where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
    {
        // Proof walks backward. End the chunk at its hole instead of re-serving
        // the already held suffix for every missing predecessor.
        if let Some(missing) = consensus.view_log_repair_op() {
            if consensus.view_log_entry_proven(missing) {
                request.from_op = missing;
                request.to_op = request.to_op.max(missing);
            } else {
                request.from_op = missing
                    .saturating_sub(self.repair_chunk_max.get() - 1)
                    .max(consensus.commit_min() + 1)
                    .max(request.held_below_hole.map_or(0, |held| held + 1));
                request.to_op = missing;
            }
        }
        let PreparesRequest {
            target,
            nonce,
            from_op,
            to_op,
            namespace,
            partition_incarnation,
            ..
        } = request;
        if from_op == 0 || from_op > to_op {
            return;
        }
        let message = prepares_request(
            consensus,
            nonce,
            from_op..=to_op,
            namespace,
            partition_incarnation,
        );
        if consensus.send_to_member(target, message).await.is_err() {
            // The stall retry re-requests; without this line a dead peer
            // channel makes repair look like a silent server-side refusal.
            tracing::warn!(
                target: "shard",
                shard = self.id,
                target,
                from_op,
                to_op,
                namespace_raw = namespace,
                "request-prepares send failed; stall retry will re-request"
            );
        }
    }

    /// Send a stored prepare (raw journal bytes) as a `RepairPrepare` frame:
    /// the command byte is rewritten on an owned copy, because a verbatim
    /// `Prepare` would hit the live view fence on the receiver while
    /// `RepairPrepare` routes to the fence-free repair ingest.
    /// Returns whether the frame was handed to the bus: `send_to_replica`
    /// is a non-blocking try-send, so under a queue-full burst op N can be
    /// dropped while N+1 lands. Callers must not advance their
    /// served-through watermark past a failed send, or the terminating
    /// `RepairDone` reports ops that were never delivered.
    async fn send_repair_prepare(&self, node: u8, entry: Frozen<MESSAGE_ALIGN>) -> bool
    where
        B: MessageBus,
    {
        const COMMAND_OFFSET: usize = std::mem::offset_of!(GenericHeader, command);
        let mut owned =
            server_common::iobuf::Owned::<MESSAGE_ALIGN>::copy_from_slice(entry.as_slice());
        owned.as_mut_slice()[COMMAND_OFFSET] = Command::RepairPrepare as u8;
        let Ok(message) = Message::<GenericHeader>::try_from(owned) else {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                "repair prepare bytes failed message framing"
            );
            return false;
        };
        self.bus
            .send_to_replica(node, message.into_frozen())
            .await
            .is_ok()
    }

    #[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
    pub(super) async fn send_repair_range_reply(
        &self,
        RepairRangeReply {
            cluster,
            self_id,
            node,
            command,
            nonce,
            op,
            namespace,
            partition_incarnation,
            configuration_epoch,
        }: RepairRangeReply,
    ) where
        B: MessageBus,
    {
        let msg = Message::<RepairRangeReplyHeader>::new(size_of::<RepairRangeReplyHeader>())
            .transmute_header(|_, h: &mut RepairRangeReplyHeader| {
                h.command = command;
                h.cluster = cluster;
                h.replica = self_id;
                h.nonce = nonce;
                h.op = op;
                h.group = namespace;
                h.partition_incarnation = partition_incarnation;
                h.configuration_epoch = configuration_epoch;
                h.size = size_of::<RepairRangeReplyHeader>() as u32;
                h.seal();
            });
        // A lost reply is not sent again here: the stall retry of the requester
        // asks for the range again.
        let _: Option<()> = self
            .bus
            .send_to_replica(node, msg.into_generic().into_frozen())
            .await
            .ok();
    }
}

/// Where the frames of one partition serve go, fixed before its first send.
struct PartitionServe {
    /// The node of the requester.
    node: u8,
    cluster: u128,
    /// The replica that serves.
    self_id: u8,
    /// A replay to a voter, not a pull repair.
    live: bool,
}

/// The prepares that [`take_partition_range`] took for one serve.
struct TakenRange {
    from_op: u64,
    to_op: u64,
    /// The first op that the journal still holds.
    retained_from: u64,
    /// The range starts below `retained_from`, so the serve starts there.
    range_evicted: bool,
    /// One entry per op from `from_op`. `None` stands for a body that the
    /// ring released and no read brought back yet.
    entries: Vec<Option<Frozen<MESSAGE_ALIGN>>>,
    /// The ops whose bodies must be read back from their segments.
    released: Vec<partitions::EvictedHeader>,
}

/// A `RequestPrepares` frame for `ops` under `nonce`.
#[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
pub fn prepares_request<B, P>(
    consensus: &VsrConsensus<B, P>,
    nonce: u128,
    ops: RangeInclusive<u64>,
    namespace: u64,
    partition_incarnation: u64,
) -> Frozen<MESSAGE_ALIGN>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>())
        .transmute_header(|_, h: &mut RequestPreparesHeader| {
            h.command = Command::RequestPrepares;
            h.cluster = consensus.cluster();
            h.replica = consensus.replica();
            h.view = consensus.view();
            h.nonce = nonce;
            h.from_op = *ops.start();
            h.to_op = *ops.end();
            h.group = namespace;
            h.partition_incarnation = partition_incarnation;
            h.configuration_epoch = consensus.configuration_epoch();
            h.size = size_of::<RequestPreparesHeader>() as u32;
            h.seal();
        })
        .into_generic()
        .into_frozen()
}

/// Check and take every prepare of one partition serve before its first
/// send. `None` when the op that the request starts at cannot be served:
/// the view log does not prove it, or a live replay starts below the
/// retained range.
fn take_partition_range<B, SB>(
    partition: &IggyPartition<B, SB>,
    header: &RequestPreparesHeader,
    live: bool,
    mut landed: Option<&mut partitions::ReleasedBodies>,
    repair_chunk_max: u64,
) -> Option<TakenRange>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let target = header.replica;
    // The frontier bounds the serve, not `commit_max` alone, mirroring the
    // metadata twin: a rejoining backup needs the BODIES of the adopted
    // suffix above the commit point. Its ack for those ops is withheld
    // until the body is journaled, and the primary's retransmit is dropped
    // by the backup gap check (adoption already advanced its sequencer to
    // the head), so repair is the only channel that can deliver them.
    let to_op = if live {
        header
            .to_op
            .min(partition.consensus().sequencer().current_sequence())
    } else {
        repair_serve_ceiling(header, partition.consensus())
    };
    let fence_floor = partition.view_fenced().then(|| partition.fence_floor());
    // An empty journal must report its repair floor so a peer can request a state transfer.
    let retained_from = partition
        .log
        .journal()
        .inner
        .repair_retained_from()
        .unwrap_or_else(|| partition.consensus().commit_min().saturating_add(1));
    let consensus = partition.consensus();
    let journal = &partition.log.journal().inner;
    let repairing_view = !live
        && consensus.status() == Status::ViewChange
        && header.view == consensus.view()
        && target == consensus.primary_index(header.view);
    let can_serve = |op| {
        consensus.view_log_entry_proven(op)
            || (repairing_view
                && op == consensus.dvc_commit()
                && journal
                    .repair_header(op)
                    .is_some_and(|held| consensus.adopted_view_committed(&held)))
    };
    // The vote of this view marked every journaled op from its commit point
    // up and outside the unproven range present, fence or not, so its
    // candidate is owed the body. The merge chose the header and checks the
    // body against it. Below that point the merge took no header from this
    // vote, and a fenced op there has nothing to check it against.
    let vote_floor = consensus.dvc_commit();
    let offered = |op| {
        repairing_view && op >= vote_floor && !consensus.view_log_unproven_range().contains(&op)
    };
    let mut from_op = header.from_op;
    if !can_serve(from_op) {
        return None;
    }
    let range_evicted = retained_from > from_op;
    if range_evicted {
        if live {
            return None;
        }
        from_op = retained_from;
    }
    let chunk_ops_max = if live {
        REPAIR_BYTES_MAX / size_of::<PrepareHeader>() as u64
    } else {
        repair_chunk_max
    };
    let chunk_end = to_op.min(from_op.saturating_add(chunk_ops_max - 1));
    // Every op is checked and taken before the first await. A body that the
    // ring released comes from `landed`, and `None` stands for one that no
    // read brought back yet.
    let mut entries = Vec::new();
    let mut released = Vec::new();
    let mut response_bytes = 0;
    for op in from_op..=chunk_end {
        if !can_serve(op) {
            break;
        }
        let (held, evicted) = match journal.repair_header(op) {
            Some(held) => (held, None),
            None => match journal.evicted_header(op) {
                Some(evicted) => (*evicted.header(), Some(evicted)),
                None => break,
            },
        };
        if !fenced_serve_admits(fence_floor, op, || {
            offered(op) || partition.consensus().adopted_view_vouches_for(&held)
        }) {
            break;
        }
        let size = u64::from(held.size);
        if response_bytes > 0 && response_bytes + size > REPAIR_BYTES_MAX {
            break;
        }
        if live && !consensus.replication_window_takes(target, response_bytes, size) {
            break;
        }
        response_bytes += size;
        if let Some(evicted) = evicted {
            let body = landed
                .as_deref_mut()
                .and_then(|landed| landed.take(&evicted));
            if body.is_none() {
                released.push(evicted);
            }
            entries.push(body);
        } else {
            let Some(entry) = journal.repair_entry(op) else {
                break;
            };
            entries.push(Some(entry));
        }
    }
    Some(TakenRange {
        from_op,
        to_op,
        retained_from,
        range_evicted,
        entries,
        released,
    })
}

/// Whether the log that the view merged names a different prepare at the op
/// of `header`. A blank entry and an op that the log omits constrain nothing.
fn disagrees_with_merged_log<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    header: &PrepareHeader,
) -> bool {
    consensus
        .with_pending_view_log(|pending| {
            pending
                .headers
                .iter()
                .chain(pending.committed_elsewhere.iter())
                .find(|expected| {
                    expected.op == header.op && dvc_header_kind(expected) != DvcHeaderKind::Blank
                })
                .is_some_and(|expected| expected.checksum != header.checksum)
        })
        .unwrap_or(false)
}

/// What the current view proves about the repaired metadata prepare
/// `header`, read against the journal.
fn repaired_metadata_evidence<B, J>(
    consensus: &VsrConsensus<B>,
    journal: &J,
    header: &PrepareHeader,
) -> RepairEvidence
where
    B: MessageBus,
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
                  targets the server builds for"
    )]
    let held_at = |op: u64| {
        journal
            .header(op as usize)
            .map(|held| (*held, consensus.view_log_entry_proven(op)))
    };
    consensus
        .with_pending_view_log(|pending| {
            repaired_prepare_evidence(header, consensus.view(), Some(pending), held_at)
        })
        .unwrap_or_else(|| repaired_prepare_evidence(header, consensus.view(), None, held_at))
}

/// Contiguous-frontier advance, mirroring
/// `apply_repaired_prepare`: DVC advertises the sequencer, so a
/// hole below a repaired op must stall the advance rather than
/// mint an election candidate with an unwalkable log.
fn advance_repaired_frontier<B, J>(consensus: &VsrConsensus<B>, journal: &J)
where
    B: MessageBus,
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let previous_frontier = consensus.sequencer().current_sequence();
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`Journal::header` takes the op as a usize, which holds every op on the 64-bit \
                  targets the server builds for"
    )]
    let update = repaired_frontier_update(previous_frontier, |op| {
        journal.header(op as usize).map(|header| *header)
    });
    if let Some((frontier, frontier_checksum)) = update {
        consensus.sequencer().set_sequence(frontier);
        consensus.set_last_prepare_checksum(frontier_checksum);
    }
}
