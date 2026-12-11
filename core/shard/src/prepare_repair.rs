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
    IggyShard, MetadataStm, REPAIR_BYTES_MAX, claims_metadata_group, fenced_serve_admits,
    partition_repair_next_chunk, prove_partition_view_log_again, repair_chunk_walked,
    repair_op_in_scope, repair_serve_ceiling, send_replayed_prepare,
};
use partitions::state_transfer::TransferPeer;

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
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::RepairIngest;
use server_common::iobuf::Frozen;
use server_common::sharding::IggyNamespace;
use server_common::{MESSAGE_ALIGN, Message};
use std::io;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    #[allow(clippy::future_not_send)]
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

    #[allow(clippy::future_not_send)]
    pub(super) async fn on_request_prepares(&self, msg: &Message<RequestPreparesHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        self.serve_prepares(msg, false, None, None).await;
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
    #[allow(clippy::future_not_send, clippy::too_many_lines)]
    pub(super) async fn serve_prepares(
        &self,
        msg: &Message<RequestPreparesHeader>,
        live: bool,
        mut landed: Option<&mut partitions::ReleasedBodies>,
        learner: Option<u8>,
    ) -> Option<u64>
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let header = *msg.header();
        let target = header.replica;
        // Pull repair keeps its configured operation limit. Live partition
        // replay uses the byte bound so small prepares can fill each turn.
        let repair_chunk_max = self.repair_chunk_max.get();
        let planes = self.plane.inner();
        if let Some(ref consensus) = planes.0.consensus
            && consensus.group() == header.group
        {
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
            let Some(journal) = planes.0.journal.as_ref() else {
                return Some(header.from_op.saturating_sub(1));
            };
            let journal = journal.handle();
            let cluster = consensus.cluster();
            let self_id = consensus.replica();
            let to_op = if live {
                header.to_op.min(consensus.sequencer().current_sequence())
            } else {
                repair_serve_ceiling(&header, consensus)
            };
            // Skip the compacted prefix (below the snapshot floor) in one
            // RangeEvicted notice, then serve contiguously until the range
            // ends or the WAL runs out.
            //
            // Floored, not just walked up to: `validate` asks only for
            // `1 <= from_op <= to_op`, and the walk steps op by op with no `.await`,
            // so a peer sending `from_op = 1` against a large compacted frontier pins
            // the pump against a 10 ms tick. Nothing at or below the watermark is
            // servable anyway. The partition arm jumps to `retained_from` likewise.
            let mut from_op = header.from_op.max(journal.snapshot_op() + 1);
            if !consensus.view_log_entry_proven(from_op) {
                return Some(header.from_op.saturating_sub(1));
            }
            #[allow(clippy::cast_possible_truncation)]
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
                self.send_repair_range_reply(
                    cluster,
                    self_id,
                    node,
                    Command::RangeEvicted,
                    header.nonce,
                    from_op,
                    header.group,
                    consensus.partition_incarnation(),
                    consensus.configuration_epoch(),
                )
                .await;
                self.send_repair_range_reply(
                    cluster,
                    self_id,
                    node,
                    Command::RepairDone,
                    header.nonce,
                    header.from_op.saturating_sub(1),
                    header.group,
                    consensus.partition_incarnation(),
                    consensus.configuration_epoch(),
                )
                .await;
                return Some(header.from_op.saturating_sub(1));
            }
            if from_op > header.from_op {
                if live {
                    return Some(header.from_op.saturating_sub(1));
                }
                self.send_repair_range_reply(
                    cluster,
                    self_id,
                    node,
                    Command::RangeEvicted,
                    header.nonce,
                    from_op,
                    header.group,
                    consensus.partition_incarnation(),
                    consensus.configuration_epoch(),
                )
                .await;
            }
            let chunk_end = to_op.min(from_op.saturating_add(repair_chunk_max - 1));
            let mut served_through = from_op.saturating_sub(1);
            for op in from_op..=chunk_end {
                if !consensus.view_log_entry_proven(op) {
                    break;
                }
                #[allow(clippy::cast_possible_truncation)]
                let Some(entry_header) = journal.header(op as usize).map(|h| *h) else {
                    break;
                };
                // Each earlier frame of this loop is already sent.
                if live
                    && !consensus.replication_window_takes(target, 0, u64::from(entry_header.size))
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
            if let Some(learner) = learner {
                planes.0.note_staged(learner, served_through);
            }
            if !live {
                self.send_repair_range_reply(
                    cluster,
                    self_id,
                    node,
                    Command::RepairDone,
                    header.nonce,
                    served_through,
                    header.group,
                    consensus.partition_incarnation(),
                    consensus.configuration_epoch(),
                )
                .await;
            }
            return Some(served_through);
        }
        let namespace = IggyNamespace::from_raw(header.group);
        let Some(partition) = planes.1.0.get_mut_by_ns(&namespace) else {
            return Some(header.from_op.saturating_sub(1));
        };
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
        if let Some(learner) = learner {
            partition.note_staged(learner, header.from_op.saturating_sub(1));
        }
        let cluster = partition.consensus().cluster();
        let self_id = partition.consensus().replica();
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
            repair_serve_ceiling(&header, partition.consensus())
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
        let mut from_op = header.from_op;
        if !can_serve(from_op) {
            return Some(header.from_op.saturating_sub(1));
        }
        let range_evicted = retained_from > from_op;
        if range_evicted {
            if live {
                return Some(header.from_op.saturating_sub(1));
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
                partition.consensus().adopted_view_vouches_for(&held)
            }) {
                break;
            }
            let size = u64::from(held.size);
            if response_bytes > 0 && response_bytes + size > REPAIR_BYTES_MAX {
                break;
            }
            if live
                && !partition
                    .consensus()
                    .replication_window_takes(target, response_bytes, size)
            {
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
        if landed.is_none() && !released.is_empty() {
            // Bodies that lie back to back in a segment take one read. Nothing
            // goes out before they land, so the frames keep op order.
            let read = partitions::ReleasedRead::new(&partition.log, released);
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
        if range_evicted {
            self.send_repair_range_reply(
                cluster,
                self_id,
                node,
                Command::RangeEvicted,
                header.nonce,
                retained_from,
                header.group,
                partition.created_revision(),
                partition.consensus().configuration_epoch(),
            )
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
            self.send_repair_range_reply(
                cluster,
                self_id,
                node,
                Command::RepairDone,
                header.nonce,
                served_through,
                header.group,
                partition.created_revision(),
                partition.consensus().configuration_epoch(),
            )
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
        if let Some(learner) = learner
            && !range_evicted
        {
            partition.note_staged(learner, served_through);
        }
        Some(served_through)
    }

    /// Ingest one repaired prepare. Metadata journals it into the WAL (the
    /// commit walk at `RepairDone` applies it); partitions journal + stage it
    /// through the same apply path as live replication, minus fence and ack.
    #[allow(clippy::future_not_send, clippy::too_many_lines)]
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
        ) {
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
                .unwrap_or_else(|| {
                    repair_op_in_scope(None, is_primary_elect, commit_min, header.op)
                });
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
            let disagrees = consensus
                .with_pending_view_log(|pending| {
                    pending
                        .headers
                        .iter()
                        .chain(pending.committed_elsewhere.iter())
                        .find(|expected| {
                            expected.op == header.op
                                && dvc_header_kind(expected) != DvcHeaderKind::Blank
                        })
                        .is_some_and(|expected| expected.checksum != header.checksum)
                })
                .unwrap_or(false);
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
            let Some(journal) = planes.0.journal.as_ref() else {
                return;
            };
            let journal = journal.handle();
            #[allow(clippy::cast_possible_truncation)]
            let resident_checksum = journal.header(header.op as usize).map(|held| held.checksum);
            // Even a resident body needs current-view evidence before it can close a proof gap.
            #[allow(clippy::cast_possible_truncation)]
            let held_at = |op: u64| {
                journal
                    .header(op as usize)
                    .map(|held| (*held, consensus.view_log_entry_proven(op)))
            };
            let evidence = consensus
                .with_pending_view_log(|pending| {
                    repaired_prepare_evidence(&header, consensus.view(), Some(pending), held_at)
                })
                .unwrap_or_else(|| {
                    repaired_prepare_evidence(&header, consensus.view(), None, held_at)
                });
            if evidence == RepairEvidence::Contradicted
                || (evidence == RepairEvidence::Unproven
                    && !consensus.view_log_proof_covers(header.op))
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
                // Also on a conflict: a divergent removal that failed (a busy or
                // failed WAL rewrite) leaves the fence on this op, and on a backup
                // only this op's repair proves the log again.
                if closes_proof_gap {
                    self.reconcile_metadata_view_divergence().await;
                }
                return;
            }
            // Journal only in a state the superblock holds. A refill toward a view
            // this replica has not proven is no history of its certified view, and a
            // restart drops it only when it finds that later view recorded.
            if !planes.0.persist_superblock_if_needed(consensus).await {
                return;
            }
            // A WAL trim can start during the superblock write above, and the
            // append would wait for it on the pump. Dropped as a lost frame is:
            // the repair fetches the op again.
            if planes.0.checkpoint_trim_pending() {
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
                let _journal_writes = planes.0.hold_journal_writes().await;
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
            // Contiguous-frontier advance, mirroring
            // `apply_repaired_prepare`: DVC advertises the sequencer, so a
            // hole below a repaired op must stall the advance rather than
            // mint an election candidate with an unwalkable log.
            let previous_frontier = consensus.sequencer().current_sequence();
            #[allow(clippy::cast_possible_truncation)]
            let update = repaired_frontier_update(previous_frontier, |op| {
                journal.header(op as usize).map(|header| *header)
            });
            if let Some((frontier, frontier_checksum)) = update {
                consensus.sequencer().set_sequence(frontier);
                consensus.set_last_prepare_checksum(frontier_checksum);
            }
            if closes_proof_gap {
                self.reconcile_metadata_view_divergence().await;
            }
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
        let closes_proof_gap = partition
            .consensus()
            .view_log_repair_op()
            .is_none_or(|op| op == header.op);
        let ingest = partition.apply_repaired_prepare(msg).await;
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

    /// Repair stream terminator: `RangeEvicted` settles the partition commit
    /// floor candidate; `RepairDone` runs the commit walk over the repaired
    /// window and closes the session.
    #[allow(clippy::future_not_send, clippy::too_many_lines)]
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
                    let before = consensus.commit_min();
                    planes.0.commit_journal().await;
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
                            session.peer,
                            session.nonce,
                            from_op,
                            session.to_op,
                            header.group,
                            consensus.partition_incarnation(),
                            None,
                        )
                        .await;
                    }
                }
                Command::RangeEvicted => {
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
                        self.arm_metadata_transfer(consensus, header.replica).await;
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
                if let partitions::RepairConclusion::FloorRefused { floor, to_op } =
                    partition.complete_repair(&config).await
                {
                    if partition.consensus().state_transfer_stage()
                        == consensus::StateTransferStage::Idle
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
                            partition.consensus().begin_state_transfer_await();
                            self.arm_partition_transfer(partition, header.replica).await;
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
                    return;
                }
                if partition.repair().is_none() {
                    tracing::info!(
                        target: "shard",
                        shard = self.id,
                        namespace_raw = header.group,
                        through_op = header.op,
                        "partition journal repair complete"
                    );
                } else {
                    let repaired_through = partition.held_through();
                    let proof_op = partition.consensus().view_log_repair_op();
                    let from_op = partition
                        .repair()
                        .and_then(|live| {
                            proof_op.filter(|&op| op != live.from_op).or_else(|| {
                                partition_repair_next_chunk(
                                    live.requested_from,
                                    repaired_through,
                                    live.fetch_to_op,
                                )
                            })
                        })
                        .or_else(|| partition.next_proof_walk_pull())
                        .or_else(|| partition.next_floor_pull());
                    let next = from_op.and_then(|from_op| {
                        if !partition.repair_fetch_ready() {
                            partition.repair_mut()?.requested_from = None;
                            return None;
                        }
                        let live = partition.repair_mut()?;
                        live.from_op = from_op;
                        live.requested_from = Some(from_op);
                        Some((live.peer, live.nonce, from_op, live.fetch_to_op))
                    });
                    if let Some((peer, nonce, from_op, to_op)) = next {
                        self.send_request_prepares(
                            partition.consensus(),
                            peer,
                            nonce,
                            from_op,
                            to_op,
                            header.group,
                            partition.created_revision(),
                            partition.note_proof_walk_request(),
                        )
                        .await;
                    }
                }
            }
            _ => {}
        }
    }

    /// Ask `target` to stream its journaled prepares in `[from_op, to_op]`
    /// for `namespace`; answered by `RepairPrepare` frames terminated with
    /// `RepairDone` (prefixed by `RangeEvicted` when the front of the range
    /// is no longer retained). `held_below_hole` is the highest op that a
    /// partition holds below the hole of its unproven proof walk.
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::future_not_send, clippy::cast_possible_truncation)]
    pub(super) async fn send_request_prepares<P>(
        &self,
        consensus: &VsrConsensus<B, P>,
        target: u8,
        nonce: u128,
        from_op: u64,
        to_op: u64,
        namespace: u64,
        partition_incarnation: u64,
        held_below_hole: Option<u64>,
    ) where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
    {
        // Proof walks backward. End the chunk at its hole instead of re-serving
        // the already held suffix for every missing predecessor, and start it
        // above the ops held below the hole, which the donor would serve first.
        let (from_op, to_op) = consensus
            .view_log_repair_op()
            .map_or((from_op, to_op), |missing| {
                if consensus.view_log_entry_proven(missing) {
                    return (missing, to_op.max(missing));
                }
                (
                    missing
                        .saturating_sub(self.repair_chunk_max.get() - 1)
                        .max(consensus.commit_min() + 1)
                        .max(held_below_hole.map_or(0, |held| held + 1)),
                    missing,
                )
            });
        if from_op == 0 || from_op > to_op {
            return;
        }
        let msg = Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>())
            .transmute_header(|_, h: &mut RequestPreparesHeader| {
                h.command = Command::RequestPrepares;
                h.cluster = consensus.cluster();
                h.replica = consensus.replica();
                h.view = consensus.view();
                h.nonce = nonce;
                h.from_op = from_op;
                h.to_op = to_op;
                h.group = namespace;
                h.partition_incarnation = partition_incarnation;
                h.configuration_epoch = consensus.configuration_epoch();
                h.size = size_of::<RequestPreparesHeader>() as u32;
                h.seal();
            });
        if consensus
            .send_to_member(target, msg.into_generic().into_frozen())
            .await
            .is_err()
        {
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
    #[allow(clippy::future_not_send)]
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

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::future_not_send, clippy::cast_possible_truncation)]
    pub(super) async fn send_repair_range_reply(
        &self,
        cluster: u128,
        self_id: u8,
        node: u8,
        command: Command,
        nonce: u128,
        op: u64,
        namespace: u64,
        partition_incarnation: u64,
        configuration_epoch: u64,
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
        let _ = self
            .bus
            .send_to_replica(node, msg.into_generic().into_frozen())
            .await;
    }
}
