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

use crate::prepare_repair::{RepairRangeReply, prepares_request};
use crate::{IggyShard, MetadataStm, control_body_checksum, control_suffix_body_verified};
use consensus::{
    Consensus, MetadataHandle, Sequencer, StateTransferStage, VsrConsensus,
    verify_prepare_integrity,
};
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::{
    CHECKSUM_UNSEALED, Command, ConsensusHeader, HEADER_SIZE, PrepareHeader,
    RepairRangeReplyHeader, RequestPreparesHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::{StreamsFrontend, metadata_wal_head};
use metadata::stm::cluster::node_mask;
use metadata::{CommitWalkStop, FloorEntry};
use server_common::Message;
use server_common::iobuf::Owned;
use std::cell::Cell;

/// What this node knows of a metadata cut that it has not entered yet.
#[derive(Default)]
pub struct CutProgress {
    pub(super) pull: Cell<Option<CutPull>>,
    entrants: Cell<EpochEntrants>,
    forgotten_view: Cell<Option<ForgottenView>>,
}

/// An adopted view that this node forgot ahead of a truncation from
/// `from_op`, in the configuration epoch and log view that it held after.
/// The truncation can fail over an entry that it keeps, and the next request
/// can then ask for an op above `from_op`.
#[derive(Clone, Copy)]
struct ForgottenView {
    configuration_epoch: u64,
    log_view: u32,
    from_op: u64,
}

#[derive(Clone, Copy)]
pub struct CutPull {
    op: u64,
    pub(super) node: u8,
    nonce: u128,
    sent_at: u64,
    pub(super) transfer_epoch: Option<u64>,
}

impl CutPull {
    fn accepts<B: MessageBus>(
        self,
        consensus: &VsrConsensus<B>,
        envelope: &RepairRangeReplyHeader,
        sender: u8,
    ) -> bool {
        (self.op, self.node, self.nonce) == (envelope.op, sender, envelope.nonce)
            && envelope.replica == sender
            && matches!(
                envelope.command,
                Command::RepairDone | Command::RangeEvicted
            )
            && envelope.cluster == consensus.cluster()
            && envelope.group == consensus.group()
            && envelope.partition_incarnation == 0
            && envelope.configuration_epoch > consensus.configuration_epoch()
    }
}

/// The nodes seen past one configuration epoch of the metadata group.
#[derive(Clone, Copy, Default)]
struct EpochEntrants {
    epoch: u64,
    nodes: u32,
}

impl<B: MessageBus, MJ, S, M, T, SB: SuperblockStore> IggyShard<B, MJ, S, M, T, SB> {
    /// The nodes that sent a metadata frame of a newer epoch than the one this
    /// node is in. Each stored the cut out of this epoch before it entered.
    pub fn nodes_past_metadata_epoch(&self) -> u32 {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return 0;
        };
        let seen = self.metadata_cut.entrants.get();
        if seen.epoch == consensus.configuration_epoch() {
            seen.nodes
        } else {
            0
        }
    }

    pub(super) fn note_node_past_metadata_epoch(&self, node: u8) {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return;
        };
        self.metadata_cut.entrants.set(EpochEntrants {
            epoch: consensus.configuration_epoch(),
            nodes: self.nodes_past_metadata_epoch() | node_mask(&[node]),
        });
    }

    /// Send each of `nodes` a frame that names the metadata epoch of this node.
    /// A node in a newer epoch answers with a frame of its own.
    pub async fn announce_metadata_epoch(&self, nodes: &[u8]) {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return;
        };
        for &node in nodes {
            let probe = consensus.storage_view_probe().into_generic().into_frozen();
            // A lost frame is not sent again here. A removed voter asks again.
            let _: Option<()> = self.bus.send_to_replica(node, probe).await.ok();
        }
    }

    /// Ask `node`, which sent a frame of a newer epoch, for the next op out of
    /// this epoch. The configuration that this node holds may not name `node`,
    /// and every voter that it does name may be gone.
    pub(super) fn request_metadata_cut_history<'a>(
        &'a self,
        consensus: &'a VsrConsensus<B>,
        node: u8,
    ) -> LocalBoxFuture<'a, ()>
    where
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        Box::pin(async move {
            if self.metadata_cut.pull.get().is_some_and(|pull| {
                pull.transfer_epoch.is_some()
                    && self
                        .metadata_transfer
                        .borrow()
                        .as_ref()
                        .is_some_and(|session| session.node == pull.node)
            }) {
                return;
            }
            self.reconcile_metadata_view_divergence().await;
            let Some(journal) = self.plane.metadata().journal.as_ref() else {
                return;
            };
            let op = next_cut_op(consensus, journal.handle());
            let now = self.ticks();
            if self.metadata_cut.pull.get().is_some_and(|pull| {
                pull.op == op
                    && now.saturating_sub(pull.sent_at) < consensus.request_start_view_ticks()
            }) {
                return;
            }
            let nonce = iggy_common::random_id::get_uuid();
            self.metadata_cut.pull.set(Some(CutPull {
                op,
                node,
                nonce,
                sent_at: now,
                transfer_epoch: None,
            }));
            // A lost request is sent again at a later frame of the newer epoch.
            let _: Option<()> = consensus
                .send_to_node(
                    node,
                    prepares_request(consensus, nonce, op..=op, consensus.group(), 0),
                )
                .await
                .ok();
        })
    }

    pub(super) fn serve_metadata_cut_history<'a>(
        &'a self,
        request: &'a RequestPreparesHeader,
        node: u8,
    ) -> LocalBoxFuture<'a, ()>
    where
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StreamsFrontend,
    {
        Box::pin(async move {
            let metadata = self.plane.metadata();
            let Some(consensus) = metadata.consensus.as_ref() else {
                return;
            };
            if request.group != consensus.group()
                || request.cluster != consensus.cluster()
                || request.partition_incarnation != 0
                || request.from_op != request.to_op
                || request.from_op == 0
                || request.from_op > consensus.commit_min()
            {
                return;
            }
            if !self.follows_metadata_history(consensus, node, request.configuration_epoch) {
                return;
            }
            let Some(journal) = metadata.journal.as_ref().map(JournalHandle::handle) else {
                return;
            };
            // An install can keep the entries at and below its floor until
            // the next checkpoint drains them, and the view that it installed
            // can have replaced any of them.
            let Some(prepare_header) = usize::try_from(request.from_op)
                .ok()
                .filter(|_| request.from_op > journal.snapshot_op())
                .and_then(|op| journal.header(op).map(|h| *h))
            else {
                if request.from_op <= journal.snapshot_op() {
                    self.send_repair_range_reply(RepairRangeReply {
                        cluster: consensus.cluster(),
                        self_id: consensus.node_id(),
                        node,
                        command: Command::RangeEvicted,
                        nonce: request.nonce,
                        op: request.from_op,
                        namespace: request.group,
                        partition_incarnation: 0,
                        configuration_epoch: consensus.configuration_epoch(),
                    })
                    .await;
                }
                return;
            };
            // The requester already holds the last op of its epoch. An older
            // op is one that its restart dropped.
            if prepare_header.configuration_epoch > request.configuration_epoch {
                return;
            }
            let Some(prepare) = journal.entry(&prepare_header).await else {
                return;
            };
            let size = HEADER_SIZE + prepare.as_slice().len();
            let Ok(wire_size) = u32::try_from(size) else {
                return;
            };
            let mut reply = Message::<RepairRangeReplyHeader>::new(size);
            reply.as_mut_slice()[HEADER_SIZE..].copy_from_slice(prepare.as_slice());
            let reply = reply.transmute_header(|_, header: &mut RepairRangeReplyHeader| {
                header.command = Command::RepairDone;
                header.cluster = consensus.cluster();
                header.group = request.group;
                header.replica = consensus.node_id();
                header.configuration_epoch = consensus.configuration_epoch();
                header.nonce = request.nonce;
                header.op = request.from_op;
                header.size = wire_size;
                header.checksum_body = control_body_checksum(prepare.as_slice());
                header.seal();
            });
            // A lost reply is not sent again here: a later frame of the newer
            // epoch makes the requester ask again once its pull is older than
            // `request_start_view_ticks`.
            let _: Option<()> = self
                .bus
                .send_to_replica(node, reply.into_generic().into_frozen())
                .await
                .ok();
        })
    }

    /// Whether `node`, still at `epoch`, may read the history that led out of
    /// that epoch: any member or learner of this group, and a voter that a
    /// later change removed.
    pub(super) fn follows_metadata_history(
        &self,
        consensus: &VsrConsensus<B>,
        node: u8,
        epoch: u64,
    ) -> bool
    where
        M: StreamsFrontend,
    {
        consensus.role_of(node).is_some()
            || self.plane.metadata().mux_stm.streams().read(|inner| {
                inner
                    .cluster
                    .removed_metadata_voter(node)
                    .is_some_and(|record| epoch <= record.source.epoch)
            })
    }

    async fn start_cut_transfer(&self, consensus: &VsrConsensus<B>, sender: u8, epoch: u64) {
        if let Some(mut pull) = self.metadata_cut.pull.get() {
            pull.transfer_epoch = Some(epoch);
            self.metadata_cut.pull.set(Some(pull));
        }
        if consensus.state_transfer_stage() == StateTransferStage::Idle {
            consensus.begin_state_transfer_await();
        }
        self.arm_metadata_transfer(consensus, sender).await;
    }

    /// Drop what an interrupted install or a superseded view left below
    /// `header`, a committed prepare of the cut history, that its parent
    /// cannot chain to. The donor serves the dropped ops again.
    ///
    /// An install that stopped after its superblock write keeps the entry
    /// that its checkpoint replaced at the snapshot op, and the committed
    /// prepare above it chains to the checkpoint instead. A view log that
    /// names another prepare at the op lost there, and so did the entries
    /// that this node repaired under it above its commit point.
    async fn drop_lost_cut_chain(&self, consensus: &VsrConsensus<B>, header: &PrepareHeader)
    where
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let metadata = self.plane.metadata();
        let Some(journal) = metadata.journal.as_ref().map(JournalHandle::handle) else {
            return;
        };
        let committed = consensus.commit_min();
        let previous = header.op - 1;
        if previous == committed && previous == journal.snapshot_op() {
            // A replaced entry that stays names another parent, which refuses
            // the prepare below.
            let _: FloorEntry = metadata.drop_replaced_floor_entry(consensus, header).await;
            return;
        }
        let lost = || {
            previous > committed
                && consensus.commit_min() == committed
                && self.names_lost_view(consensus, header)
                && cut_parent(consensus, journal, previous, header.parent) != Some(header.parent)
        };
        if !lost() {
            return;
        }
        let _guard = metadata.hold_journal_writes().await;
        if !lost() {
            return;
        }
        let (bound_op, bound_checksum) = metadata_wal_head(journal, committed + 1);
        consensus.lower_history_certificate(committed + 1, bound_op, bound_checksum);
        self.forget_lost_view(consensus, header, committed + 1);
        if !metadata.persist_superblock_if_needed(consensus).await
            || journal.truncate_from(committed + 1).await.is_err()
        {
            return;
        }
        consensus.sequencer().set_sequence(committed);
        if bound_op == committed {
            consensus.set_last_prepare_checksum(bound_checksum);
        }
        consensus.note_journal_mutation();
    }

    /// Settle the proof of an unproven view log that names a prepare other
    /// than the committed `header` at its op, and forget that view. The donor
    /// committed the op, so that view lost with every op it names above, and
    /// a proof against it would remove the committed op and wait for a body
    /// that no quorum stored.
    async fn settle_superseded_view_log(&self, consensus: &VsrConsensus<B>, header: &PrepareHeader)
    where
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let metadata = self.plane.metadata();
        let Some(journal) = metadata.journal.as_ref().map(JournalHandle::handle) else {
            return;
        };
        if self.names_lost_view(consensus, header) {
            consensus.settle_view_log_proof();
            if consensus.is_normal() {
                let (op, checksum) = metadata_wal_head(journal, u64::MAX);
                consensus.certify_view_log(op, checksum);
            }
            self.metadata_cut.forgotten_view.set(None);
        }
        // Also after a proof that settled on another path: a restart resumes
        // the adopted view whatever the proof.
        if consensus.forget_superseded_view(header) {
            let _: bool = metadata.persist_superblock_if_needed(consensus).await;
        }
    }

    /// Whether the unproven view log names a prepare other than the committed
    /// `header` at its op, also after [`Self::forget_lost_view`] took that
    /// view and the parked copy of its log. The proof that the view left
    /// open waits for the committed prepare all the same.
    fn names_lost_view(&self, consensus: &VsrConsensus<B>, header: &PrepareHeader) -> bool {
        names_superseded_prepare(consensus, header)
            || (self
                .metadata_cut
                .forgotten_view
                .get()
                .is_some_and(|forgotten| {
                    forgotten.configuration_epoch == consensus.configuration_epoch()
                        && forgotten.log_view == consensus.log_view()
                        && header.op >= forgotten.from_op
                })
                && consensus.view_log_unproven()
                && consensus.adopted_view_head().is_none()
                && consensus.with_pending_view_log(|_| ()).is_none())
    }

    /// Forget the adopted view that names a prepare other than the committed
    /// `header` at its op, ahead of a truncation from `from_op`, whose
    /// superblock write records it. A restart that found the view would
    /// resume it over a log without its prepares, which no quorum stored.
    fn forget_lost_view(&self, consensus: &VsrConsensus<B>, header: &PrepareHeader, from_op: u64) {
        if consensus.forget_superseded_view(header) {
            self.metadata_cut.forgotten_view.set(Some(ForgottenView {
                configuration_epoch: consensus.configuration_epoch(),
                log_view: consensus.log_view(),
                from_op,
            }));
        }
    }

    /// Journal `prepare` of the cut history, in place of a local entry at its
    /// op that lost. Call under [`metadata::IggyMetadata::hold_journal_writes`].
    /// False when the prepare did not reach the journal.
    async fn journal_cut_prepare(
        &self,
        consensus: &VsrConsensus<B>,
        prepare: Message<PrepareHeader>,
    ) -> bool
    where
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let metadata = self.plane.metadata();
        let Some(journal) = metadata.journal.as_ref().map(JournalHandle::handle) else {
            return false;
        };
        let header = *prepare.header();
        let Some(op) = usize::try_from(header.op).ok() else {
            return false;
        };
        // The donor serves only ops that it committed, and this one sits above
        // the local commit point, so another local entry here lost. Its view
        // says nothing: a view change carries a prepare with the view that
        // journaled it first.
        let existing = journal.header(op).map(|stored| stored.checksum);
        let replace = existing.is_some_and(|checksum| checksum != header.checksum)
            || (self.names_lost_view(consensus, &header)
                && (consensus.sequencer().current_sequence() > header.op
                    || journal.last_op().is_some_and(|last| last > header.op)));
        if replace {
            let previous = header.op - 1;
            consensus.lower_history_certificate(header.op, previous, header.parent);
            self.forget_lost_view(consensus, &header, header.op);
            if !metadata.persist_superblock_if_needed(consensus).await
                || journal.truncate_from(header.op).await.is_err()
            {
                return false;
            }
            consensus.sequencer().set_sequence(previous);
            consensus.set_last_prepare_checksum(header.parent);
        }
        if replace || existing.is_none() {
            // As for a repaired prepare: no `Prepare` frame reaches a node out
            // of the epoch, so nothing else makes room at the margin, and the
            // append would refuse the slot.
            metadata.make_journal_room().await;
            if let Err(error) = journal.append(prepare).await {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    op = header.op,
                    %error,
                    "failed to journal a prepare of the cut history"
                );
                return false;
            }
        }
        true
    }

    pub(super) fn install_metadata_cut_history<'a>(
        &'a self,
        reply: &'a Message<RepairRangeReplyHeader>,
        sender: u8,
    ) -> LocalBoxFuture<'a, ()>
    where
        MJ: JournalHandle,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        Box::pin(async move {
            let metadata = self.plane.metadata();
            let Some(consensus) = metadata.consensus.as_ref() else {
                return;
            };
            let envelope = reply.header();
            let Some(journal) = metadata.journal.as_ref().map(JournalHandle::handle) else {
                return;
            };
            let committed = consensus.commit_min();
            let authorized = || {
                self.metadata_cut
                    .pull
                    .get()
                    .is_some_and(|pull| pull.accepts(consensus, envelope, sender))
            };
            // A newer epoch replaced the view that these prepares belong to,
            // so no quorum can commit them. A primary that lost its quorum
            // keeps them for its DoViewChange, and no peer of its epoch is left
            // to clear them.
            if authorized() && !consensus.is_acting_primary() && !consensus.pipeline_is_empty() {
                consensus.clear_pipeline();
            }
            if !authorized()
                || envelope.op != next_cut_op(consensus, journal)
                || !consensus.pipeline_is_empty()
                || matches!(
                    consensus.state_transfer_stage(),
                    StateTransferStage::Fetching | StateTransferStage::Installing
                )
                || metadata.checkpoint_trim_pending()
            {
                return;
            }
            if envelope.command == Command::RangeEvicted {
                if reply.body().is_empty() {
                    self.start_cut_transfer(consensus, sender, envelope.configuration_epoch)
                        .await;
                }
                return;
            }
            let Some(prepare) = cut_prepare(reply, consensus.configuration_epoch()) else {
                return;
            };
            let header = *prepare.header();
            let previous = header.op - 1;
            self.drop_lost_cut_chain(consensus, &header).await;
            let parent = cut_parent(consensus, journal, previous, header.parent);
            if parent != Some(header.parent) {
                tracing::debug!(
                    target: "shard",
                    shard = self.id,
                    op = header.op,
                    sender,
                    "dropped cut history that names another parent than the local log"
                );
                return;
            }
            {
                let _guard = metadata.hold_journal_writes().await;
                if !authorized()
                    || consensus.commit_min() != committed
                    || consensus.configuration_epoch() < header.configuration_epoch
                    || next_cut_op(consensus, journal) != header.op
                    || cut_parent(consensus, journal, previous, header.parent)
                        != Some(header.parent)
                {
                    return;
                }
                if !self.journal_cut_prepare(consensus, prepare).await {
                    return;
                }
            }
            if consensus.sequencer().current_sequence() <= header.op {
                consensus.sequencer().set_sequence(header.op);
                consensus.set_last_prepare_checksum(header.checksum);
            }
            consensus.note_journal_mutation();
            consensus.advance_commit_max(header.op);
            self.settle_superseded_view_log(consensus, &header).await;
            self.reconcile_metadata_view_divergence().await;
            let _: CommitWalkStop = metadata.commit_journal().await;
            if next_cut_op(consensus, journal) != header.op {
                self.request_metadata_cut_history(consensus, sender).await;
            }
        })
    }
}

/// A restart can leave the journal one body short of an adopted view and
/// several ops ahead of the applied watermark. The commit walk cannot advance
/// until the view is proven, so fetch its first missing body before replay.
fn next_cut_op<B, J>(consensus: &VsrConsensus<B>, journal: &J) -> u64
where
    B: MessageBus,
    J: Journal<Header = PrepareHeader>,
{
    let next = consensus.commit_min().saturating_add(1);
    let Some(missing) = consensus.view_log_repair_op() else {
        return next;
    };
    (next..missing)
        .find(|op| {
            usize::try_from(*op)
                .ok()
                .is_none_or(|slot| journal.header(slot).is_none())
        })
        .unwrap_or(missing)
}

/// Whether the unproven view log names a prepare other than the committed
/// `header` at its op. A view change drops the parked copy of that log but
/// keeps it unproven, so the adopted one answers then.
fn names_superseded_prepare<B: MessageBus>(
    consensus: &VsrConsensus<B>,
    header: &PrepareHeader,
) -> bool {
    consensus.view_log_unproven()
        && consensus
            .with_pending_view_log(|pending| {
                pending.headers.iter().any(|named| {
                    named.op == header.op
                        && named.checksum != CHECKSUM_UNSEALED
                        && named.checksum != header.checksum
                })
            })
            .unwrap_or_else(|| consensus.adopted_view_contradicts(header))
}

/// The checksum that the cut prepare after `previous` must name as its
/// parent: zero at the start of the log, else the journaled header at
/// `previous`, else `named` at the snapshot floor, else the last prepare
/// checksum while the sequencer stands at `previous`.
///
/// A snapshot install moves the head to the snapshot op but carries no
/// checksum of the prepare there, so the last prepare checksum still names
/// the old head. The snapshot op is applied here, and a cut reply carries a
/// prepare that its donor committed, so the parent it names is the
/// committed one.
fn cut_parent<B, J>(
    consensus: &VsrConsensus<B>,
    journal: &J,
    previous: u64,
    named: u128,
) -> Option<u128>
where
    B: MessageBus,
    J: Journal<Header = PrepareHeader>,
{
    if previous == 0 {
        Some(0)
    } else {
        usize::try_from(previous)
            .ok()
            .and_then(|op| journal.header(op).map(|h| h.checksum))
            .or_else(|| {
                (previous == consensus.commit_min() && previous == journal.snapshot_op())
                    .then_some(named)
            })
            .or_else(|| {
                (consensus.sequencer().current_sequence() == previous)
                    .then(|| consensus.last_prepare_checksum())
            })
    }
}

fn cut_prepare(
    reply: &Message<RepairRangeReplyHeader>,
    epoch: u64,
) -> Option<Message<PrepareHeader>> {
    let envelope = reply.header();
    let body = control_suffix_body_verified(reply, envelope.checksum_body)?;
    let prepare = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(body)).ok()?;
    let header = prepare.header();
    (header.op == envelope.op
        && header.group == envelope.group
        && header.cluster == envelope.cluster
        && header.command == Command::Prepare
        && header.size as usize == body.len()
        && header.configuration_epoch <= epoch
        && header.checksum != 0
        && verify_prepare_integrity(header, body).is_ok())
    .then_some(prepare)
}
