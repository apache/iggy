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

use crate::{IggyShard, MetadataStm, control_body_checksum, control_suffix_body_verified};
use consensus::{
    BootstrapPhase, MetadataHandle, Sequencer, StateTransferStage, VsrConsensus,
    verify_prepare_integrity,
};
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::{
    Command, ConsensusHeader, HEADER_SIZE, PrepareHeader, RepairRangeReplyHeader,
    RequestPreparesHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use server_common::Message;
use server_common::iobuf::Owned;

#[derive(Clone, Copy)]
pub struct CutPull {
    op: u64,
    node: u8,
    nonce: u128,
    sent_at: u64,
}

impl<B: MessageBus, MJ, S, M, T, SB: SuperblockStore> IggyShard<B, MJ, S, M, T, SB> {
    pub(super) fn request_metadata_cut_history<'a>(
        &'a self,
        consensus: &'a VsrConsensus<B>,
        node: u8,
    ) -> LocalBoxFuture<'a, ()> {
        Box::pin(async move {
            let Some(member) = consensus.members().member(node) else {
                return;
            };
            let op = consensus.commit_min().saturating_add(1);
            let now = self.ticks();
            if self.metadata_cut_pull.get().is_some_and(|pull| {
                pull.op == op
                    && now.saturating_sub(pull.sent_at) < consensus.request_start_view_ticks()
            }) {
                return;
            }
            let nonce = iggy_common::random_id::get_uuid();
            self.metadata_cut_pull.set(Some(CutPull {
                op,
                node,
                nonce,
                sent_at: now,
            }));
            self.send_request_prepares(
                consensus,
                member,
                nonce,
                op,
                op,
                consensus.group(),
                0,
                None,
            )
            .await;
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
            let covered = metadata.mux_stm.streams().read(|inner| {
                inner
                    .cluster
                    .metadata_transitions
                    .values()
                    .rev()
                    .find(|r| r.source.epoch == request.configuration_epoch)
                    .is_some_and(|record| {
                        let cut = match record.phase {
                            BootstrapPhase::Authorized => return false,
                            BootstrapPhase::Cut { cut_op, .. }
                            | BootstrapPhase::Confirmed { cut_op, .. } => cut_op,
                        };
                        request.from_op <= cut
                            && record.source.members.contains(&consensus.node_id())
                            && (record.source.members.contains(&node)
                                || record.target.members.contains(&node))
                    })
            });
            if !covered {
                return;
            }
            let Some(journal) = metadata.journal.as_ref().map(JournalHandle::handle) else {
                return;
            };
            let Some(header) = usize::try_from(request.from_op)
                .ok()
                .and_then(|op| journal.header(op).map(|h| *h))
            else {
                return;
            };
            let Some(prepare) = journal.entry(&header).await else {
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
            let _ = self
                .bus
                .send_to_replica(node, reply.into_generic().into_frozen())
                .await;
        })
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
            let previous = consensus.commit_min();
            if self.metadata_cut_pull.get().is_none_or(|pull| {
                (pull.op, pull.node, pull.nonce) != (envelope.op, sender, envelope.nonce)
            }) {
                return;
            }
            if envelope.replica != sender
                || consensus.members().member(sender).is_none()
                || envelope.command != Command::RepairDone
                || envelope.cluster != consensus.cluster()
                || envelope.group != consensus.group()
                || envelope.partition_incarnation != 0
                || envelope.configuration_epoch <= consensus.configuration_epoch()
                || envelope.op != previous.saturating_add(1)
                || !consensus.pipeline_is_empty()
                || matches!(
                    consensus.state_transfer_stage(),
                    StateTransferStage::Fetching | StateTransferStage::Installing
                )
                || metadata.checkpoint_trim_pending()
            {
                return;
            }
            let Some(body) = control_suffix_body_verified(reply, envelope.checksum_body) else {
                return;
            };
            let Ok(prepare) = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(body))
            else {
                return;
            };
            let header = *prepare.header();
            if header.op != envelope.op
                || header.group != envelope.group
                || header.cluster != envelope.cluster
                || header.command != Command::Prepare
                || header.size as usize != body.len()
                || header.configuration_epoch != consensus.configuration_epoch()
                || header.checksum == 0
                || verify_prepare_integrity(&header, body).is_err()
            {
                return;
            }
            let Some(journal) = metadata.journal.as_ref().map(JournalHandle::handle) else {
                return;
            };
            let parent = if previous == 0 {
                Some(0)
            } else {
                usize::try_from(previous)
                    .ok()
                    .and_then(|op| journal.header(op).map(|h| h.checksum))
                    .or_else(|| {
                        (consensus.sequencer().current_sequence() == previous)
                            .then(|| consensus.last_prepare_checksum())
                    })
            };
            if parent != Some(header.parent) {
                return;
            }
            {
                let _guard = metadata.hold_journal_writes().await;
                if consensus.commit_min() != previous
                    || consensus.configuration_epoch() != header.configuration_epoch
                {
                    return;
                }
                let Some(op) = usize::try_from(header.op).ok() else {
                    return;
                };
                let existing = journal.header(op).map(|h| h.checksum);
                if existing.is_some_and(|checksum| checksum != header.checksum) {
                    return;
                }
                if existing.is_none() && journal.append(prepare).await.is_err() {
                    return;
                }
            }
            if consensus.sequencer().current_sequence() <= header.op {
                consensus.sequencer().set_sequence(header.op);
                consensus.set_last_prepare_checksum(header.checksum);
            }
            consensus.note_journal_mutation();
            consensus.advance_commit_max(header.op);
            metadata.commit_journal().await;
            if consensus.commit_min() == header.op {
                self.request_metadata_cut_history(consensus, sender).await;
            }
        })
    }
}
