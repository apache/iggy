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
    ChunkReply, IggyShard, MetadataStm, RestorableMetadataStm, STATE_CHUNK_LEN, ServedOffer,
    ServedStateTransfer, TransferDescriptor,
};
use crate::shards_table::ShardsTable;
use consensus::{
    ChunkProgress, Pipeline, ReplicaSet, STATE_TRANSFER_MAX_DECODE_RETRIES,
    STATE_TRANSFER_MAX_STALL_RETRIES, StateArtifact, VsrConsensus,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, PrepareHeader, RequestStateChunkHeader, RequestStateTransferHeader,
    StateChunkHeader, StateTransferTargetHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::verify_state_transfer_manifest;
use metadata::stm::snapshot::SnapshotError;
use metadata::{CommitWalkStop, IggyMetadata};
use partitions::state_transfer::TransferPeer;
use server_common::iobuf::Frozen;
use server_common::{MESSAGE_ALIGN, Message};
use std::rc::Rc;

/// One in-flight metadata state transfer (shard 0 only): a cluster-restart
/// rejoin replacing its snapshot-shaped state (metadata snapshot + client
/// table) from the live primary before tail repair.
#[derive(Debug)]
pub struct MetadataTransferSession {
    pub nonce: u128,
    /// The serving node, also the stall re-request target. Not a member index:
    /// a node behind a voter change may pull from a voter that its own
    /// configuration does not name.
    pub node: u8,
    /// Serving peer's applied frontier from the accepted descriptor.
    pub commit_op: u64,
    /// View of the accepted descriptor when the donor answered, at or above the
    /// view that committed `commit_op`.
    pub donor_view: u32,
    /// Configuration epoch of the accepted descriptor. Views restart in each
    /// epoch, so `donor_view` compares only with views of the same epoch.
    pub donor_epoch: u64,
    /// Snapshot generation of the ACCEPTED descriptor, the key the decode
    /// budget is charged against.
    ///
    /// Recorded at accept because the install-time scan can fail to find it --
    /// a manifest whose snapshot entry is absent, or a checksum mismatch on an
    /// earlier artifact aborting the scan -- and an uncharged failure re-armed
    /// the same peer forever: an unbounded full-manifest re-pull loop. The
    /// descriptor cannot be accepted without one, so it is always present here.
    pub generation: u64,
    /// Empty until the `StateTransferTarget` manifest is accepted, then one
    /// entry per offered artifact, pulled in manifest order.
    pub artifacts: Vec<consensus::ArtifactProgress>,
    /// Whether a descriptor has been accepted (an accepted EMPTY manifest is
    /// distinguishable from "still waiting").
    pub target_accepted: bool,
    /// Ticks with no frame progress. At the configured repair-retry
    /// threshold the missing piece is re-requested.
    pub idle_ticks: u32,
}

/// The fields of a `StateTransferTarget` frame besides its descriptor, for
/// [`IggyShard::send_state_transfer_target`].
pub struct TransferTargetReply {
    pub cluster: u128,
    /// The replica that answers.
    pub self_id: u8,
    /// The members that resolve `target` to a node.
    pub members: ReplicaSet,
    /// The replica that asked for the transfer.
    pub target: TransferPeer,
    /// The nonce of the request that this frame answers.
    pub nonce: u128,
    /// The consensus group of the transfer.
    pub namespace: u64,
    pub partition_incarnation: u64,
    pub configuration_epoch: u64,
}

/// A `RequestStateChunk` frame for [`IggyShard::send_request_state_chunk`].
pub struct StateChunkRequest {
    pub cluster: u128,
    /// The replica that asks.
    pub self_id: u8,
    /// The node that serves the transfer.
    pub node: u8,
    /// The nonce of the transfer session.
    pub nonce: u128,
    /// The consensus group of the transfer.
    pub namespace: u64,
    pub partition_incarnation: u64,
    pub configuration_epoch: u64,
    /// The index of the artifact in the manifest of the offer.
    pub artifact: u32,
    /// The first byte of the chunk in the artifact.
    pub offset: u64,
    /// The most bytes the chunk may carry.
    pub len: u32,
}

/// What a complete metadata transfer installs: the snapshot, the stream
/// segments in manifest order, the client table and the frontier of the table.
type TransferredMetadata = (Vec<u8>, Vec<Vec<u8>>, consensus::ClientTable, u64);

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) async fn send_request_state_transfer<P>(
        &self,
        consensus: &VsrConsensus<B, P>,
        target: u8,
        nonce: u128,
    ) where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
    {
        // A lost request is not sent again here: the stall retry of the
        // session asks for the descriptor again.
        let _: Option<()> = consensus
            .send_to_member(target, state_transfer_request(consensus, nonce))
            .await
            .ok();
    }

    /// Answer a `RequestStateTransfer`: `offer = None` sends a header-only
    /// `available = 0` (the requester falls back to journal repair or
    /// retries elsewhere); an offer ships its encoded state manifest as the
    /// frame body. An offer whose frame exceeds the bus cap goes out as that
    /// same refusal.
    ///
    /// Returns whether the descriptor carries an offer. After `false` no
    /// chunk pull follows, so the caller must not keep the offer registered.
    /// A frame that the bus did not send still returns `true`: the requester
    /// asks again and must get the same offer.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a frame above `[message_bus] max_message_size` drops its manifest, and the \
                  config caps that size at 256 MiB"
    )]
    pub(super) async fn send_state_transfer_target(
        &self,
        TransferTargetReply {
            cluster,
            self_id,
            members,
            target,
            nonce,
            namespace,
            partition_incarnation,
            configuration_epoch,
        }: TransferTargetReply,
        descriptor: TransferDescriptor<'_>,
    ) -> bool
    where
        B: MessageBus,
    {
        let offer = descriptor.offer.and_then(|(entries, commit_op)| {
            let manifest = consensus::encode_state_manifest(entries);
            let frame_size = size_of::<StateTransferTargetHeader>() + manifest.len();
            let bus_max_message_size = self.bus_max_message_size.get();
            if frame_size <= bus_max_message_size {
                return Some((manifest, commit_op));
            }
            // The receiving transport rejects a frame above the bus cap and
            // drops the replica link, and each retry gets the same offer. A
            // refusal keeps the link and sends the requester to its fallback
            // at once.
            tracing::error!(
                target: "shard",
                shard = self.id,
                requester = ?target,
                namespace_raw = namespace,
                frame_size,
                bus_max_message_size,
                artifacts = entries.len(),
                "state transfer descriptor exceeds message_bus.max_message_size; refusing the transfer"
            );
            None
        });
        let offered = offer.is_some();
        let total_size = size_of::<StateTransferTargetHeader>()
            + offer.as_ref().map_or(0, |(manifest, _)| manifest.len());
        let mut msg = Message::<StateTransferTargetHeader>::new(total_size);
        if let Some((manifest, _)) = &offer {
            msg.as_mut_slice()[size_of::<StateTransferTargetHeader>()..].copy_from_slice(manifest);
        }
        let msg = msg.transmute_header(|_, h: &mut StateTransferTargetHeader| {
            h.command = Command::StateTransferTarget;
            h.cluster = cluster;
            h.replica = self_id;
            h.nonce = nonce;
            h.group = namespace;
            h.partition_incarnation = partition_incarnation;
            h.configuration_epoch = configuration_epoch;
            h.size = total_size as u32;
            // The serving replica's own progress travels with every descriptor,
            // available or not: it is what lets a receiver refuse an offer from
            // a replica that knows less than it does.
            h.view = descriptor.view;
            h.commit_max = descriptor.commit_max;
            h.unavailable_transient = u8::from(descriptor.transient);
            if let Some((_, commit_op)) = offer {
                h.available = 1;
                h.commit_op = commit_op;
            }
            h.seal();
        });
        let Some(node) = target.node(&members) else {
            return offered;
        };
        // A lost descriptor is not sent again here: the stall retry of the
        // requester asks for it again.
        let _: Option<()> = self
            .bus
            .send_to_replica(node, msg.into_generic().into_frozen())
            .await
            .ok();
        offered
    }

    #[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
    pub(super) async fn send_request_state_chunk(
        &self,
        StateChunkRequest {
            cluster,
            self_id,
            node,
            nonce,
            namespace,
            partition_incarnation,
            configuration_epoch,
            artifact,
            offset,
            len,
        }: StateChunkRequest,
    ) where
        B: MessageBus,
    {
        let msg = Message::<RequestStateChunkHeader>::new(size_of::<RequestStateChunkHeader>())
            .transmute_header(|_, h: &mut RequestStateChunkHeader| {
                h.command = Command::RequestStateChunk;
                h.cluster = cluster;
                h.replica = self_id;
                h.nonce = nonce;
                h.group = namespace;
                h.partition_incarnation = partition_incarnation;
                h.configuration_epoch = configuration_epoch;
                h.artifact = artifact;
                h.offset = offset;
                h.len = len;
                h.size = size_of::<RequestStateChunkHeader>() as u32;
                h.seal();
            });
        // A lost request is not sent again here: the stall retry of the
        // session requests the pending chunk again.
        let _: Option<()> = self
            .bus
            .send_to_replica(node, msg.into_generic().into_frozen())
            .await
            .ok();
    }

    /// Serve one `RequestStateTransfer`: build a fresh offer (or refuse),
    /// answer with the descriptor, and cache an offer that went out for the
    /// chunk pulls.
    pub(super) async fn on_request_state_transfer(
        &self,
        msg: &Message<RequestStateTransferHeader>,
        requester: TransferPeer,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        let metadata_frame = planes
            .0
            .consensus
            .as_ref()
            .is_some_and(|consensus| consensus.group() == header.group);
        if !metadata_frame {
            return self
                .on_partition_request_state_transfer(msg, requester)
                .await;
        }
        let Some(ref consensus) = planes.0.consensus else {
            return;
        };
        let cluster = consensus.cluster();
        let self_id = consensus.replica();

        // First-wins per (requester, nonce). A stall-retry `RequestStateTransfer`
        // reuses the session nonce, and rebuilding under it would replace a
        // manifest the receiver may already have accepted: the client table is
        // encoded live, so a rebuild that is SHORTER (a client logged out between
        // the two builds) lands the receiver's cursor exactly at the new length
        // and it re-requests an empty tail forever. Re-answering with the SAME
        // offer is also what makes the retry idempotent.
        let cached = self
            .state_transfer_offers
            .borrow_mut()
            .get_mut(&(header.group, requester))
            .filter(|served| served.nonce == header.nonce)
            .and_then(|served| {
                let ServedOffer::Metadata(offer) = &served.offer else {
                    return None;
                };
                // A descriptor retry proves the requester is alive and still
                // wants THIS offer, so it counts as liveness: without the reset
                // the offer could age out mid-retry and the rebuild that
                // replaced it is exactly what first-wins exists to prevent.
                served.idle_ticks = 0;
                Some(Rc::clone(offer))
            });
        if let Some(offer) = cached {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                ?requester,
                "re-answering a state transfer request from the offer already served"
            );
            let _: bool = self
                .send_state_transfer_target(
                    TransferTargetReply {
                        cluster,
                        self_id,
                        members: consensus.members(),
                        target: requester,
                        nonce: header.nonce,
                        namespace: header.group,
                        partition_incarnation: consensus.partition_incarnation(),
                        configuration_epoch: consensus.configuration_epoch(),
                    },
                    TransferDescriptor::available(
                        &offer.manifest(),
                        offer.commit_op,
                        consensus.view(),
                        consensus.commit_max(),
                    ),
                )
                .await;
            return;
        }
        self.serve_fresh_metadata_offer(&planes.0, consensus, &header, requester, cluster, self_id)
            .await;
    }

    /// Build a fresh metadata offer and answer `requester` with its descriptor,
    /// or with the refusal that names why none can be built. An offer that
    /// went out is cached for the chunk pulls.
    async fn serve_fresh_metadata_offer(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        header: &RequestStateTransferHeader,
        requester: TransferPeer,
        cluster: u128,
        self_id: u8,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: MetadataStm,
    {
        match metadata.state_transfer_offer().await {
            Ok(offer) => {
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    ?requester,
                    commit_op = offer.commit_op,
                    snapshot_seq = offer.snapshot_seq,
                    artifacts = offer.len(),
                    total_len = offer.total_len(),
                    "serving metadata state transfer"
                );
                let offered = self
                    .send_state_transfer_target(
                        TransferTargetReply {
                            cluster,
                            self_id,
                            members: consensus.members(),
                            target: requester,
                            nonce: header.nonce,
                            namespace: header.group,
                            partition_incarnation: consensus.partition_incarnation(),
                            configuration_epoch: consensus.configuration_epoch(),
                        },
                        TransferDescriptor::available(
                            &offer.manifest(),
                            offer.commit_op,
                            consensus.view(),
                            consensus.commit_max(),
                        ),
                    )
                    .await;
                // An entry for an offer that went out as a refusal would keep
                // the payload cached in the plane, and nothing pulls it.
                if offered {
                    let _: Option<ServedStateTransfer> =
                        self.state_transfer_offers.borrow_mut().insert(
                            (header.group, requester),
                            ServedStateTransfer {
                                nonce: header.nonce,
                                offer: ServedOffer::Metadata(offer),
                                idle_ticks: 0,
                                fully_served: false,
                            },
                        );
                }
            }
            Err(reason) => {
                // Log the ACTUAL reason: "no snapshot yet" is routine and the
                // requester recovers through journal repair, while an unreadable
                // or corrupt `snapshot.bin` is an operator-visible fault on THIS
                // node that the old catch-all message actively misattributed.
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    ?requester,
                    %reason,
                    "cannot serve metadata state transfer"
                );
                let _: bool = self
                    .send_state_transfer_target(
                        TransferTargetReply {
                            cluster,
                            self_id,
                            members: consensus.members(),
                            target: requester,
                            nonce: header.nonce,
                            namespace: header.group,
                            partition_incarnation: consensus.partition_incarnation(),
                            configuration_epoch: consensus.configuration_epoch(),
                        },
                        TransferDescriptor::unavailable(
                            matches!(
                            reason,
                            metadata::impls::metadata::StateTransferUnavailable::SnapshotReplaced
                        ),
                            consensus.view(),
                            consensus.commit_max(),
                        ),
                    )
                    .await;
            }
        }
    }

    /// Receiver side of the descriptor: accept it and start pulling chunks,
    /// or fall back to journal repair when the peer cannot serve.
    pub(super) async fn on_state_transfer_target(&self, msg: &Message<StateTransferTargetHeader>)
    where
        B: MessageBus + 'static,
        T: ShardsTable,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        let metadata_frame = planes
            .0
            .consensus
            .as_ref()
            .is_some_and(|consensus| consensus.group() == header.group);
        if !metadata_frame {
            return self.on_partition_state_transfer_target(msg).await;
        }
        let Some(ref consensus) = planes.0.consensus else {
            return;
        };
        let session_matches = self
            .metadata_transfer
            .borrow()
            .as_ref()
            .is_some_and(|session| session.nonce == header.nonce);
        if !session_matches {
            return;
        }

        if header.available == 0 {
            self.on_metadata_transfer_refused(&planes.0, consensus, &header)
                .await;
            return;
        }
        let Some(manifest) = self.decoded_metadata_manifest(msg, &header) else {
            return;
        };
        let Some(generation) = self.metadata_manifest_generation(&planes.0, &header, &manifest)
        else {
            return;
        };

        {
            let mut session = self.metadata_transfer.borrow_mut();
            let Some(session) = session.as_mut() else {
                return;
            };
            if session.target_accepted {
                // Duplicate descriptor (stall retry crossed the original).
                return;
            }
            if planes.0.checkpoint_running() {
                // The install would wait on this pump for the rest of the
                // checkpoint's write. The stall sweep asks for the descriptor
                // again, and no stall budget is refilled.
                session.idle_ticks = 0;
                return;
            }
            session.target_accepted = true;
            session.commit_op = header.commit_op;
            session.donor_view = header.view;
            session.donor_epoch = header.configuration_epoch;
            session.generation = generation;
            #[expect(
                clippy::cast_possible_truncation,
                reason = "`decoded_metadata_manifest` refuses a manifest entry above \
                          `METADATA_ARTIFACT_LEN_MAX` (1 GiB)"
            )]
            {
                session.artifacts = manifest
                    .iter()
                    .map(|&entry| consensus::ArtifactProgress {
                        entry,
                        buf: Vec::with_capacity(entry.len as usize),
                    })
                    .collect();
            }
            session.idle_ticks = 0;
        }
        if consensus.state_transfer_stage() == consensus::StateTransferStage::AwaitingTarget {
            consensus.set_state_transfer_stage(consensus::StateTransferStage::Fetching);
        }
        tracing::info!(
            target: "shard",
            shard = self.id,
            peer = header.replica,
            artifacts = manifest.len(),
            total_len = manifest.iter().map(|entry| entry.len).sum::<u64>(),
            commit_op = header.commit_op,
            "state transfer target accepted; fetching"
        );
        self.on_transfer_progress().await;
    }

    /// The peer refused the descriptor. A transient refusal before any
    /// descriptor was accepted keeps the session; any other drops it and falls
    /// back to journal repair from the refusing peer.
    async fn on_metadata_transfer_refused(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        header: &StateTransferTargetHeader,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        if header.unavailable_transient == 1 {
            let mut transfer = self.metadata_transfer.borrow_mut();
            if let Some(session) = transfer.as_mut()
                && !session.target_accepted
            {
                // The checkpoint writer owns the snapshot temporarily.
                // Keep the nonce and let the tick pace the next request.
                // The budget is not refilled: a refusal is no progress, and
                // a checkpoint that never finishes would otherwise hold
                // this replica on one peer in `AwaitingTarget` for good.
                session.idle_ticks = 0;
                return;
            }
        }
        // The peer cannot serve. If we have never installed anything the
        // local recovery stands; run the deferred commit walk and let
        // journal repair cover the gap (a peer that never checkpointed
        // retains its full WAL, so repair CAN cover it).
        tracing::info!(
            target: "shard",
            shard = self.id,
            peer = header.replica,
            "state transfer unavailable; falling back to journal repair"
        );
        let refused = self.metadata_transfer.take();
        if consensus.state_transfer_stage() != consensus::StateTransferStage::Idle {
            consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
        }
        let _: CommitWalkStop = metadata.commit_journal().await;
        // The refusal names the index of the peer in its own configuration,
        // which may be newer than this one.
        let Some(peer) = refused.and_then(|session| consensus.members().member(session.node))
        else {
            return;
        };
        self.maybe_request_metadata_repair(consensus, peer).await;
        // Marked after the arm, which the pump finishes before it takes the
        // repair's reply off the inbox.
        if let Some(session) = self.metadata_repair.borrow_mut().as_mut()
            && session.peer == peer
        {
            session.transfer_refused = true;
        }
    }

    /// The manifest of an offered descriptor, or `None` when it does not decode
    /// or exceeds the per-artifact or the total cap.
    fn decoded_metadata_manifest(
        &self,
        msg: &Message<StateTransferTargetHeader>,
        header: &StateTransferTargetHeader,
    ) -> Option<Vec<StateArtifact>> {
        // The manifest rides the body; a well-formed available=1 descriptor
        // always carries one (an empty manifest still encodes its envelope).
        let manifest = match consensus::decode_state_manifest(
            &msg.as_slice()[size_of::<StateTransferTargetHeader>()..header.size as usize],
        ) {
            Ok(manifest) => manifest,
            Err(error) => {
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    peer = header.replica,
                    %error,
                    "state transfer descriptor manifest undecodable; ignoring"
                );
                return None;
            }
        };
        if let Some(oversized) = manifest
            .iter()
            .find(|entry| entry.len > consensus::state_manifest::METADATA_ARTIFACT_LEN_MAX)
        {
            tracing::error!(
                target: "shard",
                shard = self.id,
                kind = oversized.kind,
                len = oversized.len,
                "state transfer descriptor exceeds artifact cap; ignoring"
            );
            return None;
        }
        let declared_total = manifest
            .iter()
            .fold(0u64, |total, entry| total.saturating_add(entry.len));
        if declared_total > consensus::state_manifest::METADATA_MANIFEST_TOTAL_LEN_MAX {
            tracing::error!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                artifacts = manifest.len(),
                declared_total,
                "state transfer descriptor exceeds the total manifest cap; ignoring"
            );
            return None;
        }
        Some(manifest)
    }

    /// The snapshot generation of an offered manifest, or `None` when the
    /// manifest has no snapshot, its frontiers cannot install here, or the
    /// generation already spent its decode budget.
    fn metadata_manifest_generation(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        header: &StateTransferTargetHeader,
        manifest: &[StateArtifact],
    ) -> Option<u64>
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        // The snapshot artifact's frontier is the generation the decode budget
        // is keyed on; a manifest without one cannot install on this plane
        // anyway. Left armed, the session falls to the stall sweep.
        let Some(generation) = manifest
            .iter()
            .find(|entry| entry.kind == consensus::artifact_kind::METADATA_SNAPSHOT)
            .map(|entry| entry.frontier)
        else {
            tracing::error!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                "state transfer descriptor carries no metadata snapshot artifact; ignoring"
            );
            return None;
        };
        // The install refuses these frontiers and this tail after the whole
        // fetch, and charges the generation. `commit_op` belongs to this
        // descriptor, not to the generation: a peer can pair its snapshot with
        // a commit op that is still behind it and catch up later. A manifest
        // without a client table fails at the install too.
        if let Some(table) = manifest
            .iter()
            .find(|entry| entry.kind == consensus::artifact_kind::CLIENT_TABLE)
        {
            if let Err(error) =
                verify_state_transfer_manifest(generation, header.commit_op, table.frontier)
            {
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    peer = header.replica,
                    snapshot_seq = generation,
                    commit_op = header.commit_op,
                    table_frontier = table.frontier,
                    %error,
                    "state transfer descriptor has incoherent frontiers; ignoring"
                );
                return None;
            }
            if let Err(error) = metadata.verify_state_transfer_tail(generation, table.frontier) {
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    peer = header.replica,
                    snapshot_seq = generation,
                    table_frontier = table.frontier,
                    %error,
                    "state transfer descriptor has a tail this replica cannot journal; ignoring"
                );
                return None;
            }
        }
        if self.decode_budget_exhausted(generation) {
            // Pulling this generation again cannot end differently; refuse the
            // descriptor so the failure costs one frame per stall round, not a
            // full snapshot. Only a plain return: dropping the session here
            // and re-requesting repair would loop repair -> `RangeEvicted` ->
            // re-arm -> refuse at network rate, while the armed session is
            // paced by the stall sweep. The budget resets the moment the peer
            // offers a new generation.
            tracing::error!(
                target: "shard",
                shard = self.id,
                peer = header.replica,
                snapshot_seq = generation,
                "state transfer generation kept failing to decode; refusing it \
                 until the peer checkpoints a new one"
            );
            return None;
        }
        Some(generation)
    }

    /// Ask for the next missing chunk of the in-flight transfer (artifacts
    /// pulled in manifest order). No-op when nothing is missing or no
    /// manifest is accepted yet; also the stall-retry re-request.
    pub(super) async fn request_pending_state_chunk(&self)
    where
        B: MessageBus,
    {
        let planes = self.plane.inner();
        let Some(ref consensus) = planes.0.consensus else {
            return;
        };
        // Same clamp the serving side applies, so a bus ceiling below
        // `STATE_CHUNK_LEN` shrinks the ask instead of leaving the server to
        // silently serve less than was requested.
        let chunk_len_max = self.state_chunk_len_max() as u64;
        let request = {
            let session = self.metadata_transfer.borrow();
            session.as_ref().and_then(|session| {
                if !session.target_accepted {
                    return None;
                }
                consensus::next_pending_chunk(&session.artifacts, chunk_len_max).map(
                    |(artifact, offset, len)| (session.nonce, session.node, artifact, offset, len),
                )
            })
        };
        if let Some((nonce, node, artifact, offset, len)) = request {
            self.send_request_state_chunk(StateChunkRequest {
                cluster: consensus.cluster(),
                self_id: consensus.replica(),
                node,
                nonce,
                namespace: consensus.group(),
                partition_incarnation: consensus.partition_incarnation(),
                configuration_epoch: consensus.configuration_epoch(),
                artifact,
                offset,
                len,
            })
            .await;
        }
    }

    /// Drop a metadata transfer that has not started to install, on a
    /// primary-elect about to start its view, which must not install one.
    pub(super) fn abandon_metadata_fetch(&self, consensus: &VsrConsensus<B>) {
        let stage = consensus.state_transfer_stage();
        let fetching = matches!(
            stage,
            consensus::StateTransferStage::AwaitingTarget | consensus::StateTransferStage::Fetching
        );
        if !fetching && self.metadata_transfer.borrow().is_none() {
            return;
        }
        tracing::info!(
            target: "shard",
            shard = self.id,
            ?stage,
            view = consensus.view(),
            "dropping the metadata state transfer of a replica about to lead"
        );
        *self.metadata_transfer.borrow_mut() = None;
        if fetching {
            consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
        }
    }

    /// Arm a fresh metadata transfer session against `node` and request its
    /// descriptor.
    ///
    /// Every arming site goes through here. Three near-identical session
    /// literals had already drifted on the retry budget, which is why that
    /// budget now lives on the shard ([`Self::metadata_transfer_attempts`])
    /// instead of being re-minted with each session.
    pub(super) async fn arm_metadata_transfer<P>(&self, consensus: &VsrConsensus<B, P>, node: u8)
    where
        B: MessageBus,
        P: Pipeline<Entry = consensus::PipelineEntry>,
    {
        let nonce = iggy_common::random_id::get_uuid();
        *self.metadata_transfer.borrow_mut() = Some(MetadataTransferSession {
            nonce,
            node,
            commit_op: 0,
            donor_view: 0,
            donor_epoch: 0,
            // Set when a descriptor is accepted; a session with no accepted
            // descriptor never reaches the install path that reads it.
            generation: 0,
            artifacts: Vec::new(),
            target_accepted: false,
            idle_ticks: 0,
        });
        // A lost request is not sent again here: the stall retry of the
        // session asks for the descriptor again.
        let _: Option<()> = consensus
            .send_to_node(node, state_transfer_request(consensus, nonce))
            .await
            .ok();
    }

    /// Repair the metadata journal from `node`, unless the configuration that
    /// this replica holds does not name it. The voter change that it still has
    /// to enter then comes first.
    async fn repair_metadata_from_node(&self, consensus: &VsrConsensus<B>, node: u8)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        if let Some(peer) = consensus.members().member(node) {
            self.maybe_request_metadata_repair(consensus, peer).await;
        }
    }

    /// Largest state-chunk PAYLOAD this side will put on the wire.
    ///
    /// Clamped so header + payload stays inside the bus ceiling. Above it the
    /// RECEIVING transport rejects the frame and tears down the entire replica
    /// connection, which surfaces to an operator as an unexplained link flap.
    /// Both ends derive their chunk size from this same function, so a bus cap
    /// below [`STATE_CHUNK_LEN`] shrinks the chunk rather than making large
    /// artifacts untransferable.
    pub(super) fn state_chunk_len_max(&self) -> usize {
        let budget = self
            .bus_max_message_size
            .get()
            .saturating_sub(size_of::<StateChunkHeader>());
        // A bus cap at or below one header cannot carry a chunk at all. Serve
        // one byte at a time rather than zero: a zero-length chunk is the
        // livelock `on_request_state_chunk` refuses, and the boot validator
        // rejects this configuration anyway.
        budget.clamp(1, STATE_CHUNK_LEN as usize)
    }

    /// Burn one stalled repair round; `true` once the budget is exhausted and
    /// the session should be re-armed against a different peer.
    ///
    /// The partition twin is `IggyPartition::burn_repair_attempt`, and it lives
    /// on the shard here for the same reason `metadata_transfer_attempts` does:
    /// one metadata group per node. It has to outlive the SESSION either way,
    /// or the rotation that mints a new one would reset the count and re-target
    /// forever without giving up on a peer. Only
    /// [`Self::note_metadata_repair_walked`] clears it.
    pub(super) fn burn_metadata_repair_attempt(&self, view: u32) -> bool {
        let (charged_view, attempts) = self.metadata_repair_attempts.get();
        let attempts = if charged_view == view {
            attempts + 1
        } else {
            1
        };
        self.metadata_repair_attempts.set((view, attempts));
        attempts > partitions::REPAIR_MAX_STALL_RETRIES
    }

    /// Whether this view has already spent its merged-log repair budget.
    pub(super) const fn metadata_repair_exhausted(&self, view: u32) -> bool {
        let (charged_view, attempts) = self.metadata_repair_attempts.get();
        charged_view == view && attempts > partitions::REPAIR_MAX_STALL_RETRIES
    }

    /// Burn one retry round; `true` once the budget is exhausted.
    pub(super) fn burn_metadata_transfer_attempt(&self) -> bool {
        let attempts = self.metadata_transfer_attempts.get() + 1;
        self.metadata_transfer_attempts.set(attempts);
        attempts > STATE_TRANSFER_MAX_STALL_RETRIES
    }

    /// Real progress: reset the retry budget.
    ///
    /// The budget bounds CONSECUTIVE failures, not lifetime ones. Without this
    /// five stalls scattered across a large transfer would abandon one that was
    /// nearly done, throwing away every byte already pulled.
    fn note_metadata_transfer_progress(&self) {
        self.metadata_transfer_attempts.set(0);
    }

    /// A usable repair frame landed in the window: restart the stall clock.
    ///
    /// A window is served in `REPAIR_CHUNK_MAX` slices and nothing else resets
    /// `idle_ticks`, so a healthy multi-chunk stream would cross the retry interval
    /// on its own and rotate off a peer that is answering.
    ///
    /// Clock only. A repair prepare carries no sender and no session nonce (the
    /// frame IS the stored prepare, and its identity checksum covers every byte
    /// that could hold one), so a peer this session already rotated away from can
    /// land in-flight frames here and be credited to its successor. On the clock
    /// that costs one retry interval and is bounded, since nothing re-requests from
    /// that peer. On the budget it would cost rotation itself. See
    /// [`Self::note_metadata_repair_walked`].
    pub(super) fn note_metadata_repair_clock(&self) {
        if let Some(session) = self.metadata_repair.borrow_mut().as_mut() {
            session.idle_ticks = 0;
        }
    }

    /// The repair this session asked for is landing: restart the clock and the
    /// budget.
    ///
    /// Takes only attributable signals, which a bare frame is not. Terminators are
    /// fenced on `session.nonce` before reaching here, so they came from the
    /// targeted peer; an advanced `commit_min` is the gap actually closing,
    /// whoever supplied the bytes.
    ///
    /// Stricter than the "any frame" rule it replaced: a re-request re-serves ops
    /// already held, so a peer answering with nothing new used to clear its own
    /// budget and could never be rotated away from.
    pub(super) fn note_metadata_repair_walked(&self) {
        self.metadata_repair_attempts.set((0, 0));
        self.note_metadata_repair_clock();
    }

    /// Charge one decode failure against `snapshot_seq`'s generation; `true`
    /// once that generation's budget is spent. A different generation restarts
    /// the count: the peer checkpointed since, so the artifacts are new bytes
    /// worth full retries.
    fn burn_decode_failure(&self, snapshot_seq: u64) -> bool {
        let failures = match self.metadata_transfer_decode_failures.get() {
            Some((seq, failures)) if seq == snapshot_seq => failures + 1,
            _ => 1,
        };
        self.metadata_transfer_decode_failures
            .set(Some((snapshot_seq, failures)));
        failures > STATE_TRANSFER_MAX_DECODE_RETRIES
    }

    /// Whether `snapshot_seq`'s generation already spent its decode budget.
    /// Gates descriptor acceptance, so an exhausted generation costs one
    /// refused descriptor per repair round instead of a full pull.
    const fn decode_budget_exhausted(&self, snapshot_seq: u64) -> bool {
        matches!(
            self.metadata_transfer_decode_failures.get(),
            Some((seq, failures))
                if seq == snapshot_seq && failures > STATE_TRANSFER_MAX_DECODE_RETRIES
        )
    }

    /// Serve one chunk out of the cached offer. An unknown nonce (offer
    /// evicted, e.g. the serving process restarted) answers with an
    /// `available = 0` descriptor so the requester restarts its session.
    pub(super) async fn on_request_state_chunk(
        &self,
        msg: &Message<RequestStateChunkHeader>,
        requester: TransferPeer,
    ) where
        B: MessageBus,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        let metadata_frame = planes
            .0
            .consensus
            .as_ref()
            .is_some_and(|consensus| consensus.group() == header.group);
        if !metadata_frame {
            return self.on_partition_request_state_chunk(msg, requester).await;
        }
        let Some(ref consensus) = planes.0.consensus else {
            return;
        };
        let cluster = consensus.cluster();
        let self_id = consensus.replica();
        let members = consensus.members();

        // Never serve a frame the receiving transport will reject: anything past
        // `max_message_size` tears down the whole replica connection, which reads
        // as an unexplained link flap. Bounded by the requester's own ask, this
        // side's chunk size, and what the bus will carry.
        let chunk_len_max = self.state_chunk_len_max();

        let reply = self.metadata_chunk_reply(
            consensus,
            &header,
            requester,
            cluster,
            self_id,
            chunk_len_max,
        );
        match reply {
            Some(ChunkReply::Chunk(chunk)) => {
                if let Some(node) = requester.node(&members) {
                    // A lost chunk is not sent again here: the stall retry of
                    // the requester asks for the same chunk again.
                    let _: Option<()> = self
                        .bus
                        .send_to_replica(node, chunk.into_generic().into_frozen())
                        .await
                        .ok();
                }
            }
            Some(ChunkReply::Unavailable { transient }) => {
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    ?requester,
                    transient,
                    "state chunk request for an unknown offer; telling requester to restart"
                );
                let _: bool = self
                    .send_state_transfer_target(
                        TransferTargetReply {
                            cluster,
                            self_id,
                            members: consensus.members(),
                            target: requester,
                            nonce: header.nonce,
                            namespace: header.group,
                            partition_incarnation: consensus.partition_incarnation(),
                            configuration_epoch: consensus.configuration_epoch(),
                        },
                        TransferDescriptor::unavailable(
                            transient,
                            consensus.view(),
                            consensus.commit_max(),
                        ),
                    )
                    .await;
            }
            None => {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    ?requester,
                    artifact = header.artifact,
                    offset = header.offset,
                    "state chunk request out of artifact bounds; ignoring"
                );
            }
        }
    }

    /// The reply to one metadata chunk request, decided inside the offers
    /// borrow: the chunk, an unavailable answer for an unknown offer, or `None`
    /// for a request out of the bounds of its artifact.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a 64-bit `usize` holds every `u64` offset on the 64-bit targets the server builds \
                  for, and a chunk frame is one header and at most `STATE_CHUNK_LEN` (256 KiB) of \
                  payload"
    )]
    fn metadata_chunk_reply(
        &self,
        consensus: &VsrConsensus<B>,
        header: &RequestStateChunkHeader,
        requester: TransferPeer,
        cluster: u128,
        self_id: u8,
        chunk_len_max: usize,
    ) -> Option<ChunkReply>
    where
        B: MessageBus,
    {
        // Frame built inside the borrow; every send runs after it drops (a
        // RefCell borrow must not cross an await on the shard).
        let mut offers = self.state_transfer_offers.borrow_mut();
        let served = offers
            .get_mut(&(header.group, requester))
            .filter(|served| served.nonce == header.nonce);
        served.map_or(
            Some(ChunkReply::Unavailable { transient: true }),
            |served| {
                let ServedOffer::Metadata(offer) = &served.offer else {
                    return Some(ChunkReply::Unavailable { transient: true });
                };
                // Manifest-index addressing: an index past the offer is a
                // requester bug (or a stale frame) and is dropped below.
                let last_artifact = offer.len().saturating_sub(1);
                let artifact_bytes = offer.payload(header.artifact as usize)?;
                let start = header.offset as usize;
                // A request AT the end of an artifact has nothing left to serve.
                // Answering it with `Some(&[])` -- which `get(len..len)` happily
                // returns -- would extend nothing on the receiver, reset both
                // sides' idle counters, and be re-requested at the same offset
                // forever: an unbounded empty-frame ping-pong with the rejoining
                // replica withholding `PrepareOk` for the life of the process.
                // Reachable when a rebuilt offer is SHORTER than the manifest the
                // receiver accepted (a client logged out between the two builds).
                if start >= artifact_bytes.len() {
                    return None;
                }
                let end = start
                    .saturating_add((header.len as usize).min(chunk_len_max))
                    .min(artifact_bytes.len());
                let payload = artifact_bytes.get(start..end)?;
                // Only now that bytes are actually going out: an out-of-bounds or
                // stale frame must not flip a live offer onto the short expiry.
                // Tail of the final artifact means the receiver holds everything
                // the manifest promised, so the offer only has to outlive a
                // possible re-request of this very chunk.
                if header.artifact as usize == last_artifact && end >= artifact_bytes.len() {
                    served.fully_served = true;
                }
                // Serving a chunk is the only liveness signal the offer gets;
                // the expiry sweep drops it once these stop arriving. Set here
                // rather than on entry so a request that serves NOTHING cannot
                // keep an abandoned offer alive.
                served.idle_ticks = 0;
                let total_size = size_of::<StateChunkHeader>() + payload.len();
                let mut chunk = Message::<StateChunkHeader>::new(total_size);
                chunk.as_mut_slice()[size_of::<StateChunkHeader>()..].copy_from_slice(payload);
                Some(ChunkReply::Chunk(chunk.transmute_header(
                    |_, h: &mut StateChunkHeader| {
                        h.command = Command::StateChunk;
                        h.cluster = cluster;
                        h.replica = self_id;
                        h.nonce = header.nonce;
                        h.group = header.group;
                        h.partition_incarnation = consensus.partition_incarnation();
                        h.configuration_epoch = consensus.configuration_epoch();
                        h.artifact = header.artifact;
                        h.offset = header.offset;
                        h.size = total_size as u32;
                        h.seal();
                    },
                )))
            },
        )
    }

    /// Receive one chunk; on the last one, verify + install + hand the tail
    /// to journal repair.
    pub(super) async fn on_state_chunk(&self, msg: &Message<StateChunkHeader>)
    where
        B: MessageBus + 'static,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
        T: ShardsTable,
    {
        let header = *msg.header();
        let planes = self.plane.inner();
        let metadata_frame = planes
            .0
            .consensus
            .as_ref()
            .is_some_and(|consensus| consensus.group() == header.group);
        if !metadata_frame {
            return self.on_partition_state_chunk(msg).await;
        }

        {
            let mut session = self.metadata_transfer.borrow_mut();
            let Some(session) = session.as_mut() else {
                return;
            };
            if session.nonce != header.nonce || !session.target_accepted {
                return;
            }
            let payload = &msg.as_slice()[size_of::<StateChunkHeader>()..header.size as usize];
            // Sequential-offset, overrun, and zero-byte-payload guards live in
            // the shared session math so both planes keep the exact invariants.
            if !consensus::append_chunk(
                &mut session.artifacts,
                header.artifact,
                header.offset,
                payload,
            ) {
                return;
            }
            session.idle_ticks = 0;
        }
        self.note_metadata_transfer_progress();
        self.on_transfer_progress().await;
    }

    /// Drive the in-flight transfer forward: request the next missing chunk,
    /// or - once every artifact is complete - verify, decode, and install.
    /// Shared by descriptor acceptance and chunk arrival, so a manifest whose
    /// artifacts are already complete (all empty) installs without waiting
    /// for a chunk that will never come.
    async fn on_transfer_progress(&self)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let planes = self.plane.inner();
        let Some(ref consensus) = planes.0.consensus else {
            return;
        };
        // The stage is the authority on whether this transfer is still wanted,
        // and it can be cleared from OUTSIDE this file: the probe-exhausted
        // election fallback lives in the consensus crate, which cannot reach
        // `metadata_transfer`, so it drops the stage to `Idle` (legal from
        // `Fetching`, hence silent) and leaves the session armed with its nonce
        // intact. Chunks then keep arriving, the pull completes, and the
        // `Installing` transition below asserts on an `Idle -> Installing` edge
        // that takes down shard 0. Drop the abandoned session here instead --
        // this is the single funnel both descriptor acceptance and chunk
        // arrival pass through.
        let stage = consensus.state_transfer_stage();
        if stage != consensus::StateTransferStage::Fetching {
            if self.metadata_transfer.borrow().is_some() {
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    ?stage,
                    "metadata state transfer was abandoned out from under its session; \
                     dropping it"
                );
                *self.metadata_transfer.borrow_mut() = None;
            }
            return;
        }
        let complete = {
            let session = self.metadata_transfer.borrow();
            match session.as_ref() {
                Some(session) if session.target_accepted => session
                    .artifacts
                    .iter()
                    .all(consensus::ArtifactProgress::complete),
                _ => return,
            }
        };
        if !complete {
            self.request_pending_state_chunk().await;
            return;
        }

        // All bytes in: verify, decode, install.
        #[expect(
            clippy::expect_used,
            reason = "the `complete` check above returned unless the session is `Some` with an \
                      accepted target, and no await runs between that check and this take"
        )]
        let session = self
            .metadata_transfer
            .borrow_mut()
            .take()
            .expect("session checked above");
        self.install_transferred_metadata(&planes.0, consensus, session)
            .await;
    }

    /// Verify, decode and install the artifacts of a complete transfer, then
    /// hand the tail to journal repair. Artifacts that fail to decode charge
    /// their generation and restart the session against the same peer, or fall
    /// back to journal repair once the generation spent its budget. A failed
    /// install falls back to journal repair too.
    async fn install_transferred_metadata(
        &self,
        metadata: &IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        consensus: &VsrConsensus<B>,
        session: MetadataTransferSession,
    ) where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let node = session.node;
        let commit_op = session.commit_op;
        // From the ACCEPTED descriptor, not re-derived from the artifacts: a
        // scan that aborts before the snapshot entry (unknown kind first, or a
        // checksum mismatch ahead of it) would leave nothing to charge, and an
        // uncharged decode failure re-arms the same peer for the same manifest
        // forever.
        let generation = session.generation;

        let decoded = self.decode_metadata_artifacts(session.artifacts);
        let Some((snapshot, segments, table, table_frontier)) = decoded else {
            // Damage is usually transit corruption, which a re-fetch fixes. But
            // it can also be permanent -- a peer whose artifacts this build
            // cannot decode, or an unknown artifact kind -- and that re-offers
            // identically every round. The stall sweep can never bound this
            // path (frames ARE flowing, so `idle_ticks` never accumulates, and
            // every accepted chunk legitimately resets that budget), so decode
            // failures are charged per snapshot generation instead: a
            // generation past its budget is refused at descriptor time until
            // the peer checkpoints a new one.
            if self.burn_decode_failure(generation) {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    node,
                    snapshot_seq = generation,
                    "state transfer artifacts kept failing to decode; abandoning \
                     and falling back to journal repair"
                );
                if consensus.state_transfer_stage() != consensus::StateTransferStage::Idle {
                    consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
                }
                let _: CommitWalkStop = metadata.commit_journal().await;
                self.repair_metadata_from_node(consensus, node).await;
                return;
            }
            // Restart the session from scratch against the same peer (fresh
            // nonce; the peer re-offers).
            if consensus.state_transfer_stage() == consensus::StateTransferStage::Fetching {
                consensus.set_state_transfer_stage(consensus::StateTransferStage::AwaitingTarget);
            }
            self.arm_metadata_transfer(consensus, node).await;
            return;
        };

        consensus.set_state_transfer_stage(consensus::StateTransferStage::Installing);
        match metadata
            .install_state_transfer(
                &snapshot,
                segments,
                table,
                table_frontier,
                commit_op,
                comparable_donor_view(consensus, session.donor_view, session.donor_epoch),
            )
            .await
        {
            Ok(outcome) => {
                consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
                #[cfg(feature = "simulator")]
                if let Some(history) = self.transfer_history.get() {
                    history.record_metadata_install(consensus.node_id(), commit_op);
                }
                // A completed install: both budgets start fresh for any later
                // rejoin rather than carrying this one's failures forward.
                self.note_metadata_transfer_progress();
                self.metadata_transfer_decode_failures.set(None);
                if outcome.pairing_durable {
                    // `installed_frontier`, not the transferred snapshot's op: the install
                    // returns `max(snapshot_seq, local_applied)`, which differs whenever a
                    // serving peer offers a snapshot BEHIND this replica (checkpoints are
                    // node-local) and the local state machine is kept instead.
                    tracing::info!(
                        target: "shard",
                        shard = self.id,
                        installed_frontier = outcome.installed_frontier,
                        commit_op,
                        table_frontier,
                        "metadata state transfer installed; handing tail to journal repair"
                    );
                } else {
                    // Deliberately NOT prefixed with the success line's text:
                    // the specs match log substrings, so a shared prefix would
                    // let every one of them pass on the degraded path.
                    tracing::warn!(
                        target: "shard",
                        shard = self.id,
                        installed_frontier = outcome.installed_frontier,
                        commit_op,
                        table_frontier,
                        "metadata state transfer landed WITHOUT a durable checkpoint \
                         pairing; the next superblock write records it"
                    );
                }
                // Walk whatever is already walkable, then let repair fetch
                // the (snapshot_seq, commit_max] tail.
                let _: CommitWalkStop = metadata.commit_journal().await;
                self.repair_metadata_from_node(consensus, node).await;
            }
            Err(error) => {
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    %error,
                    "state transfer install failed; falling back to journal repair"
                );
                // A failed write on this replica says nothing about the
                // snapshot. Every other refusal repeats for the same
                // generation, and the chunks of each fetch refill the stall
                // budget.
                if !matches!(
                    error,
                    SnapshotError::Io(_)
                        | SnapshotError::Persist { .. }
                        | SnapshotError::TransferSuperblockNotDurable { .. }
                ) {
                    let _: bool = self.burn_decode_failure(generation);
                }
                consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
                let _: CommitWalkStop = metadata.commit_journal().await;
                self.repair_metadata_from_node(consensus, node).await;
            }
        }
    }

    /// Check each artifact of a complete transfer against its checksum and
    /// pick the snapshot, the stream segments in manifest order, the client
    /// table and its frontier. `None` when an artifact is damaged or of an
    /// unknown kind, one of the snapshot and the table is missing, or the
    /// table does not decode.
    fn decode_metadata_artifacts(
        &self,
        artifacts: Vec<consensus::ArtifactProgress>,
    ) -> Option<TransferredMetadata> {
        // Per-artifact integrity, then pick the pieces this plane installs.
        // Unknown kinds are refused rather than skipped: an artifact the
        // serving peer thought worth shipping but this receiver cannot
        // install would otherwise be silently dropped.
        let mut snapshot: Option<Vec<u8>> = None;
        let mut table_artifact: Option<(Vec<u8>, u64)> = None;
        // In manifest order, which is the order of the list in the snapshot.
        let mut segments: Vec<Vec<u8>> = Vec::new();
        let mut damaged = false;
        for (index, artifact) in artifacts.into_iter().enumerate() {
            let actual = consensus::state_artifact_checksum(&artifact.buf);
            if actual != artifact.entry.checksum {
                tracing::error!(
                    target: "shard",
                    shard = self.id,
                    artifact = index,
                    kind = artifact.entry.kind,
                    "state transfer artifact checksum mismatch"
                );
                damaged = true;
                break;
            }
            match artifact.entry.kind {
                consensus::artifact_kind::METADATA_SNAPSHOT => snapshot = Some(artifact.buf),
                consensus::artifact_kind::CLIENT_TABLE => {
                    table_artifact = Some((artifact.buf, artifact.entry.frontier));
                }
                consensus::artifact_kind::METADATA_STREAM_SEGMENT => segments.push(artifact.buf),
                kind => {
                    tracing::error!(
                        target: "shard",
                        shard = self.id,
                        kind,
                        "state transfer manifest carries a kind this plane cannot install"
                    );
                    damaged = true;
                    break;
                }
            }
        }

        if damaged {
            None
        } else if let (Some(snapshot), Some((table_bytes, table_frontier))) =
            (snapshot, table_artifact)
        {
            match consensus::ClientTable::decode(&table_bytes) {
                Ok(table) => Some((snapshot, segments, table, table_frontier)),
                Err(error) => {
                    tracing::error!(
                        target: "shard",
                        shard = self.id,
                        %error,
                        "transferred client table undecodable"
                    );
                    None
                }
            }
        } else {
            tracing::error!(
                target: "shard",
                shard = self.id,
                "state transfer manifest is missing the snapshot or client table artifact"
            );
            None
        }
    }
}

/// A `RequestStateTransfer` frame under `nonce` for the group of `consensus`.
#[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
pub fn state_transfer_request<B, P>(
    consensus: &VsrConsensus<B, P>,
    nonce: u128,
) -> Frozen<MESSAGE_ALIGN>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    Message::<RequestStateTransferHeader>::new(size_of::<RequestStateTransferHeader>())
        .transmute_header(|_, h: &mut RequestStateTransferHeader| {
            h.command = Command::RequestStateTransfer;
            h.cluster = consensus.cluster();
            h.replica = consensus.replica();
            h.nonce = nonce;
            h.group = consensus.group();
            h.partition_incarnation = consensus.partition_incarnation();
            h.configuration_epoch = consensus.configuration_epoch();
            h.size = size_of::<RequestStateTransferHeader>() as u32;
            h.seal();
        })
        .into_generic()
        .into_frozen()
}

/// The donor view that an install compares this replica's `log_view` with.
/// A donor of a newer configuration epoch outranks every view of this log:
/// views restart in each epoch, so a log of an older one can claim a view at
/// or above the donor's over entries that the newer epoch never held.
fn comparable_donor_view<B, P>(
    consensus: &VsrConsensus<B, P>,
    donor_view: u32,
    donor_epoch: u64,
) -> u32
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    if donor_epoch > consensus.configuration_epoch() {
        u32::MAX
    } else {
        donor_view
    }
}
