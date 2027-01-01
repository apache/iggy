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

use crate::commit_batch;
use crate::metrics::{frame_drop_reason, frame_drop_variant};
use crate::{IggyShard, ParkProvenance, RestorableMetadataStm, ShardsTable};
use consensus::{
    Consensus, GroupRole, MetadataHandle, PartitionsHandle, ReplicaSet, VsrConsensus,
    configuration_installs,
};
use iggy_binary_protocol::{
    Command, CommitEntry, CommitReplyEntry, Operation, PrepareHeader, PrepareProgressHeader,
};
use iggy_binary_protocol::{PrimaryRebalanceKind, SegmentDeleteKind};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{MessageBus, ReplicaLinkId};
use metadata::impls::metadata::StreamsFrontend;
use partitions::IggyPartition;
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use server_common::{Message, MessageBag};

/// The node a frame's replica link authenticated, and when the frame was queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameOrigin {
    /// The node that the replica link authenticated.
    pub link_node: u8,
    /// [`consensus::configuration_installs`] when the router queued it.
    pub queued_at: u64,
    /// Installed connection that delivered the frame, when carried by the transport.
    pub link: Option<ReplicaLinkId>,
}

/// Where a frame from a replica link goes once it is bound to its sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// To the handlers of its group.
    Group,
    /// To the answer of a refused copy, with the members and view the binding read.
    RefusedProbe { members: ReplicaSet, view: u32 },
    /// To the pulls a learner may make, answered at its link's node.
    LearnerPull,
    /// A learner confirms staging (`Some(op)`) or reports it is unready (`None`)
    /// without contributing a voter acknowledgement.
    LearnerProgress {
        through: Option<u64>,
        nonce: u64,
        operation_id: u64,
    },
    /// A singleton primary and its learner compare their durable append positions.
    LearnerAppend,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    MJ: JournalHandle,
    <MJ as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Deliver a frame from a replica link once it is bound to its sender.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants; only the frames that cross a metadata \
                  configuration epoch take a cut history path, and every other frame goes on \
                  to the binding"
    )]
    pub(crate) async fn on_replica_frame(&self, message: MessageBag, origin: FrameOrigin) {
        if self.refuses_retired_sender(&message, origin.link_node) {
            return;
        }
        let (_, group) = message.routing();
        if group == METADATA_GROUP
            && let Some(consensus) = self.group_consensus(group)
            && !self.installed_after(Some(consensus), group, origin.queued_at, origin.link_node)
            && let Some(epoch) = message.sender_epoch()
        {
            if epoch > consensus.configuration_epoch() {
                self.note_node_past_metadata_epoch(origin.link_node);
            }
            match &message {
                MessageBag::RepairRangeReply(reply)
                    if epoch > consensus.configuration_epoch()
                        && (reply.header().command == Command::RangeEvicted
                            || !reply.body().is_empty()) =>
                {
                    self.install_metadata_cut_history(reply, origin.link_node)
                        .await;
                    return;
                }
                MessageBag::RequestPrepares(request)
                    if epoch < consensus.configuration_epoch()
                        && request.header().from_op == request.header().to_op =>
                {
                    self.serve_metadata_cut_history(request.header(), origin.link_node)
                        .await;
                    return;
                }
                MessageBag::PrepareProgress(_)
                | MessageBag::RequestStartView(_)
                | MessageBag::StartViewChange(_)
                    if epoch > consensus.configuration_epoch() =>
                {
                    self.request_metadata_cut_history(consensus, origin.link_node)
                        .await;
                    return;
                }
                MessageBag::RequestStartView(_)
                | MessageBag::StartViewChange(_)
                | MessageBag::PrepareProgress(_)
                    if epoch < consensus.configuration_epoch()
                        && consensus.members().member(origin.link_node).is_none() =>
                {
                    let leaving = self.plane.metadata().mux_stm.streams().read(|inner| {
                        inner
                            .cluster
                            .removed_metadata_voter(origin.link_node)
                            .is_some_and(|record| epoch <= record.source.epoch)
                    });
                    if leaving {
                        let probe = consensus.storage_view_probe().into_generic().into_frozen();
                        // Each later frame of the leaving node gets a probe of
                        // its own, so a lost one is not sent again.
                        let _: Option<()> =
                            self.bus.send_to_replica(origin.link_node, probe).await.ok();
                    }
                }
                _ => {}
            }
        }
        let Some(delivery) = self.bind_replica_frame(&message, origin) else {
            return;
        };
        if self
            .consume_release_activation_frame(&message, origin)
            .await
        {
            return;
        }
        let Some(message) = self.without_stale_commit_entries(message, origin.queued_at) else {
            return;
        };
        self.deliver_bound_frame(message, origin, group, delivery)
            .await;
    }

    async fn deliver_bound_frame(
        &self,
        message: MessageBag,
        origin: FrameOrigin,
        group: u64,
        delivery: Delivery,
    ) {
        match delivery {
            Delivery::LearnerPull => {
                self.on_learner_pull(message, origin.link_node).await;
            }
            Delivery::LearnerProgress {
                through,
                nonce,
                operation_id,
            } => {
                let Some(link) = origin.link else {
                    return;
                };
                if link.replica != origin.link_node
                    || self.bus.replica_link_epoch(origin.link_node) != Some(link.epoch)
                {
                    return;
                }
                self.on_learner_progress(
                    group,
                    origin.link_node,
                    link.epoch,
                    through,
                    nonce,
                    operation_id,
                );
            }
            Delivery::LearnerAppend => {
                if let MessageBag::PrepareProgress(progress) = message {
                    self.on_learner_append(progress.header(), origin.link_node)
                        .await;
                }
            }
            Delivery::Group => {
                let provenance = self.parked_prepare_origin(&message, origin);
                self.dispatch_message(message, provenance).await;
            }
            Delivery::RefusedProbe { members, view } => {
                if let MessageBag::PrepareProgress(probe) = message {
                    self.answer_storage_view_unmounted(probe.header(), members, view)
                        .await;
                }
            }
        }
    }

    fn parked_prepare_origin(
        &self,
        message: &MessageBag,
        origin: FrameOrigin,
    ) -> Option<ParkProvenance> {
        let MessageBag::Prepare(prepare) = message else {
            return None;
        };
        let header = prepare.header();
        if !header.operation.is_partition() || self.group_consensus(header.group).is_some() {
            return None;
        }
        Some(ParkProvenance {
            origin: Some(origin),
            epoch: self
                .plane
                .metadata()
                .mux_stm
                .streams()
                .created_revision_for_namespace(IggyNamespace::from_raw(header.group)),
            passes: 0,
        })
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Where a frame from a replica link goes, `None` when it is dropped. A
    /// voter frame must name the member index its link's node holds, so no
    /// node can vote or acknowledge in another member's slot. A learner may
    /// pull and confirm its applied partition history.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants; only a `Prepare` binds to the primary of its \
                  view, and every other voter frame to the member index that it names"
    )]
    pub(crate) fn bind_replica_frame(
        &self,
        message: &MessageBag,
        origin: FrameOrigin,
    ) -> Option<Delivery>
    where
        M: StreamsFrontend,
    {
        let link_node = origin.link_node;
        if let Some(bound) = self.control_frame_is_bound(message, origin) {
            return bound.then_some(Delivery::Group);
        }
        let (_, group) = message.routing();
        // A group this shard does not hold yet is judged when it materialises,
        // by the gates its handlers run.
        let Some(consensus) = self.group_consensus(group) else {
            return self.bind_unmounted_frame(message, link_node);
        };
        if self.installed_after(Some(consensus), group, origin.queued_at, link_node) {
            return None;
        }
        if let MessageBag::PrepareProgress(progress) = message
            && progress.header().is_learner_append()
        {
            let bound = Self::learner_append_is_bound(consensus, progress.header(), link_node);
            return self
                .bound_or_dropped(bound, message, link_node)
                .then_some(Delivery::LearnerAppend);
        }
        if let Some(epoch) = message.sender_epoch() {
            let local = consensus.configuration_epoch();
            let metadata = group == METADATA_GROUP;
            if metadata
                && epoch < local
                && let MessageBag::PrepareProgress(probe) = message
                && probe.header().kind == PrepareProgressHeader::RECOVERY_PROBE
                && probe.header().cluster == consensus.cluster()
                && probe.header().partition_incarnation == consensus.partition_incarnation()
            {
                return self.plane.metadata().mux_stm.streams().read(|inner| {
                    let transition = inner
                        .cluster
                        .metadata_transitions
                        .values()
                        .rev()
                        .find(|record| record.source.epoch == epoch)?;
                    let members = ReplicaSet::new(&transition.source.members).ok()?;
                    (members.member(link_node) == Some(probe.header().replica)
                        && members.member(consensus.node_id()).is_some())
                    .then(|| Delivery::RefusedProbe {
                        members,
                        view: consensus.durable_recovery_view().0,
                    })
                });
            }
            // A node that missed the metadata cut (including a removed source
            // voter learning its removal) repairs up to it from the voters that
            // already entered a newer epoch.
            if metadata && epoch < local && is_learner_pull(message) {
                return self
                    .follows_metadata_history(consensus, link_node, epoch)
                    .then_some(Delivery::LearnerPull);
            }
            if metadata
                && epoch > local
                && (self.cut_transfer_reply(consensus, message, link_node, epoch)
                    || (matches!(message, MessageBag::RepairRangeReply(_))
                        && matches!(consensus.role_of(link_node), Some(GroupRole::Voter { .. }))))
            {
                return Some(Delivery::Group);
            }
            if !self.epoch_matches(consensus, epoch, link_node, message.command()) {
                return None;
            }
        }
        let delivery = match consensus.role_of(link_node) {
            Some(GroupRole::Voter { member }) => {
                let bound = match message {
                    MessageBag::Prepare(prepare) => {
                        member == consensus.primary_index(prepare.header().view)
                            && message.partition_source_replica().is_none_or(|replica| {
                                self.member_is_known(
                                    consensus.replica_count(),
                                    replica,
                                    "partition consensus frame",
                                )
                            })
                    }
                    // A repaired prepare names its creator, not its sender, so
                    // any voter may serve it under its original identity.
                    message => message
                        .sender_member()
                        .is_none_or(|claimed| claimed == member),
                };
                bound.then_some(Delivery::Group)
            }
            Some(GroupRole::Learner { .. }) => Self::learner_delivery(consensus, message),
            None => None,
        };
        if !self.bound_or_dropped(delivery.is_some(), message, link_node) {
            return None;
        }
        delivery
    }

    fn learner_delivery(consensus: &VsrConsensus<B>, message: &MessageBag) -> Option<Delivery> {
        let MessageBag::PrepareProgress(reply) = message else {
            return is_learner_pull(message).then_some(Delivery::LearnerPull);
        };
        let header = reply.header();
        if header.group == METADATA_GROUP
            || !consensus.is_normal()
            || !consensus.is_primary()
            || header.kind != PrepareProgressHeader::REPLY
            || header.replica != u8::MAX
            || header.cluster != consensus.cluster()
            || header.partition_incarnation != consensus.partition_incarnation()
            || header.view != consensus.view()
        {
            return None;
        }
        if header.ready == 1 && header.received_op <= consensus.commit_min() {
            Some(Delivery::LearnerProgress {
                through: Some(header.received_op),
                nonce: header.nonce,
                operation_id: header.observed_op,
            })
        } else if header.ready == 0 && header.received_op == 0 && header.held_op == 0 {
            Some(Delivery::LearnerProgress {
                through: None,
                nonce: header.nonce,
                operation_id: header.observed_op,
            })
        } else {
            None
        }
    }

    fn bind_unmounted_frame(&self, message: &MessageBag, link_node: u8) -> Option<Delivery>
    where
        M: StreamsFrontend,
    {
        if let MessageBag::PrepareProgress(probe) = message {
            if probe.header().is_learner_append() {
                return None;
            }
            if probe.header().kind == PrepareProgressHeader::RECOVERY_PROBE {
                let (members, view) = self.refused_copy_members(probe.header())?;
                let bound = members.member(link_node) == Some(probe.header().replica);
                return self
                    .bound_or_dropped(bound, message, link_node)
                    .then_some(Delivery::RefusedProbe { members, view });
            }
        }
        Some(Delivery::Group)
    }

    fn learner_append_is_bound(
        consensus: &VsrConsensus<B>,
        header: &PrepareProgressHeader,
        node: u8,
    ) -> bool {
        if header.group == METADATA_GROUP
            || header.cluster != consensus.cluster()
            || header.partition_incarnation != consensus.partition_incarnation()
            || header.configuration_epoch != consensus.configuration_epoch()
            || header.view != consensus.view()
            || consensus.replica_count() != 1
            || !consensus.is_normal()
        {
            return false;
        }
        match (header.kind, consensus.role_of(node)) {
            (PrepareProgressHeader::LEARNER_APPEND_PROBE, Some(GroupRole::Voter { member })) => {
                consensus.is_learner()
                    && header.replica == member
                    && member == consensus.primary_index(header.view)
            }
            (PrepareProgressHeader::LEARNER_APPEND_REPLY, Some(GroupRole::Learner { .. })) => {
                consensus.is_primary() && header.replica == u8::MAX && header.ready == 1
            }
            _ => false,
        }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants, and only the two frames of a state transfer \
                  answer a cut pull"
    )]
    fn cut_transfer_reply(
        &self,
        consensus: &VsrConsensus<B>,
        message: &MessageBag,
        link_node: u8,
        epoch: u64,
    ) -> bool {
        if self
            .metadata_cut
            .pull
            .get()
            .is_none_or(|pull| pull.node != link_node || pull.transfer_epoch != Some(epoch))
        {
            return false;
        }
        let (cluster, incarnation, nonce) = match message {
            MessageBag::StateTransferTarget(frame) => (
                frame.header().cluster,
                frame.header().partition_incarnation,
                frame.header().nonce,
            ),
            MessageBag::StateChunk(frame) => (
                frame.header().cluster,
                frame.header().partition_incarnation,
                frame.header().nonce,
            ),
            _ => return false,
        };
        cluster == consensus.cluster()
            && incarnation == 0
            && self
                .metadata_transfer
                .borrow()
                .as_ref()
                .is_some_and(|session| session.nonce == nonce && session.node == link_node)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants; the control frames that name a node id are \
                  bound here, a request is always bound, and every other frame is left to its \
                  group (`None`)"
    )]
    fn control_frame_is_bound(&self, message: &MessageBag, origin: FrameOrigin) -> Option<bool> {
        let link_node = origin.link_node;
        let (sender, learner_allowed) = match message {
            // Each entry is checked against its own group's configuration.
            MessageBag::Commit(batch) => (batch.header().replica, None),
            MessageBag::CommitReply(batch) => (batch.header().replica, None),
            MessageBag::PrimaryRebalance(frame) => (
                frame.header().replica,
                Some(frame.header().kind == PrimaryRebalanceKind::MetadataReply),
            ),
            MessageBag::SegmentDelete(frame) => (
                frame.header().replica,
                Some(frame.header().kind == SegmentDeleteKind::Query),
            ),
            MessageBag::ActivationReadiness(frame) => (frame.header().0.replica, Some(true)),
            MessageBag::ForwardRegister(frame) => (frame.header().replica, Some(true)),
            MessageBag::ForwardLogout(frame) => (frame.header().replica, Some(true)),
            MessageBag::ForwardRegisterResult(frame) => (frame.header().replica, Some(false)),
            MessageBag::ForwardLogoutResult(frame) => (frame.header().replica, Some(false)),
            // A learner reports only for itself, which the metadata primary checks.
            MessageBag::ForwardCompletion(frame) => (
                frame.header().replica,
                Some(matches!(
                    frame.header().operation,
                    Operation::CompleteConsumerGroupRevocation | Operation::ReportClusterTransition
                )),
            ),
            MessageBag::ConsumerSessionHeartbeat(frame) => (
                frame.header().replica,
                Some(frame.header().command == Command::ConsumerSessionHeartbeat),
            ),
            MessageBag::Request(_) => return Some(true),
            _ => return None,
        };
        let allowed = if let Some(learner_allowed) = learner_allowed {
            let consensus = self.plane.metadata().consensus.as_ref();
            if self.installed_after(consensus, METADATA_GROUP, origin.queued_at, link_node) {
                return Some(false);
            }
            match consensus.and_then(|group| group.role_of(link_node)) {
                Some(GroupRole::Voter { .. }) => true,
                Some(GroupRole::Learner { .. }) => learner_allowed,
                None => false,
            }
        } else {
            true
        };
        Some(self.bound_or_dropped(sender == link_node && allowed, message, link_node))
    }

    /// `message` without the batch entries of groups that installed a
    /// configuration after it was queued, `None` when none is left.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants, and only the two batch frames carry entries \
                  of several groups"
    )]
    pub(crate) fn without_stale_commit_entries(
        &self,
        message: MessageBag,
        queued_at: u64,
    ) -> Option<MessageBag> {
        if configuration_installs() == queued_at {
            return Some(message);
        }
        match message {
            MessageBag::Commit(batch) => {
                let header = *batch.header();
                commit_batch::retain_entries(
                    batch,
                    header.checksum_body,
                    |entry: &CommitEntry| {
                        !self.installed_after(
                            self.group_consensus(entry.group),
                            entry.group,
                            queued_at,
                            header.replica,
                        )
                    },
                    |entries| {
                        commit_batch::encode_commit_batch(header.cluster, header.replica, entries)
                    },
                )
                .map(MessageBag::Commit)
            }
            MessageBag::CommitReply(batch) => {
                let header = *batch.header();
                commit_batch::retain_entries(
                    batch,
                    header.checksum_body,
                    |entry: &CommitReplyEntry| {
                        !self.installed_after(
                            self.group_consensus(entry.group),
                            entry.group,
                            queued_at,
                            header.replica,
                        )
                    },
                    |entries| {
                        commit_batch::encode_commit_reply_batch(
                            header.cluster,
                            header.replica,
                            entries,
                        )
                    },
                )
                .map(MessageBag::CommitReply)
            }
            other => Some(other),
        }
    }

    /// Whether `group` installed its configuration after `queued_at`.
    /// `consensus` is the one `group` resolves to, passed in so a frame costs
    /// one lookup of its group.
    fn installed_after(
        &self,
        consensus: Option<&VsrConsensus<B>>,
        group: u64,
        queued_at: u64,
        sender: u8,
    ) -> bool {
        let installed_at = consensus.map_or(0, VsrConsensus::installed_at);
        if installed_at <= queued_at {
            return false;
        }
        self.metrics.record_frame_drop(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::STALE_CONFIGURATION,
        );
        tracing::debug!(
            shard = self.id,
            group,
            sender,
            "Dropped traffic for group {group:#x} from node {sender} queued before the group installed its configuration."
        );
        true
    }

    /// Whether a batch entry from node `sender` names the member index that
    /// node holds in the entry's group, at the group's configuration epoch.
    pub(crate) fn batch_entry_is_bound(
        &self,
        consensus: &VsrConsensus<B>,
        sender: u8,
        member: u8,
        epoch: u64,
    ) -> bool {
        let group = consensus.group();
        if consensus.members().member(sender) == Some(member) {
            return self.epoch_matches(consensus, epoch, sender, Command::Commit);
        }
        self.metrics.record_frame_drop(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::SENDER_UNBOUND,
        );
        tracing::debug!(
            shard = self.id,
            group,
            sender,
            member,
            "Dropped a batch entry of group {group:#x} from node {sender} that names member {member}."
        );
        false
    }

    /// Whether a frame from `sender` names the configuration epoch its group
    /// holds here. A frame of another epoch counts members by another voter
    /// set, so its votes and acknowledgements mean nothing here.
    fn epoch_matches(
        &self,
        consensus: &VsrConsensus<B>,
        epoch: u64,
        sender: u8,
        command: Command,
    ) -> bool {
        let local = consensus.configuration_epoch();
        if epoch == local {
            return true;
        }
        let group = consensus.group();
        self.metrics.record_frame_drop(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::EPOCH_MISMATCH,
        );
        tracing::debug!(
            shard = self.id,
            group,
            sender,
            epoch,
            local,
            ?command,
            "Dropped a {command:?} of group {group:#x} from node {sender} at configuration epoch {epoch}, the group is at epoch {local} here."
        );
        false
    }

    /// The consensus of `group` on this shard.
    pub(crate) fn group_consensus(&self, group: u64) -> Option<&VsrConsensus<B>> {
        match self.plane.metadata().consensus.as_ref() {
            Some(consensus) if consensus.group() == group => Some(consensus),
            _ => self
                .plane
                .partitions()
                .get_by_ns(&IggyNamespace::from_raw(group))
                .map(IggyPartition::consensus),
        }
    }

    fn bound_or_dropped(&self, bound: bool, message: &MessageBag, link_node: u8) -> bool {
        if !bound {
            self.metrics.record_frame_drop(
                frame_drop_variant::CONSENSUS,
                frame_drop_reason::SENDER_UNBOUND,
            );
            let command = message.command();
            tracing::debug!(
                shard = self.id,
                link_node,
                ?command,
                "Dropped a {command:?} frame that does not match the role node {link_node} holds in its group."
            );
        }
        bound
    }
}

/// Whether a learner may send `message`: a pull of state, repair or the view.
const fn is_learner_pull(message: &MessageBag) -> bool {
    matches!(
        message,
        MessageBag::RequestStateTransfer(_)
            | MessageBag::RequestStateChunk(_)
            | MessageBag::RequestPrepares(_)
            | MessageBag::RequestStartView(_)
    )
}

#[cfg(test)]
mod tests;
