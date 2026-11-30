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
use crate::{IggyShard, RestorableMetadataStm, ShardsTable};
use consensus::{
    GroupRole, MetadataHandle, PartitionsHandle, ReplicaSet, VsrConsensus, configuration_installs,
};
use iggy_binary_protocol::{CommitEntry, CommitReplyEntry, PrepareHeader, PrepareProgressHeader};
use iggy_binary_protocol::{PrimaryRebalanceKind, SegmentDeleteKind};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::IggyPartition;
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use server_common::{Message, MessageBag};

/// The node a frame's replica link authenticated, and when the frame was queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameOrigin {
    pub link_node: u8,
    /// [`consensus::configuration_installs`] when the router queued it.
    pub queued_at: u64,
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
    #[allow(clippy::future_not_send)]
    pub(crate) async fn on_replica_frame(&self, message: MessageBag, origin: FrameOrigin) {
        let Some(delivery) = self.bind_replica_frame(&message, origin) else {
            return;
        };
        let Some(message) = self.without_stale_commit_entries(message, origin.queued_at) else {
            return;
        };
        match delivery {
            // Only the metadata group has learners.
            Delivery::LearnerPull => {
                self.on_metadata_learner_pull(message, origin.link_node)
                    .await;
            }
            // The binding checked the member index the frame names.
            Delivery::Group => self.dispatch_message(message, None).await,
            Delivery::RefusedProbe { members, view } => {
                if let MessageBag::PrepareProgress(probe) = message {
                    self.answer_storage_view_unmounted(probe.header(), members, view)
                        .await;
                }
            }
        }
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
    /// only pull. Frames that name a node id must name the link's node.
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
            if let MessageBag::PrepareProgress(probe) = message
                && probe.header().kind == PrepareProgressHeader::RECOVERY_PROBE
            {
                let (members, view) = self.refused_copy_members(probe.header())?;
                let bound = members.member(link_node) == Some(probe.header().replica);
                return self
                    .bound_or_dropped(bound, message, link_node)
                    .then_some(Delivery::RefusedProbe { members, view });
            }
            return Some(Delivery::Group);
        };
        if self.installed_after(Some(consensus), group, origin.queued_at, link_node) {
            return None;
        }
        let delivery = match consensus.role_of(link_node) {
            Some(GroupRole::Voter { member }) => {
                let bound = match message {
                    MessageBag::Prepare(prepare) => {
                        member == consensus.primary_index(prepare.header().view)
                    }
                    // A repaired prepare names its creator, not its sender, so
                    // any voter may serve it under its original identity.
                    message => message
                        .sender_member()
                        .is_none_or(|claimed| claimed == member),
                };
                bound.then_some(Delivery::Group)
            }
            Some(GroupRole::Learner { .. }) => {
                is_learner_pull(message).then_some(Delivery::LearnerPull)
            }
            None => None,
        };
        if !self.bound_or_dropped(delivery.is_some(), message, link_node) {
            return None;
        }
        if delivery == Some(Delivery::Group)
            && let Some(replica) = message.partition_source_replica()
            && !self.member_is_known(
                consensus.replica_count(),
                replica,
                "partition consensus frame",
            )
        {
            return None;
        }
        delivery
    }

    fn control_frame_is_bound(&self, message: &MessageBag, origin: FrameOrigin) -> Option<bool> {
        let link_node = origin.link_node;
        let control = match message {
            MessageBag::Commit(batch) => {
                return Some(self.bound_or_dropped(
                    batch.header().replica == link_node,
                    message,
                    link_node,
                ));
            }
            MessageBag::CommitReply(batch) => {
                return Some(self.bound_or_dropped(
                    batch.header().replica == link_node,
                    message,
                    link_node,
                ));
            }
            MessageBag::PrimaryRebalance(frame) => Some((
                frame.header().replica,
                frame.header().kind == PrimaryRebalanceKind::MetadataReply,
            )),
            MessageBag::SegmentDelete(frame) => Some((
                frame.header().replica,
                frame.header().kind == SegmentDeleteKind::Query,
            )),
            MessageBag::ForwardRegister(frame) => Some((frame.header().replica, true)),
            MessageBag::ForwardLogout(frame) => Some((frame.header().replica, true)),
            MessageBag::ForwardRegisterResult(frame) => Some((frame.header().replica, false)),
            MessageBag::ForwardLogoutResult(frame) => Some((frame.header().replica, false)),
            MessageBag::ForwardCompletion(frame) => Some((frame.header().replica, false)),
            MessageBag::ConsumerSessionHeartbeat(frame) => {
                if self.installed_after(
                    self.plane.metadata().consensus.as_ref(),
                    METADATA_GROUP,
                    origin.queued_at,
                    link_node,
                ) {
                    return Some(false);
                }
                let bound = self
                    .plane
                    .metadata()
                    .consensus
                    .as_ref()
                    .is_some_and(|consensus| {
                        consensus.members().member(link_node) == Some(frame.header().replica)
                    });
                return Some(self.bound_or_dropped(bound, message, link_node));
            }
            MessageBag::Request(_) => return Some(true),
            _ => None,
        };
        if let Some((sender, learner_allowed)) = control {
            if self.installed_after(
                self.plane.metadata().consensus.as_ref(),
                METADATA_GROUP,
                origin.queued_at,
                link_node,
            ) {
                return Some(false);
            }
            let role = self
                .plane
                .metadata()
                .consensus
                .as_ref()
                .and_then(|consensus| consensus.role_of(link_node));
            let allowed = matches!(role, Some(GroupRole::Voter { .. }))
                || (learner_allowed && matches!(role, Some(GroupRole::Learner { .. })));
            return Some(self.bound_or_dropped(sender == link_node && allowed, message, link_node));
        }
        None
    }

    /// `message` without the batch entries of groups that installed a
    /// configuration after it was queued, `None` when none is left.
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
    /// node holds in the entry's group.
    pub(crate) fn batch_entry_is_bound(&self, group: u64, sender: u8, member: u8) -> bool {
        // The handler of a group this shard does not hold drops it.
        let Some(consensus) = self.group_consensus(group) else {
            return true;
        };
        if consensus.members().member(sender) == Some(member) {
            return true;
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
