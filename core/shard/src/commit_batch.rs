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

//! Batched `Commit` and `CommitReply` frames.
//!
//! A shard does not send a `Commit` or a `CommitReply` when a group asks for
//! it. It queues an entry in an outbox, one queue per peer node. Each flush
//! sends each peer node all of its entries, in as few frames as the bus frame
//! cap allows.

use bytemuck::Pod;
use consensus::{Consensus, Pipeline, PipelineEntry, VsrAction, VsrConsensus};
use iggy_binary_protocol::{
    COMMIT_BATCH_FRAME_MAX, Command, CommitEntry, CommitHeader, CommitReplyEntry,
    CommitReplyHeader, ConsensusHeader, HEADER_SIZE, batch_entries, batch_frame_size,
};
use message_bus::MessageBus;
use server_common::Message;
use std::cell::RefCell;
use std::collections::BTreeMap;

/// A `Commit` entry and the member index of its target in the group,
/// `u8::MAX` for a learner.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueuedCommit {
    pub entry: CommitEntry,
    pub member: u8,
}

/// Entries that wait for the next batch, one queue per peer node.
#[derive(Debug)]
pub(crate) struct PeerOutbox<T> {
    queued: RefCell<Option<QueuedBatches<T>>>,
}

/// The queues of one flush, and the cluster and the node that send them.
#[derive(Debug)]
pub(crate) struct QueuedBatches<T> {
    pub cluster: u128,
    pub sender: u8,
    pub peers: BTreeMap<u8, Vec<T>>,
}

impl<T> Default for PeerOutbox<T> {
    fn default() -> Self {
        Self {
            queued: RefCell::new(None),
        }
    }
}

impl<T> PeerOutbox<T> {
    /// Queue `item` for node `peer`. All entries of one shard come from the
    /// same cluster and the same node.
    pub(crate) fn push(&self, cluster: u128, sender: u8, peer: u8, item: T) {
        self.queued
            .borrow_mut()
            .get_or_insert_with(|| QueuedBatches {
                cluster,
                sender,
                peers: BTreeMap::new(),
            })
            .peers
            .entry(peer)
            .or_default()
            .push(item);
    }

    /// Take every queue and leave the outbox empty.
    pub(crate) fn take(&self) -> Option<QueuedBatches<T>> {
        self.queued.borrow_mut().take()
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.queued.borrow().is_none()
    }
}

pub(crate) type CommitOutbox = PeerOutbox<QueuedCommit>;
pub(crate) type ReplyOutbox = PeerOutbox<CommitReplyEntry>;

/// Move every `SendCommit` of `actions` into `outbox`. A heartbeat goes to
/// every other member of the group.
pub(crate) fn queue_commits<B, P>(
    outbox: &CommitOutbox,
    consensus: &VsrConsensus<B, P>,
    actions: &mut Vec<VsrAction>,
) where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    actions.retain(|action| {
        let VsrAction::SendCommit {
            view,
            commit,
            group,
            timestamp_monotonic,
            heartbeat_state,
            target,
        } = *action
        else {
            return true;
        };
        let entry = CommitEntry::new(
            group,
            consensus.partition_incarnation(),
            view,
            commit,
            timestamp_monotonic,
            heartbeat_state,
            consensus.replica(),
            consensus.configuration_epoch(),
        );
        let members = consensus.replica_count();
        for member in (0..members).filter(|member| target.is_none_or(|target| target == *member)) {
            if member == consensus.replica() {
                continue;
            }
            if let Some(peer) = consensus.members().node(member) {
                outbox.push(
                    consensus.cluster(),
                    consensus.node_id(),
                    peer,
                    QueuedCommit { entry, member },
                );
            }
        }
        // A learner follows the commit point from the heartbeat. It holds no
        // member index, so its send records no member reachability.
        if target.is_none() {
            for learner in consensus.learners().learners() {
                outbox.push(
                    consensus.cluster(),
                    consensus.node_id(),
                    learner.node,
                    QueuedCommit {
                        entry,
                        member: u8::MAX,
                    },
                );
            }
        }
        false
    });
}

/// Queue for each learner of `consensus` the `Commit` they are owed. A
/// learner holds no member index, so its send records no member reachability.
pub(crate) fn queue_learner_commit<B, P>(outbox: &CommitOutbox, consensus: &VsrConsensus<B, P>)
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let Some(entry) = consensus.take_learner_commit() else {
        return;
    };
    for learner in consensus.learners().learners() {
        outbox.push(
            consensus.cluster(),
            consensus.node_id(),
            learner.node,
            QueuedCommit {
                entry,
                member: u8::MAX,
            },
        );
    }
}

/// Queue the reply if the backup still belongs to the view that accepted the heartbeat.
pub(crate) fn queue_commit_reply<B, P>(
    outbox: &ReplyOutbox,
    consensus: &VsrConsensus<B, P>,
    action: &VsrAction,
    flags: u8,
) where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let VsrAction::SendCommitReply {
        view,
        group,
        timestamp_monotonic,
        target,
        configuration_epoch,
        partition_incarnation,
    } = *action
    else {
        return;
    };
    if consensus.is_learner()
        || !consensus.is_normal()
        || consensus.is_primary()
        || group != consensus.group()
        || view != consensus.view()
        || configuration_epoch != consensus.configuration_epoch()
        || partition_incarnation != consensus.partition_incarnation()
    {
        return;
    }
    debug_assert!(
        !consensus.needs_superblock_persist(),
        "durable-before-send violated: queueing CommitReply for namespace {} \
         while the superblock is behind the in-memory view {}",
        consensus.group(),
        consensus.view(),
    );
    let Some(peer) = consensus.members().node(target) else {
        return;
    };
    let mut reply = commit_reply_entry(consensus, group, view, timestamp_monotonic);
    reply.flags |= flags;
    outbox.push(consensus.cluster(), consensus.node_id(), peer, reply);
}

/// The reply `consensus` sends for a commit of `group` in `view`, flagged
/// with the fences a primary needs to count its acknowledgers.
#[must_use]
pub(crate) fn commit_reply_entry<B, P>(
    consensus: &VsrConsensus<B, P>,
    group: u64,
    view: u32,
    timestamp_monotonic: u64,
) -> CommitReplyEntry
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let mut reply = CommitReplyEntry::new(
        group,
        consensus.partition_incarnation(),
        view,
        timestamp_monotonic,
        consensus.replica(),
        consensus.configuration_epoch(),
    );
    if consensus.is_storage_recovering() {
        reply.flags |= CommitReplyEntry::STORAGE_RECOVERING;
    }
    if consensus.acks_fenced() {
        reply.flags |= CommitReplyEntry::ACKS_FENCED;
    }
    reply
}

/// Most entries of type `E` in one frame under a bus frame cap of
/// `bus_max_message_size` bytes. Never zero, so a queue split always moves
/// forward; config validation makes the cap hold at least one entry.
#[must_use]
pub(crate) fn entries_per_frame<E>(bus_max_message_size: usize) -> usize {
    let body_max = bus_max_message_size
        .min(COMMIT_BATCH_FRAME_MAX)
        .saturating_sub(HEADER_SIZE);
    (body_max / size_of::<E>()).max(1)
}

/// A `Commit` frame that holds `entries`. `None` when the entries do not fit
/// in one frame.
#[must_use]
pub fn encode_commit_batch(
    cluster: u128,
    sender: u8,
    entries: &[CommitEntry],
) -> Option<Message<CommitHeader>> {
    let (message, size, checksum_body, entry_count) = encode_body::<CommitHeader, _>(entries)?;
    Some(message.transmute_header(|_, header: &mut CommitHeader| {
        header.command = Command::Commit;
        header.cluster = cluster;
        header.replica = sender;
        header.size = size;
        header.entry_count = entry_count;
        header.checksum_body = checksum_body;
        header.seal();
    }))
}

/// A `CommitReply` frame that holds `entries`. `None` when the entries do not
/// fit in one frame.
#[must_use]
pub fn encode_commit_reply_batch(
    cluster: u128,
    sender: u8,
    entries: &[CommitReplyEntry],
) -> Option<Message<CommitReplyHeader>> {
    let (message, size, checksum_body, entry_count) = encode_body::<CommitReplyHeader, _>(entries)?;
    Some(
        message.transmute_header(|_, header: &mut CommitReplyHeader| {
            header.command = Command::CommitReply;
            header.cluster = cluster;
            header.replica = sender;
            header.size = size;
            header.entry_count = entry_count;
            header.checksum_body = checksum_body;
            header.seal();
        }),
    )
}

/// The entries of a batch frame, or `None` when its body does not match its
/// checksum. A receiver then drops the whole frame.
#[must_use]
pub fn verified_entries<H, E>(message: &Message<H>, checksum_body: u128) -> Option<Vec<E>>
where
    H: ConsensusHeader,
    E: Pod,
{
    let body = message
        .as_slice()
        .get(HEADER_SIZE..message.header().size() as usize)?;
    if body_checksum(body) != checksum_body {
        return None;
    }
    Some(batch_entries(body).collect())
}

pub(crate) fn retain_entries<H: ConsensusHeader, E: Pod>(
    message: Message<H>,
    checksum_body: u128,
    keep: impl FnMut(&E) -> bool,
    encode: impl FnOnce(&[E]) -> Option<Message<H>>,
) -> Option<Message<H>> {
    let mut entries = verified_entries(&message, checksum_body)?;
    let original_len = entries.len();
    entries.retain(keep);
    if entries.len() == original_len {
        Some(message)
    } else {
        encode(&entries)
    }
}

fn encode_body<H, E>(entries: &[E]) -> Option<(Message<H>, u32, u128, u32)>
where
    H: ConsensusHeader,
    E: Pod,
{
    if entries.is_empty() {
        return None;
    }
    let size = batch_frame_size::<E>(entries.len())?;
    let entry_count = u32::try_from(entries.len()).ok()?;
    let mut message = Message::<H>::new(size as usize);
    // Body first: `transmute_header` writes only the header bytes.
    let body = &mut message.as_mut_slice()[HEADER_SIZE..size as usize];
    body.copy_from_slice(bytemuck::cast_slice(entries));
    let checksum_body = body_checksum(body);
    Some((message, size, checksum_body, entry_count))
}

fn body_checksum(body: &[u8]) -> u128 {
    u128::from(iggy_common::calculate_checksum(body))
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]
mod tests {
    use super::*;
    use consensus::LocalPipeline;
    use iggy_binary_protocol::{COMMIT_BATCH_ENTRIES_MAX, HeartbeatState};
    use message_bus::IggyMessageBus;
    use server_common::MessageBag;

    fn entry(group: u64) -> CommitEntry {
        CommitEntry::new(group, 1, 2, 3, 4, HeartbeatState::Busy, 1, 0)
    }

    #[test]
    fn given_commit_entries_when_encoded_should_decode_through_message_bag() {
        let entries = [entry(7), entry(8)];
        let message = encode_commit_batch(5, 2, &entries).unwrap();
        let bag = MessageBag::try_from(message.into_generic()).unwrap();
        let MessageBag::Commit(message) = bag else {
            panic!("not a Commit");
        };
        assert_eq!(message.header().replica, 2);
        assert_eq!(message.header().entry_count, 2);
        let checksum_body = message.header().checksum_body;
        let decoded: Vec<CommitEntry> = verified_entries(&message, checksum_body).unwrap();
        assert_eq!(decoded, entries);
    }

    #[test]
    fn given_a_replica_in_storage_recovery_when_queuing_a_reply_should_flag_it() {
        for (recovering, leaving) in [(false, false), (true, false), (false, true), (true, true)] {
            let consensus =
                VsrConsensus::new(1, 1, 3, 7, IggyMessageBus::new(0), LocalPipeline::new());
            consensus.init();
            if recovering {
                consensus.begin_storage_recovery();
            }
            let outbox = ReplyOutbox::default();
            let flags = if leaving {
                CommitReplyEntry::LEAVING
            } else {
                0
            };
            let heartbeat = CommitEntry::new(7, 0, 0, 0, 4, HeartbeatState::Busy, 0, 0);
            let reply = consensus
                .handle_commit(&heartbeat)
                .reply(&heartbeat)
                .unwrap();
            queue_commit_reply(&outbox, &consensus, &reply, flags);

            let queued = outbox.take().expect("the reply is queued");
            let replies: Vec<_> = queued.peers.into_values().flatten().collect();
            assert_eq!(replies.len(), 1);
            assert_eq!(replies[0].storage_recovering(), recovering);
            assert_eq!(replies[0].flags & CommitReplyEntry::LEAVING != 0, leaving);
        }
    }

    #[test]
    fn given_a_deferred_heartbeat_when_the_partition_is_replaced_should_drop_its_reply() {
        let consensus = VsrConsensus::new(1, 1, 3, 7, IggyMessageBus::new(0), LocalPipeline::new());
        consensus.init();
        consensus.set_partition_incarnation(1);
        let heartbeat = CommitEntry::new(7, 1, 0, 0, 4, HeartbeatState::Busy, 0, 0);
        let reply = consensus
            .handle_commit(&heartbeat)
            .reply(&heartbeat)
            .unwrap();
        consensus.set_partition_incarnation(2);
        let outbox = ReplyOutbox::default();
        queue_commit_reply(&outbox, &consensus, &reply, 0);
        assert!(outbox.is_empty());
    }

    #[test]
    fn given_a_recovering_replica_when_building_a_direct_reply_should_flag_it() {
        let consensus = VsrConsensus::new(1, 1, 3, 7, IggyMessageBus::new(0), LocalPipeline::new());
        consensus.begin_storage_recovery();

        let reply = commit_reply_entry(&consensus, 7, 0, 5);

        assert!(reply.storage_recovering());
        assert_eq!(reply.flags & CommitReplyEntry::ACKS_FENCED, 0);
    }

    #[test]
    fn given_no_entries_or_too_many_when_encoding_should_refuse() {
        assert!(encode_commit_batch(1, 0, &[]).is_none());
        let too_many = vec![entry(1); COMMIT_BATCH_ENTRIES_MAX + 1];
        assert!(encode_commit_batch(1, 0, &too_many).is_none());
    }
}
