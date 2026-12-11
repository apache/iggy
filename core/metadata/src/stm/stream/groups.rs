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

use crate::change_log::AppliedChange;
use crate::stm::ApplyContext;
use crate::stm::consumer_group::{
    ConsumerGroupOwnershipTransition, RefreshConsumerGroupSessionRequest,
    RemoveConsumerGroupMembersRequest,
};
use crate::stm::stream::{Streams, StreamsCommand};
use iggy_binary_protocol::WireIdentifier;
use iggy_common::IggyTimestamp;
use server_common::sharding::IggyNamespace;

impl Streams {
    /// Whether any consumer group has a pending cooperative revocation. O(1):
    /// reads the open-transition index maintained after each membership
    /// commit. The consensus tick polls this every 10ms to wake the reconciler
    /// promptly when a source drains a revoked partition, so it must not walk.
    #[must_use]
    pub fn has_pending_revocations(&self) -> bool {
        self.inner
            .read(|inner| !inner.pending_revocations.is_empty())
    }

    /// The topic's current partition ids, or `None` if the stream or topic
    /// does not resolve. The server's `resolve_partition_namespace` checks
    /// only for `None`, to tell a missing partition from a missing topic.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses a partition id at or above `MAX_PARTITIONS`, which fits `u32`"
    )]
    pub fn topic_partition_ids(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<Vec<u32>> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            Some(topic.partitions.iter().map(|p| p.id as u32).collect())
        })
    }

    /// The partitions of one topic that the metadata op `created_op` created
    /// and that `node` stores. Empty when the stream or topic does not
    /// resolve.
    #[must_use]
    pub fn partitions_created_at(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        created_op: u64,
        node: u8,
    ) -> Vec<IggyNamespace> {
        self.inner
            .read(|inner| {
                let stream_id = inner.resolve_stream_id(stream_id)?;
                let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
                let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
                Some(
                    topic
                        .partitions
                        .iter()
                        .filter(|partition| {
                            partition.created_op == created_op
                                && partition
                                    .members
                                    .is_none_or(|members| members.member(node).is_some())
                        })
                        .map(|partition| IggyNamespace::new(stream_id, topic_id, partition.id))
                        .collect(),
                )
            })
            .unwrap_or_default()
    }

    /// Every pending revocation, blocked or not.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn consumer_group_pending_revocations(&self) -> Vec<ConsumerGroupOwnershipTransition> {
        self.inner
            .read(|inner| inner.pending_revocations.values().copied().collect())
    }

    /// The pending revocation of `group_id` on the partition `namespace` names.
    #[must_use]
    pub fn consumer_group_pending_revocation(
        &self,
        namespace: IggyNamespace,
        group_id: u64,
    ) -> Option<ConsumerGroupOwnershipTransition> {
        self.inner.read(|inner| {
            inner
                .pending_revocations
                .get(&(
                    namespace.stream_id(),
                    namespace.topic_id(),
                    group_id,
                    namespace.partition_id(),
                ))
                .copied()
        })
    }

    /// Pending transitions that no lifecycle intent blocks, read under one
    /// guard. A gate read after the copy can miss an intent that finished in
    /// between and pass a decision that the finished intent made obsolete.
    #[must_use]
    pub fn consumer_group_unblocked_revocations(&self) -> Vec<ConsumerGroupOwnershipTransition> {
        self.inner.read(|inner| {
            inner
                .pending_revocations
                .values()
                .filter(|transition| {
                    !inner.lifecycle_blocks_consumer(
                        transition.stream_id as usize,
                        transition.topic_id as usize,
                        Some(transition.installation.group_id),
                    )
                })
                .copied()
                .collect()
        })
    }

    /// The group's id (the consumer-group offset key) if `client_id` currently
    /// owns `partition_id` in it -- the poll/commit fence. `None` for a stale
    /// client whose partition was reassigned, prompting a re-sync.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses a partition id at or above `MAX_PARTITIONS`, which fits `u32`"
    )]
    pub fn consumer_group_fence(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        group_id: &WireIdentifier,
        client_id: u128,
        partition_id: u32,
        require_pollable: bool,
    ) -> Option<u64> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            let group = topic
                .consumer_groups
                .get(&topic.resolve_group_id(group_id)?)?;
            let (_, member) = group
                .members
                .iter()
                .find(|(_, m)| m.client_id == client_id)?;
            // Poll fence (`require_pollable`) rejects a pending-revoked partition
            // so the source stops polling it (re-sync drops it from its set);
            // commit fence keeps the full owned set so the source can still
            // commit it and drain the handoff.
            let owns = if require_pollable {
                member.is_pollable(partition_id as usize)
            } else {
                member.partitions.iter().any(|&p| p as u32 == partition_id)
            };
            owns.then_some(group.id)
        })
    }

    /// The group's monotonic id (the consumer-group offset key) regardless of
    /// membership. `None` if the stream/topic/group no longer resolves, so a
    /// consumer-offset read of a deleted group reports "no offset" and a write
    /// rewrite can substitute the numeric id the partition plane keys under.
    #[must_use]
    pub fn resolve_consumer_group_id(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        group_id: &WireIdentifier,
    ) -> Option<u64> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            topic.resolve_group_id(group_id)
        })
    }

    /// `(stream_id, topic_id, group_id)` of every group the client belongs to,
    /// for `get_me` membership reporting.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "stream and topic ids stay below `MAX_STREAMS` and `MAX_TOPICS`, and a group id \
                  passes `u32::MAX` only after about 4 billion creates on one topic, which \
                  `Topic::next_consumer_group_id` calls unreachable in practice"
    )]
    pub fn consumer_group_memberships(&self, client_id: u128) -> Vec<(u32, u32, u32)> {
        self.inner.read(|inner| {
            let mut out = Vec::new();
            for (stream_id, stream) in &inner.items {
                for (topic_id, topic) in &stream.topics {
                    for group in topic.consumer_groups.values() {
                        if group.members.iter().any(|(_, m)| m.client_id == client_id) {
                            out.push((stream_id as u32, topic_id as u32, group.id as u32));
                        }
                    }
                }
            }
            out
        })
    }

    /// The persisted session fence survives client-table eviction and replica restart.
    #[must_use]
    pub fn consumer_group_session(&self, client_id: u128) -> Option<u64> {
        self.inner.read(|inner| {
            inner
                .consumer_group_members
                .get(&client_id)?
                .iter()
                .filter_map(|&(stream_id, topic_id, group_id, member_id)| {
                    inner
                        .items
                        .get(stream_id)?
                        .topics
                        .get(topic_id)?
                        .consumer_groups
                        .get(&group_id)?
                        .members
                        .get(member_id)?
                        .session
                })
                .max()
        })
    }

    /// Apply the session fence from a committed Register, including on replay.
    pub fn refresh_consumer_group_session(
        &self,
        client_id: u128,
        session: u64,
        metadata_op: u64,
        timestamp: IggyTimestamp,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        if session == 0
            || !self
                .inner
                .read(|inner| inner.consumer_group_members.contains_key(&client_id))
        {
            return Vec::new();
        }
        let cmd = StreamsCommand::RefreshConsumerGroupSession(
            RefreshConsumerGroupSessionRequest {
                client_id,
                session,
                actor_user_id,
            },
            timestamp,
            ApplyContext {
                metadata_op,
                ..ApplyContext::default()
            },
        );
        if let Err(error) = self.inner.try_apply(cmd) {
            tracing::error!(target: "metadata::stm::stream", client_id, %error, "consumer session refresh dispatched to reader-only Streams STM");
            return Vec::new();
        }
        self.last_changes()
    }

    /// Drop a disconnected client from every consumer group it joined and
    /// rebalance. Applied through the left-right writer as a deterministic
    /// side-effect of the `Logout` commit on each replica (not a separate
    /// replicated op). A no-op on the reader-mode peers, where commits aren't
    /// applied. Returns the removals' change records.
    pub fn remove_consumer_group_member(
        &self,
        client_id: u128,
        timestamp: IggyTimestamp,
        metadata_op: u64,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        self.remove_consumer_group_members(&[client_id], timestamp, metadata_op, actor_user_id)
    }

    /// Remove `client_ids` in order, as [`Self::remove_consumer_group_member`]
    /// would, with one publish. The removals of one op decide owners at the
    /// same generation, so a reader that installed an owner between two of
    /// them could never install the final one. The records come back in
    /// canonical order, whatever the order of `client_ids`.
    pub fn remove_consumer_group_members(
        &self,
        client_ids: &[u128],
        timestamp: IggyTimestamp,
        metadata_op: u64,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        if client_ids.is_empty() {
            return Vec::new();
        }
        let command = StreamsCommand::RemoveConsumerGroupMembers(
            RemoveConsumerGroupMembersRequest {
                client_ids: client_ids.to_vec(),
                actor_user_id,
            },
            timestamp,
            ApplyContext {
                metadata_op,
                ..ApplyContext::default()
            },
        );
        if let Err(error) = self.inner.try_apply(command) {
            tracing::error!(
                target: "metadata::stm::stream",
                ?client_ids,
                %error,
                "remove_consumer_group_members dispatched to reader-only Streams STM"
            );
            return Vec::new();
        }
        self.last_changes()
    }

    /// Total consumer-group count across all topics (for stats).
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn consumer_group_count(&self) -> usize {
        self.inner
            .read(|inner| inner.catalog_counts.consumer_groups)
    }
}
