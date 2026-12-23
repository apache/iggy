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

//! Consumer groups, co-located inside the topic node of the Streams STM.
//!
//! Groups belong to a topic, so they live on [`crate::stm::stream::Topic`]:
//! deleting a stream/topic drops its groups for free (the topic's collections
//! are dropped with it), and group operations are applied by the Streams STM.
//!
//! Group ids are **monotonic per topic and never reused** (`next_consumer_group_id`).
//! The consumer-group offset (on the partition plane) is keyed by group id, so a
//! never-reused id guarantees a new group can never inherit a deleted group's
//! offset -- making a metadata->offset purge unnecessary for correctness.

use crate::change_log::{
    AppliedChange, change_actor, installed_partition_changes, sort_member_records,
};
use crate::stm::StateHandler;
use crate::stm::id_slab::IdSlab;
use crate::stm::lifecycle::LifecycleAction;
use crate::stm::result::{
    ApplyReply, CreateConsumerGroupResult, DeleteConsumerGroupResult, JoinConsumerGroupResult,
    LeaveConsumerGroupResult,
};
use crate::stm::stream::{Partition, PartitionChangeKind, StreamsInner};
use bytes::Bytes;

use bytes::{BufMut, BytesMut};
use iggy_binary_protocol::codec::{WireDecode, WireEncode, read_u32_le, read_u64_le, read_u128_le};
use iggy_binary_protocol::primitives::metadata_changes::{
    WireConsumerGroupCreatedBody, WireConsumerGroupDeletedBody, WireMemberJoinedBody,
    WireMemberLeftBody, WireMemberLeftReason, WireMetadataChange, WirePartitionHandedOverBody,
};
use iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest as WireCreateConsumerGroupRequest, DeleteConsumerGroupRequest,
};
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_binary_protocol::requests::partitions::retire_consumer_group_owners::CONSUMER_GROUP_OWNERS_MAX;
use iggy_binary_protocol::responses::consumer_groups::consumer_group_response::ConsumerGroupResponse;
use iggy_binary_protocol::responses::consumer_groups::get_consumer_group::ConsumerGroupDetailsResponse;
use iggy_binary_protocol::{WireIdentifier, WireName};
use iggy_common::IggyTimestamp;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;

/// A desired owner remains inactive until its exact partition installation is durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingOwnership {
    /// The owner to install. An unassigned owner leaves the partition without
    /// one.
    pub owner: ConsumerGroupOwner,
    /// The metadata op that chose this owner. The installation names it.
    pub metadata_op: u64,
    /// When the first handoff of the partition started, in microseconds. A
    /// new target keeps it, so the drain deadline does not move.
    pub created_at: u64,
    /// Whether the handoff skips the drain of the installed owner, which has
    /// no reads left to commit.
    pub skip_drain: bool,
}

/// The owner of one partition within a consumer group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroupAssignment {
    /// The partition incarnation, its `Partition::created_revision`. A new
    /// incarnation clears the owner and the pending handoff.
    pub incarnation: u64,
    /// The installed owner. `None` before the first installation, or after
    /// the installation of an unassigned owner.
    pub owner: Option<ConsumerGroupOwner>,
    /// The handoff that waits for its installation on the partition.
    pub pending: Option<PendingOwnership>,
}

/// A pending handoff of one partition, with what the partition needs to
/// install it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumerGroupOwnershipTransition {
    /// Stream of the partition.
    pub stream_id: u32,
    /// Topic of the partition.
    pub topic_id: u32,
    /// The partition.
    pub partition_id: u32,
    /// The owner installation to make durable on the partition.
    pub installation: InstallConsumerGroupOwnerRequest,
    /// See [`PendingOwnership::created_at`].
    pub created_at: u64,
    /// See [`PendingOwnership::skip_drain`].
    pub skip_drain: bool,
}

/// A member of a consumer group: one client session and the partitions it
/// owns.
#[derive(Debug, Clone)]
pub struct ConsumerGroupMember {
    pub(crate) id: usize,
    pub(crate) client_id: u128,
    /// Retained independently of client-table capacity eviction.
    pub session: Option<u64>,
    pub(crate) partitions: Vec<usize>,
    /// Derived from the authoritative assignments. Polls stop while offsets drain.
    pub pending_revocations: Vec<usize>,
}

impl ConsumerGroupMember {
    /// A member for `client_id` with no session and no partitions.
    #[must_use]
    pub const fn new(id: usize, client_id: u128) -> Self {
        Self {
            id,
            client_id,
            session: None,
            partitions: Vec::new(),
            pending_revocations: Vec::new(),
        }
    }

    /// Partitions this member should poll: owned minus those pending handoff
    /// (the source stops polling a revoked partition so its consumer can drain
    /// + commit, but it still owns it for the commit fence until completion).
    #[must_use]
    pub fn pollable_partitions(&self) -> Vec<usize> {
        self.partitions
            .iter()
            .copied()
            .filter(|partition_id| !self.pending_revocations.contains(partition_id))
            .collect()
    }

    /// Whether this member may poll `partition_id`: owned and not pending
    /// handoff. Alloc-free -- the poll fence hits this once per poll under the
    /// metadata read lock, so it avoids the `HashSet` + `Vec` that
    /// `pollable_partitions` builds. `pending_revocations` is tiny (bounded by
    /// the member's partition count), so the linear scan beats a set.
    #[must_use]
    pub fn is_pollable(&self, partition_id: usize) -> bool {
        self.partitions.contains(&partition_id) && !self.pending_revocations.contains(&partition_id)
    }
}

/// A consumer group of a topic: its members and the owner of each partition.
#[derive(Debug, Clone)]
pub struct ConsumerGroup {
    /// Monotonic id, unique per topic and never reused. Doubles as the
    /// consumer-group offset key on the partition plane.
    pub id: u64,
    /// Bumped on every `rebalance_members`. The client caches the generation it
    /// synced at; the coordinator fences stale polls and the heartbeat re-syncs
    /// when it advances. Owner generations are metadata ops, not this counter.
    pub generation: u64,
    /// Group name, unique within its topic.
    pub name: Arc<str>,
    /// The members by member id.
    pub members: IdSlab<ConsumerGroupMember>,
    /// The owner of each partition, by partition id.
    pub assignments: BTreeMap<usize, ConsumerGroupAssignment>,
}

impl ConsumerGroup {
    /// A group with no members and no assignments.
    #[must_use]
    pub const fn new(id: u64, name: Arc<str>) -> Self {
        Self {
            id,
            generation: 0,
            name,
            members: IdSlab::new(),
            assignments: BTreeMap::new(),
        }
    }

    /// Metadata chooses successors; only a durable partition installation activates them.
    pub fn rebalance_members(&mut self, partitions: &[Partition], metadata_op: u64, now: u64) {
        self.generation += 1;
        // Without members every new row stays ownerless, so a group with no
        // rows keeps none until its first join. A group with rows keeps one
        // per partition: snapshot validation rejects partial coverage.
        if self.members.is_empty() && self.assignments.is_empty() {
            return;
        }
        let members: Vec<(u128, u64)> = self
            .members
            .iter()
            .filter_map(|(_, member)| {
                member
                    .session
                    .filter(|session| *session != 0)
                    .map(|session| (member.client_id, session))
            })
            .collect();
        let partition_ids: std::collections::BTreeSet<usize> =
            partitions.iter().map(|partition| partition.id).collect();
        self.assignments
            .retain(|partition_id, _| partition_ids.contains(partition_id));
        let desired_members = self.balanced_member_indices(partitions, &members);
        for (index, partition) in partitions.iter().enumerate() {
            let incarnation = partition.created_revision;
            let (client_id, session) =
                desired_members[index].map_or((0, 0), |index| members[index]);
            let desired = ConsumerGroupOwner {
                client_id,
                session,
                generation: metadata_op,
            };
            let assignment =
                self.assignments
                    .entry(partition.id)
                    .or_insert(ConsumerGroupAssignment {
                        incarnation,
                        owner: None,
                        pending: None,
                    });
            if assignment.incarnation != incarnation {
                assignment.incarnation = incarnation;
                assignment.owner = None;
                assignment.pending = None;
            }
            let same_member = |owner: ConsumerGroupOwner| {
                owner.client_id == client_id && owner.session == session
            };
            let owner_left = assignment
                .owner
                .is_none_or(|owner| !members.contains(&(owner.client_id, owner.session)));
            // An installed owner that left and joined again has no reads left
            // to commit, so a handoff back to it keeps the skip of its leave. One
            // that stayed still commits under its generation and drains first.
            let skip_drain = owner_left
                || (assignment.owner.is_some_and(same_member)
                    && assignment.pending.is_some_and(|pending| pending.skip_drain));
            if let Some(pending) = assignment.pending.as_mut() {
                if same_member(pending.owner) {
                    // Only a member owner can still commit, so the drain
                    // wait follows the current membership.
                    pending.skip_drain = skip_drain;
                    continue;
                }
            } else if assignment.owner.is_some_and(same_member)
                || (assignment.owner.is_none() && desired.is_unassigned())
            {
                continue;
            }
            // The installed owner drains the same work for any successor, so a
            // new target keeps the deadline of the first handoff.
            let created_at = assignment.pending.map_or(now, |pending| pending.created_at);
            assignment.pending = Some(PendingOwnership {
                owner: desired,
                metadata_op,
                created_at,
                skip_drain,
            });
        }
        self.rebuild_member_assignments();
    }

    /// Whether `installation` is the handover that `partition_id` waits for.
    #[must_use]
    pub fn revocation_pending(
        &self,
        partition_id: usize,
        installation: &InstallConsumerGroupOwnerRequest,
        partition_op: u64,
    ) -> bool {
        installation.group_id == self.id
            && partition_op != 0
            && self
                .assignments
                .get(&partition_id)
                .is_some_and(|assignment| {
                    assignment.incarnation == installation.incarnation
                        && assignment.pending.is_some_and(|pending| {
                            pending.owner == installation.owner
                                && pending.metadata_op == installation.metadata_op
                        })
                })
    }

    /// Install the pending handoff of `partition_id` that `installation`
    /// names, and move the partition between the members. Returns `false`
    /// and changes nothing when no such handoff is pending.
    pub fn complete_revocation(
        &mut self,
        partition_id: usize,
        installation: &InstallConsumerGroupOwnerRequest,
        partition_op: u64,
    ) -> bool {
        if !self.revocation_pending(partition_id, installation, partition_op) {
            return false;
        }
        let Some(assignment) = self.assignments.get_mut(&partition_id) else {
            return false;
        };
        let Some(handoff) = assignment.pending else {
            return false;
        };
        let previous = assignment.owner;
        assignment.owner = (!handoff.owner.is_unassigned()).then_some(handoff.owner);
        assignment.pending = None;
        self.generation += 1;
        for (_, member) in &mut self.members {
            if previous.is_some_and(|owner| {
                owner.client_id == member.client_id && Some(owner.session) == member.session
            }) {
                member
                    .partitions
                    .retain(|assigned| *assigned != partition_id);
                member
                    .pending_revocations
                    .retain(|pending| *pending != partition_id);
            }
            if handoff.owner.client_id == member.client_id
                && Some(handoff.owner.session) == member.session
            {
                member.partitions.push(partition_id);
                member.partitions.sort_unstable();
            }
        }
        true
    }

    /// Replaces this group's entries in `pending_revocations` with its open transitions.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses stream, topic and partition ids at or above `MAX_STREAMS`, \
                  `MAX_TOPICS` and `MAX_PARTITIONS`, which all fit `u32`"
    )]
    pub(crate) fn index_pending_revocations(
        &self,
        stream_id: usize,
        topic_id: usize,
        pending_revocations: &mut BTreeMap<
            (usize, usize, u64, usize),
            ConsumerGroupOwnershipTransition,
        >,
    ) {
        pending_revocations
            .extract_if(
                (stream_id, topic_id, self.id, 0)..=(stream_id, topic_id, self.id, usize::MAX),
                |_, _| true,
            )
            .for_each(drop);
        for (&partition_id, assignment) in &self.assignments {
            let Some(pending) = assignment.pending else {
                continue;
            };
            let _: Option<ConsumerGroupOwnershipTransition> = pending_revocations.insert(
                (stream_id, topic_id, self.id, partition_id),
                ConsumerGroupOwnershipTransition {
                    stream_id: stream_id as u32,
                    topic_id: topic_id as u32,
                    partition_id: partition_id as u32,
                    installation: InstallConsumerGroupOwnerRequest {
                        incarnation: assignment.incarnation,
                        group_id: self.id,
                        owner: pending.owner,
                        metadata_op: pending.metadata_op,
                    },
                    created_at: pending.created_at,
                    skip_drain: pending.skip_drain,
                },
            );
        }
    }

    fn balanced_member_indices(
        &self,
        partitions: &[Partition],
        members: &[(u128, u64)],
    ) -> Vec<Option<usize>> {
        let mut loads = vec![0usize; members.len()];
        let mut desired_members: Vec<Option<usize>> = partitions
            .iter()
            .map(|partition| {
                let assignment = self.assignments.get(&partition.id)?;
                if assignment.incarnation != partition.created_revision {
                    return None;
                }
                let owner = assignment
                    .pending
                    .map(|pending| pending.owner)
                    .or(assignment.owner)?;
                let index = members
                    .iter()
                    .position(|member| *member == (owner.client_id, owner.session))?;
                loads[index] += 1;
                Some(index)
            })
            .collect();
        if !members.is_empty() {
            let fair_share = partitions.len() / members.len();
            let mut capacities = vec![fair_share; members.len()];
            let mut ranked_members: Vec<usize> = (0..members.len()).collect();
            ranked_members.sort_by_key(|index| std::cmp::Reverse(loads[*index]));
            for index in ranked_members
                .into_iter()
                .take(partitions.len() % members.len())
            {
                capacities[index] += 1;
            }
            for desired in desired_members.iter_mut().rev() {
                if let Some(index) = *desired
                    && loads[index] > capacities[index]
                {
                    loads[index] -= 1;
                    *desired = None;
                }
            }
            for desired in &mut desired_members {
                if desired.is_none()
                    && let Some(index) = loads
                        .iter()
                        .enumerate()
                        .filter(|(index, load)| **load < capacities[*index])
                        .min_by_key(|(_, load)| **load)
                        .map(|(index, _)| index)
                {
                    loads[index] += 1;
                    *desired = Some(index);
                }
            }
        }
        desired_members
    }

    fn rebuild_member_assignments(&mut self) {
        for (_, member) in &mut self.members {
            member.partitions.clear();
            member.pending_revocations.clear();
            for (&partition_id, assignment) in &self.assignments {
                if assignment.owner.is_some_and(|owner| {
                    owner.client_id == member.client_id && Some(owner.session) == member.session
                }) {
                    member.partitions.push(partition_id);
                    if assignment.pending.is_some() {
                        member.pending_revocations.push(partition_id);
                    }
                }
            }
        }
    }
}

/// Replicated join enriched with the authenticated member identity.
/// Drain decisions belong to the partition's installed owner.
#[derive(Debug, Clone)]
pub struct JoinConsumerGroupRequest {
    /// Stream of the group.
    pub stream_id: WireIdentifier,
    /// Topic of the group.
    pub topic_id: WireIdentifier,
    /// The group to join.
    pub group_id: WireIdentifier,
    /// VSR client id of the joining client.
    pub client_id: u128,
    /// Session of the joining client, which the membership keeps.
    pub session: u64,
}

impl WireEncode for JoinConsumerGroupRequest {
    fn encoded_size(&self) -> usize {
        self.stream_id.encoded_size()
            + self.topic_id.encoded_size()
            + self.group_id.encoded_size()
            + size_of::<u128>()
            + size_of::<u64>()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        self.group_id.encode(buf);
        buf.put_u128_le(self.client_id);
        buf.put_u64_le(self.session);
    }
}

impl WireDecode for JoinConsumerGroupRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let (stream_id, mut pos) = WireIdentifier::decode(buf)?;
        let (topic_id, topic_id_len) = WireIdentifier::decode(&buf[pos..])?;
        pos += topic_id_len;
        let (group_id, group_id_len) = WireIdentifier::decode(&buf[pos..])?;
        pos += group_id_len;
        let client_id = read_u128_le(buf, pos)?;
        pos += size_of::<u128>();
        let session = read_u64_le(buf, pos)?;
        pos += size_of::<u64>();
        if client_id == 0 || session == 0 || pos != buf.len() {
            return Err(iggy_binary_protocol::WireError::Validation(
                "invalid consumer group member identity or trailing bytes".into(),
            ));
        }
        Ok((
            Self {
                stream_id,
                topic_id,
                group_id,
                client_id,
                session,
            },
            pos,
        ))
    }
}

/// Replicated `LeaveConsumerGroup`, enriched by the primary with the leaving
/// client's VSR id. The apply removes the member and rebalances.
#[derive(Debug, Clone)]
pub struct LeaveConsumerGroupRequest {
    /// Stream of the group.
    pub stream_id: WireIdentifier,
    /// Topic of the group.
    pub topic_id: WireIdentifier,
    /// The group to leave.
    pub group_id: WireIdentifier,
    /// VSR client id of the leaving client.
    pub client_id: u128,
}

impl WireEncode for LeaveConsumerGroupRequest {
    fn encoded_size(&self) -> usize {
        self.stream_id.encoded_size()
            + self.topic_id.encoded_size()
            + self.group_id.encoded_size()
            + 16
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        self.group_id.encode(buf);
        buf.put_u128_le(self.client_id);
    }
}

impl WireDecode for LeaveConsumerGroupRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let (stream_id, mut pos) = WireIdentifier::decode(buf)?;
        let (topic_id, topic_id_len) = WireIdentifier::decode(&buf[pos..])?;
        pos += topic_id_len;
        let (group_id, group_id_len) = WireIdentifier::decode(&buf[pos..])?;
        pos += group_id_len;
        let client_id = read_u128_le(buf, pos)?;
        pos += 16;
        Ok((
            Self {
                stream_id,
                topic_id,
                group_id,
                client_id,
            },
            pos,
        ))
    }
}

/// Owner retirement sends the live group ids of a topic plus the kept ids of a
/// partition in one catalog, and decode refuses a catalog above
/// `CONSUMER_GROUP_OWNERS_MAX`. This guard bounds only the live ids.
const fn admits_consumer_group(live_groups: usize) -> bool {
    live_groups < CONSUMER_GROUP_OWNERS_MAX as usize
}

/// Replicated `CreateConsumerGroup`.
///
/// A client names the stream, the topic and the group. A peer cluster's link
/// also names the revision of the topic, see
/// [`iggy_binary_protocol::requests::consumer_groups::CreateLinkGroupRequest`],
/// and the apply creates no group on a topic of another revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateConsumerGroupRequest {
    /// The request without the revision.
    pub request: WireCreateConsumerGroupRequest,
    /// The incarnation of the topic, which every partition of a geo topic
    /// carries. `None` creates the group on the topic that has the id now.
    pub topic_revision: Option<u64>,
}

impl WireEncode for CreateConsumerGroupRequest {
    fn encoded_size(&self) -> usize {
        self.request.encoded_size() + self.topic_revision.map_or(0, |_| size_of::<u64>())
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.request.encode(buf);
        if let Some(topic_revision) = self.topic_revision {
            buf.put_u64_le(topic_revision);
        }
    }
}

impl WireDecode for CreateConsumerGroupRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let (request, mut pos) = WireCreateConsumerGroupRequest::decode(buf)?;
        // A committed op that fails to decode stops the replica, and a build
        // without the revision ignores every byte after the name, so a part
        // of a revision names none.
        let topic_revision = read_u64_le(buf, pos).ok();
        if topic_revision.is_some() {
            pos += size_of::<u64>();
        }
        Ok((
            Self {
                request,
                topic_revision,
            },
            pos,
        ))
    }
}

impl StateHandler for CreateConsumerGroupRequest {
    type State = StreamsInner;
    fn apply(
        &self,
        state: &mut StreamsInner,
        _timestamp: iggy_common::IggyTimestamp,
    ) -> ApplyReply {
        create_consumer_group(state, &self.request, self.topic_revision)
    }
}

impl StateHandler for WireCreateConsumerGroupRequest {
    type State = StreamsInner;
    fn apply(
        &self,
        state: &mut StreamsInner,
        _timestamp: iggy_common::IggyTimestamp,
    ) -> ApplyReply {
        create_consumer_group(state, self, None)
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the partition and group counts are bounded by MAX_PARTITIONS and CONSUMER_GROUP_OWNERS_MAX"
)]
fn create_consumer_group(
    state: &mut StreamsInner,
    request: &WireCreateConsumerGroupRequest,
    topic_revision: Option<u64>,
) -> ApplyReply {
    // A missing parent is a committed rejection, mirroring `CreateTopic`
    // on a missing stream. Resolve level by level so the error names the
    // level that missed.
    let Some(stream_id) = state.resolve_stream_id(&request.stream_id) else {
        return ApplyReply::err(CreateConsumerGroupResult::StreamNotFound);
    };
    let Some(topic_id) = state.resolve_topic_id(stream_id, &request.topic_id) else {
        return ApplyReply::err(CreateConsumerGroupResult::TopicNotFound);
    };
    let Some(committed_topic) = state
        .items
        .get(stream_id)
        .and_then(|stream| stream.topics.get(topic_id))
    else {
        return ApplyReply::err(CreateConsumerGroupResult::TopicNotFound);
    };
    // A link names the topic by its id, which a delete and a create can give
    // to another topic before this applies.
    if topic_revision.is_some_and(|revision| committed_topic.incarnation() != Some(revision)) {
        return ApplyReply::err(CreateConsumerGroupResult::HistoryUnavailable);
    }
    if state.lifecycle_blocks_consumer(stream_id, topic_id, None) {
        return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
    }
    let name: Arc<str> = Arc::from(request.name.as_str());
    // Per-(stream,topic) name uniqueness. A same-name group already exists:
    // do NOT supersede it -- removing it would drop a live group along with
    // its members and their assignments, and the ejected members would
    // never recover. Leave the existing group untouched, mirroring
    // `CreateStream`/`CreateTopic` on a duplicate name.
    if committed_topic.consumer_group_index.contains_key(&name) {
        return ApplyReply::err(CreateConsumerGroupResult::NameAlreadyExists);
    }
    let Ok(group_id) = u32::try_from(committed_topic.next_consumer_group_id) else {
        return ApplyReply::err(CreateConsumerGroupResult::TooManyConsumerGroups);
    };
    if !admits_consumer_group(committed_topic.consumer_groups.len()) {
        return ApplyReply::err(CreateConsumerGroupResult::TooManyConsumerGroups);
    }
    let Some(parent_topic) = state
        .items
        .make_mut(stream_id, state.apply_context.metadata_op)
        .and_then(|stream| stream.topics.get_mut(topic_id))
    else {
        return ApplyReply::err(CreateConsumerGroupResult::TopicNotFound);
    };
    let id = parent_topic.next_consumer_group_id;
    parent_topic.next_consumer_group_id += 1;
    parent_topic.consumer_group_catalog_op = state.apply_context.metadata_op;
    // The name is free and the id is new, so neither insert replaces an entry.
    let _: Option<Box<ConsumerGroup>> = parent_topic
        .consumer_groups
        .insert(id, Box::new(ConsumerGroup::new(id, name.clone())));
    let _: Option<u64> = parent_topic.consumer_group_index.insert(name, id);
    let partitions_count = parent_topic.partitions.len() as u32;
    let consumer_groups_count = parent_topic.consumer_groups.len() as u32;
    state.catalog_counts.consumer_groups += 1;
    let changes = state
        .topic_key(stream_id, topic_id)
        .map(|topic| {
            AppliedChange::new(
                &WireMetadataChange::ConsumerGroupCreated(WireConsumerGroupCreatedBody {
                    topic,
                    group_id,
                    name: request.name.clone(),
                    consumer_groups_count,
                }),
                change_actor(&state.apply_context),
            )
        })
        .into_iter()
        .collect();

    ApplyReply {
        changes,
        ..ApplyReply::ok(
            ConsumerGroupDetailsResponse {
                group: ConsumerGroupResponse {
                    id: group_id,
                    partitions_count,
                    members_count: 0,
                    name: request.name.clone(),
                },
                members: Vec::new(),
            }
            .to_bytes(),
        )
    }
}

impl StateHandler for DeleteConsumerGroupRequest {
    type State = StreamsInner;
    fn apply(
        &self,
        state: &mut StreamsInner,
        _timestamp: iggy_common::IggyTimestamp,
    ) -> ApplyReply {
        // Same level-by-level resolution as Join/Leave, mirroring the legacy
        // `resolve_consumer_group` ladder instead of collapsing a missing
        // stream or topic into the group-not-found code.
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(DeleteConsumerGroupResult::StreamNotFound);
        };
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(DeleteConsumerGroupResult::TopicNotFound);
        };
        let Some(committed_topic) = state
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
        else {
            return ApplyReply::err(DeleteConsumerGroupResult::TopicNotFound);
        };
        let Some(group_id) = committed_topic.resolve_group_id(&self.group_id) else {
            return ApplyReply::err(DeleteConsumerGroupResult::ConsumerGroupNotFound);
        };
        let Ok(wire_group_id) = u32::try_from(group_id) else {
            return ApplyReply::err(iggy_common::IggyError::InvalidCommand.as_code());
        };
        if let Some(reply) = state.begin_lifecycle(
            stream_id,
            Some(topic_id),
            LifecycleAction::DeleteConsumerGroup {
                group_id: wire_group_id,
            },
        ) {
            return reply;
        }
        let Some(parent_topic) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
            .and_then(|stream| stream.topics.get_mut(topic_id))
        else {
            return ApplyReply::err(DeleteConsumerGroupResult::TopicNotFound);
        };
        let Some(group) = parent_topic.consumer_groups.remove(&group_id) else {
            return ApplyReply::err(DeleteConsumerGroupResult::ConsumerGroupNotFound);
        };
        let _: Option<u64> = parent_topic.consumer_group_index.remove(&group.name);
        let consumer_groups_count = u32::try_from(parent_topic.consumer_groups.len()).ok();
        state.catalog_counts.consumer_groups =
            state.catalog_counts.consumer_groups.saturating_sub(1);
        // A finalized deletion applies at its completion op. A sibling group
        // created after the intent can hold a later op than the intent.
        parent_topic.consumer_group_catalog_op = state.apply_context.metadata_op;
        // Each partition of the topic gets a change, so the reconciler
        // reclaims the group's leftover offsets on it.
        state.revision = state.revision.wrapping_add(1);
        state.record_topic_partition_changes(
            stream_id,
            topic_id,
            PartitionChangeKind::ConsumerGroupDeleted,
        );
        // The dropped group may have held pending revocations.
        state.recompute_consumer_group_metadata();
        let (requested_op, actor) = state.deletion_origin();
        let deleted = state
            .topic_key(stream_id, topic_id)
            .zip(consumer_groups_count)
            .zip(WireName::new(group.name.as_ref()).ok())
            .map(
                |((topic, consumer_groups_count), name)| WireConsumerGroupDeletedBody {
                    topic,
                    group_id: wire_group_id,
                    name,
                    consumer_groups_count,
                    requested_op,
                },
            );
        ApplyReply {
            changes: deleted
                .map(|body| {
                    AppliedChange::new(&WireMetadataChange::ConsumerGroupDeleted(body), actor)
                })
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for JoinConsumerGroupRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: iggy_common::IggyTimestamp) -> ApplyReply {
        let (stream_id, topic_id, group_id) = match self.joined_group(state) {
            ControlFlow::Continue(ids) => ids,
            ControlFlow::Break(reply) => return reply,
        };
        let session = Some(self.session);

        let Some(parent_topic) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
            .and_then(|stream| stream.topics.get_mut(topic_id))
        else {
            return ApplyReply::err(JoinConsumerGroupResult::TopicNotFound);
        };
        let Some(group) = parent_topic.consumer_groups.get_mut(&group_id) else {
            return ApplyReply::err(JoinConsumerGroupResult::ConsumerGroupNotFound);
        };
        // A re-join from the same client in a new session keeps its membership.
        let already = group
            .members
            .iter_mut()
            .find(|(_, member)| member.client_id == self.client_id);
        if let Some((member_key, member)) = already {
            let before = member.partitions.clone();
            member.session = session;
            group.rebalance_members(
                &parent_topic.partitions,
                state.apply_context.metadata_op,
                timestamp.as_micros(),
            );
            let after = group.members[member_key].partitions.clone();
            state.recompute_consumer_group_metadata();
            let actor = change_actor(&state.apply_context);
            let changes = state
                .topic_key(stream_id, topic_id)
                .zip(u32::try_from(group_id).ok())
                .zip(u32::try_from(member_key).ok())
                .map_or_default(|((topic, group_id), member_id)| {
                    installed_partition_changes(topic, group_id, member_id, &before, &after)
                })
                .into_iter()
                .map(|body| {
                    AppliedChange::new(
                        &WireMetadataChange::ConsumerGroupPartitionHandedOver(body),
                        actor,
                    )
                })
                .collect();
            return ApplyReply {
                changes,
                ..ApplyReply::ok(Bytes::new())
            };
        }
        let member_key = group
            .members
            .insert(ConsumerGroupMember::new(0, self.client_id));
        group.members[member_key].id = member_key;
        group.members[member_key].session = Some(self.session);
        group.rebalance_members(
            &parent_topic.partitions,
            state.apply_context.metadata_op,
            timestamp.as_micros(),
        );
        // Ownership is installed only by a completed handover, so these ids
        // are normally empty.
        let partition_ids: Vec<u32> = group.members[member_key]
            .partitions
            .iter()
            .filter_map(|&partition_id| u32::try_from(partition_id).ok())
            .collect();
        let members_count = group.members.len();
        state.recompute_consumer_group_metadata();
        let joined = state.topic_key(stream_id, topic_id).and_then(|topic| {
            Some(WireMemberJoinedBody {
                topic,
                group_id: u32::try_from(group_id).ok()?,
                member_id: u32::try_from(member_key).ok()?,
                client_id: self.client_id,
                members_count: u32::try_from(members_count).ok()?,
                partition_ids,
            })
        });
        ApplyReply {
            changes: joined
                .map(|body| {
                    AppliedChange::new(
                        &WireMetadataChange::ConsumerGroupMemberJoined(body),
                        change_actor(&state.apply_context),
                    )
                })
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl JoinConsumerGroupRequest {
    /// The stream, topic and group ids of the group this join adds a member
    /// to, or the reply of a join that is refused or changes nothing.
    fn joined_group(&self, state: &StreamsInner) -> ControlFlow<ApplyReply, (usize, usize, u64)> {
        // Resolve level by level so the committed rejection names the level that
        // missed, mirroring the legacy `resolve_consumer_group` ladder instead of
        // the old silent-OK no-op.
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ControlFlow::Break(ApplyReply::err(JoinConsumerGroupResult::StreamNotFound));
        };
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ControlFlow::Break(ApplyReply::err(JoinConsumerGroupResult::TopicNotFound));
        };

        let group_id = state
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
            .and_then(|topic| topic.resolve_group_id(&self.group_id));
        if state.lifecycle_blocks_consumer(stream_id, topic_id, group_id) {
            return ControlFlow::Break(ApplyReply::err(
                iggy_common::IggyError::LifecycleBusy.as_code(),
            ));
        }
        let Some(group_id) = group_id else {
            return ControlFlow::Break(ApplyReply::err(
                JoinConsumerGroupResult::ConsumerGroupNotFound,
            ));
        };
        // Idempotent: a re-join from the same client and session changes nothing,
        // so it must not copy a stream that a checkpoint capture shares.
        let rejoined = state
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
            .and_then(|topic| topic.consumer_groups.get(&group_id))
            .map(|group| {
                group.members.iter().any(|(_, member)| {
                    member.client_id == self.client_id && member.session == Some(self.session)
                })
            });
        match rejoined {
            None => ControlFlow::Break(ApplyReply::err(
                JoinConsumerGroupResult::ConsumerGroupNotFound,
            )),
            Some(true) => ControlFlow::Break(ApplyReply::ok(Bytes::new())),
            Some(false) => ControlFlow::Continue((stream_id, topic_id, group_id)),
        }
    }
}

impl StateHandler for LeaveConsumerGroupRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: iggy_common::IggyTimestamp) -> ApplyReply {
        // Same level-by-level resolution as Join, surfacing a loud rejection
        // instead of the old silent-OK no-op when a level is gone.
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(LeaveConsumerGroupResult::StreamNotFound);
        };
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(LeaveConsumerGroupResult::TopicNotFound);
        };

        let group_id = state
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
            .and_then(|topic| topic.resolve_group_id(&self.group_id));
        if state.lifecycle_blocks_consumer(stream_id, topic_id, group_id) {
            return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
        }

        // Reject before `make_mut`: it copies a stream that a checkpoint capture
        // shares, and a rejected Leave changes nothing.
        let Some(committed_topic) = state
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
        else {
            return ApplyReply::err(LeaveConsumerGroupResult::TopicNotFound);
        };
        let Some(group_id) = group_id else {
            return ApplyReply::err(LeaveConsumerGroupResult::ConsumerGroupNotFound);
        };
        let Some(committed_group) = committed_topic.consumer_groups.get(&group_id) else {
            return ApplyReply::err(LeaveConsumerGroupResult::ConsumerGroupNotFound);
        };
        let member_key = committed_group
            .members
            .iter()
            .find(|(_, m)| m.client_id == self.client_id)
            .map(|(key, _)| key);
        let Some(key) = member_key else {
            // Group exists but this client never joined it: mirror legacy's
            // ConsumerGroupMemberNotFound instead of a silent no-op. The
            // server-internal RemoveConsumerGroupMember (disconnect cleanup)
            // stays idempotent -- only this client-facing Leave is loud.
            return ApplyReply::err(LeaveConsumerGroupResult::ConsumerGroupMemberNotFound);
        };
        let Some(parent_topic) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
            .and_then(|stream| stream.topics.get_mut(topic_id))
        else {
            return ApplyReply::err(LeaveConsumerGroupResult::TopicNotFound);
        };
        let Some(group) = parent_topic.consumer_groups.get_mut(&group_id) else {
            return ApplyReply::err(LeaveConsumerGroupResult::ConsumerGroupNotFound);
        };
        let _: ConsumerGroupMember = group.members.remove(key);
        group.rebalance_members(
            &parent_topic.partitions,
            state.apply_context.metadata_op,
            timestamp.as_micros(),
        );
        let members_count = group.members.len();
        state.recompute_consumer_group_metadata();
        let left = state.topic_key(stream_id, topic_id).and_then(|topic| {
            Some(WireMemberLeftBody {
                topic,
                group_id: u32::try_from(group_id).ok()?,
                member_id: u32::try_from(key).ok()?,
                client_id: self.client_id,
                members_count: u32::try_from(members_count).ok()?,
                reason: WireMemberLeftReason::Left,
            })
        });
        ApplyReply {
            changes: left
                .map(|body| {
                    AppliedChange::new(
                        &WireMetadataChange::ConsumerGroupMemberLeft(body),
                        change_actor(&state.apply_context),
                    )
                })
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

/// Server-originated disconnect cleanup.
///
/// Drops a disconnected client from every consumer group it joined. Carries
/// only the VSR client id; applied as a side-effect of the `Logout` commit (the
/// apply can't read the client id from the consensus header).
#[derive(Debug, Clone)]
pub struct RemoveConsumerGroupMemberRequest {
    /// VSR client id of the disconnected client.
    pub client_id: u128,
}

impl WireEncode for RemoveConsumerGroupMemberRequest {
    fn encoded_size(&self) -> usize {
        16
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u128_le(self.client_id);
    }
}

impl WireDecode for RemoveConsumerGroupMemberRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let client_id = read_u128_le(buf, 0)?;
        Ok((Self { client_id }, 16))
    }
}

impl StateHandler for RemoveConsumerGroupMemberRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: iggy_common::IggyTimestamp) -> ApplyReply {
        RemoveConsumerGroupMembersRequest {
            client_ids: vec![self.client_id],
            actor_user_id: change_actor(&state.apply_context),
        }
        .apply(state, timestamp)
    }
}

/// The disconnect cleanups of one committed op, applied in order with one
/// publish. Never decoded from the wire.
#[derive(Debug, Clone)]
pub struct RemoveConsumerGroupMembersRequest {
    pub(crate) client_ids: Vec<u128>,
    /// The actor of the op that ended the sessions.
    pub actor_user_id: Option<u32>,
}

impl StateHandler for RemoveConsumerGroupMembersRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: iggy_common::IggyTimestamp) -> ApplyReply {
        let mut removed = Vec::new();
        for &client_id in &self.client_ids {
            let mut any_removed = false;
            // The index lists the client's groups in catalog order, so this
            // visits them as a walk of every stream would, and writes only the
            // streams that hold them. A group the index names twice is visited
            // once, as in that walk.
            let mut visited = None;
            for &(stream_id, topic_id, group_id, _) in state
                .consumer_group_members
                .get(&client_id)
                .into_iter()
                .flatten()
            {
                let group_key = (stream_id, topic_id, group_id);
                if visited == Some(group_key) {
                    continue;
                }
                visited = Some(group_key);
                let Some(topic) = state
                    .items
                    .make_mut(stream_id, state.apply_context.metadata_op)
                    .and_then(|stream| stream.topics.get_mut(topic_id))
                else {
                    continue;
                };
                let Some(group) = topic.consumer_groups.get_mut(&group_id) else {
                    continue;
                };
                let member_key = group
                    .members
                    .iter()
                    .find(|(_, m)| m.client_id == client_id)
                    .map(|(key, _)| key);
                if let Some(key) = member_key {
                    let _: ConsumerGroupMember = group.members.remove(key);
                    group.rebalance_members(
                        &topic.partitions,
                        state.apply_context.metadata_op,
                        timestamp.as_micros(),
                    );
                    removed.push((stream_id, topic_id, group.id, key, client_id));
                    any_removed = true;
                }
            }
            // Bump only when a membership actually changed. `revision` stamps
            // the incarnation of every later partition, so every replica must
            // bump at the same ops.
            if any_removed {
                state.revision = state.revision.wrapping_add(1);
            }
        }
        // One rebuild for the whole op, because it walks the catalog. The
        // loop reads the index only for the groups of its own client, and
        // the removal of another client changes none of them.
        if !removed.is_empty() {
            state.recompute_consumer_group_metadata();
        }
        // Counts are the groups' final ones, so the records do not depend on
        // the order the sessions ended in.
        let mut records: Vec<WireMemberLeftBody> = removed
            .into_iter()
            .filter_map(|(stream_id, topic_id, group_id, member_id, client_id)| {
                let members_count = state
                    .items
                    .get(stream_id)?
                    .topics
                    .get(topic_id)?
                    .consumer_groups
                    .get(&group_id)?
                    .members
                    .len();
                Some(WireMemberLeftBody {
                    topic: state.topic_key(stream_id, topic_id)?,
                    group_id: u32::try_from(group_id).ok()?,
                    member_id: u32::try_from(member_id).ok()?,
                    client_id,
                    members_count: u32::try_from(members_count).ok()?,
                    reason: WireMemberLeftReason::SessionEnded,
                })
            })
            .collect();
        sort_member_records(&mut records);
        ApplyReply {
            changes: records
                .into_iter()
                .map(|body| {
                    AppliedChange::new(
                        &WireMetadataChange::ConsumerGroupMemberLeft(body),
                        self.actor_user_id,
                    )
                })
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

/// Durable partition evidence for one exact pending ownership transition.
#[derive(Debug, Clone)]
pub struct CompleteConsumerGroupRevocationRequest {
    /// Stream of the partition.
    pub stream_id: WireIdentifier,
    /// Topic of the partition.
    pub topic_id: WireIdentifier,
    /// The partition whose handoff completed.
    pub partition_id: u32,
    /// The owner installation that the partition made durable.
    pub installation: InstallConsumerGroupOwnerRequest,
    /// The partition op that made the installation durable. Never `0`.
    pub partition_op: u64,
}

impl WireEncode for CompleteConsumerGroupRevocationRequest {
    fn encoded_size(&self) -> usize {
        self.stream_id.encoded_size()
            + self.topic_id.encoded_size()
            + size_of::<u32>()
            + self.installation.encoded_size()
            + size_of::<u64>()
    }
    fn encode(&self, buf: &mut BytesMut) {
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        buf.put_u32_le(self.partition_id);
        self.installation.encode(buf);
        buf.put_u64_le(self.partition_op);
    }
}

impl WireDecode for CompleteConsumerGroupRevocationRequest {
    fn decode_from(buf: &[u8]) -> Result<Self, iggy_binary_protocol::WireError> {
        let (request, consumed) = Self::decode(buf)?;
        if consumed != buf.len() || request.partition_op == 0 {
            return Err(iggy_binary_protocol::WireError::Validation(
                "invalid ownership completion length or partition operation".into(),
            ));
        }
        Ok(request)
    }

    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::error::WireError> {
        let (stream_id, mut pos) = WireIdentifier::decode(buf)?;
        let (topic_id, topic_id_len) = WireIdentifier::decode(&buf[pos..])?;
        pos += topic_id_len;
        let partition_id = read_u32_le(buf, pos)?;
        pos += size_of::<u32>();
        let (installation, installation_len) =
            InstallConsumerGroupOwnerRequest::decode(&buf[pos..])?;
        pos += installation_len;
        let partition_op = read_u64_le(buf, pos)?;
        pos += size_of::<u64>();
        Ok((
            Self {
                stream_id,
                topic_id,
                partition_id,
                installation,
                partition_op,
            },
            pos,
        ))
    }
}

impl StateHandler for CompleteConsumerGroupRevocationRequest {
    type State = StreamsInner;
    fn apply(
        &self,
        state: &mut StreamsInner,
        _timestamp: iggy_common::IggyTimestamp,
    ) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::ok(Bytes::new());
        };
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::ok(Bytes::new());
        };
        // Reject before `make_mut`: it copies a stream that a checkpoint capture
        // shares, and a completion of a handover that is not pending changes
        // nothing.
        let pending = state
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
            .and_then(|topic| topic.consumer_groups.get(&self.installation.group_id))
            .is_some_and(|group| {
                group.revocation_pending(
                    self.partition_id as usize,
                    &self.installation,
                    self.partition_op,
                )
            });
        if !pending {
            return ApplyReply::ok(Bytes::new());
        }
        let Some(parent_topic) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
            .and_then(|stream| stream.topics.get_mut(topic_id))
        else {
            return ApplyReply::ok(Bytes::new());
        };
        let owner = self.installation.owner;
        // `Some` once the handover completed, holding the new owner's member.
        let handed_over = parent_topic
            .consumer_groups
            .get_mut(&self.installation.group_id)
            .and_then(|group| {
                group
                    .complete_revocation(
                        self.partition_id as usize,
                        &self.installation,
                        self.partition_op,
                    )
                    .then(|| {
                        group
                            .members
                            .iter()
                            .find(|(_, member)| {
                                !owner.is_unassigned()
                                    && member.client_id == owner.client_id
                                    && member.session == Some(owner.session)
                            })
                            .map(|(member_id, _)| member_id)
                    })
            });
        let Some(owner_member) = handed_over else {
            return ApplyReply::ok(Bytes::new());
        };
        state.revision = state.revision.wrapping_add(1);
        let _: Option<ConsumerGroupOwnershipTransition> = state.pending_revocations.remove(&(
            stream_id,
            topic_id,
            self.installation.group_id,
            self.partition_id as usize,
        ));
        let record = state.topic_key(stream_id, topic_id).and_then(|topic| {
            Some(WirePartitionHandedOverBody {
                topic,
                group_id: u32::try_from(self.installation.group_id).ok()?,
                partition_id: self.partition_id,
                member_id: owner_member.and_then(|member_id| u32::try_from(member_id).ok()),
            })
        });
        ApplyReply {
            changes: record
                .map(|body| {
                    AppliedChange::new(
                        &WireMetadataChange::ConsumerGroupPartitionHandedOver(body),
                        change_actor(&state.apply_context),
                    )
                })
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

/// A committed Register refreshes all memberships of that identity.
#[derive(Debug, Clone)]
pub struct RefreshConsumerGroupSessionRequest {
    pub(crate) client_id: u128,
    pub(crate) session: u64,
    /// The actor of the Register, which the handover records repeat.
    pub actor_user_id: Option<u32>,
}

impl StateHandler for RefreshConsumerGroupSessionRequest {
    type State = StreamsInner;

    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let mut handovers = Vec::new();
        if let Some(memberships) = state.consumer_group_members.get(&self.client_id) {
            for &(stream_id, topic_id, group_id, member_id) in memberships {
                // A membership already in this session changes nothing, so it must
                // not copy a stream that a checkpoint capture shares.
                let refreshed = state
                    .items
                    .get(stream_id)
                    .and_then(|stream| stream.topics.get(topic_id))
                    .and_then(|topic| topic.consumer_groups.get(&group_id))
                    .and_then(|group| group.members.get(member_id))
                    .is_none_or(|member| member.session == Some(self.session));
                if refreshed {
                    continue;
                }
                let Some(topic) = state
                    .items
                    .make_mut(stream_id, state.apply_context.metadata_op)
                    .and_then(|stream| stream.topics.get_mut(topic_id))
                else {
                    continue;
                };
                let Some(group) = topic.consumer_groups.get_mut(&group_id) else {
                    continue;
                };
                let Some(refreshed_member) = group.members.get_mut(member_id) else {
                    continue;
                };
                let before = refreshed_member.partitions.clone();
                refreshed_member.session = Some(self.session);
                group.rebalance_members(
                    &topic.partitions,
                    state.apply_context.metadata_op,
                    timestamp.as_micros(),
                );
                group.index_pending_revocations(
                    stream_id,
                    topic_id,
                    &mut state.pending_revocations,
                );
                let after = group
                    .members
                    .get(member_id)
                    .map_or_default(|member| member.partitions.clone());
                handovers.push((stream_id, topic_id, group_id, member_id, before, after));
            }
        }
        let mut records: Vec<WirePartitionHandedOverBody> = handovers
            .into_iter()
            .filter_map(
                |(stream_id, topic_id, group_id, member_id, before, after)| {
                    Some(installed_partition_changes(
                        state.topic_key(stream_id, topic_id)?,
                        u32::try_from(group_id).ok()?,
                        u32::try_from(member_id).ok()?,
                        &before,
                        &after,
                    ))
                },
            )
            .flatten()
            .collect();
        // The membership index is in slot order, which differs per replica.
        records.sort_unstable_by_key(|record| {
            (
                record.topic.stream.stream_id,
                record.topic.topic_id,
                record.group_id,
                record.partition_id,
            )
        });
        ApplyReply {
            changes: records
                .into_iter()
                .map(|body| {
                    AppliedChange::new(
                        &WireMetadataChange::ConsumerGroupPartitionHandedOver(body),
                        self.actor_user_id,
                    )
                })
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

/// Snapshot form of a [`ConsumerGroupMember`]. A restore rebuilds its
/// partitions from the group's assignments.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupMemberSnapshot {
    /// Member id within the group.
    pub id: usize,
    /// VSR client id of the member.
    pub client_id: u128,
    /// See [`ConsumerGroupMember::session`].
    pub session: Option<u64>,
}

impl From<&ConsumerGroupMember> for ConsumerGroupMemberSnapshot {
    fn from(member: &ConsumerGroupMember) -> Self {
        Self {
            id: member.id,
            client_id: member.client_id,
            session: member.session,
        }
    }
}

/// The length of the msgpack array a [`ConsumerGroupSnapshot`] encodes as.
pub(crate) const CONSUMER_GROUP_SNAPSHOT_FIELDS: usize = 5;

/// Snapshot form of a [`ConsumerGroup`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupSnapshot {
    /// See [`ConsumerGroup::id`].
    pub id: u64,
    /// See [`ConsumerGroup::generation`].
    pub generation: u64,
    /// Group name, unique within its topic.
    pub name: String,
    /// The members by member id.
    pub members: Vec<(usize, ConsumerGroupMemberSnapshot)>,
    /// The owner of each partition, by partition id.
    pub assignments: BTreeMap<usize, ConsumerGroupAssignment>,
}

impl ConsumerGroupSnapshot {
    /// The snapshot form of `group`.
    #[must_use]
    pub fn from_group(group: &ConsumerGroup) -> Self {
        Self {
            id: group.id,
            generation: group.generation,
            name: group.name.to_string(),
            members: group
                .members
                .iter()
                .map(|(member_id, member)| (member_id, member.into()))
                .collect(),
            assignments: group.assignments.clone(),
        }
    }

    /// The group this snapshot describes, with each member's partitions
    /// rebuilt from the assignments.
    #[must_use]
    pub fn into_group(self) -> ConsumerGroup {
        let mut group = ConsumerGroup {
            id: self.id,
            generation: self.generation,
            name: Arc::from(self.name),
            members: self
                .members
                .into_iter()
                .map(|(key, member)| {
                    (
                        key,
                        ConsumerGroupMember {
                            id: member.id,
                            client_id: member.client_id,
                            session: member.session,
                            partitions: Vec::new(),
                            pending_revocations: Vec::new(),
                        },
                    )
                })
                .collect(),
            assignments: self.assignments,
        };
        group.rebuild_member_assignments();
        group
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for \
              each step, and ignores the outcome of setup steps"
)]
pub(crate) mod tests;
