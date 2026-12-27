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

//! Deferred deletes.
//!
//! A delete of a stream, a topic, partitions or a consumer group first records
//! a [`LifecycleIntent`] with one fence per affected partition. The delete
//! applies once every partition reports its installed fence through a
//! [`CompleteLifecycleRequest`].

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use ahash::AHashMap;
use bytes::{BufMut, Bytes, BytesMut};
pub use iggy_binary_protocol::LIFECYCLE_COMPLETIONS_MAX;
use iggy_binary_protocol::codec::{read_u32_le, read_u64_le};
use iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner;
use iggy_binary_protocol::requests::consumer_groups::DeleteConsumerGroupRequest;
use iggy_binary_protocol::requests::partitions::{
    DeletePartitionsRequest, InstallConsumerGroupOwnerRequest, TransitionPartitionHistoryRequest,
};
use iggy_binary_protocol::requests::streams::DeleteStreamRequest;
use iggy_binary_protocol::requests::system::{OPTIONS_SCOPE_STREAM, OPTIONS_SCOPE_TOPIC};
use iggy_binary_protocol::requests::topics::DeleteTopicRequest;
use iggy_binary_protocol::{
    LIFECYCLE_BATCH_HEADER_SIZE, LIFECYCLE_COMPLETION_SIZE, Operation, WireDecode, WireEncode,
    WireError, WireIdentifier,
};
use iggy_common::{IggyError, IggyTimestamp};
use serde::{Deserialize, Serialize};

use crate::stm::result::ApplyReply;
use crate::stm::snapshot::{
    ArraySteps, SnapshotError, encode_array_len, encode_map_len, encode_value,
};
use crate::stm::stream::{
    PartitionSnapshot, StreamSnapshot, Streams, StreamsInner, StreamsSnapshot, TopicSnapshot,
};
use crate::stm::{ApplyContext, StateHandler};

/// The delete that a [`LifecycleIntent`] applies once every fence is installed.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum LifecycleAction {
    /// Delete the stream.
    DeleteStream,
    /// Delete the topic.
    DeleteTopic,
    /// Delete the last partitions of the topic.
    DeletePartitions {
        /// How many partitions, counted from the last one.
        count: u32,
    },
    /// Delete a consumer group of the topic.
    DeleteConsumerGroup {
        /// The consumer group.
        group_id: u32,
    },
}

/// The fence that a partition installs before a pending delete applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleFence {
    /// The partition history fence at the delete op, for a delete of a stream,
    /// a topic or partitions.
    History(TransitionPartitionHistoryRequest),
    /// The unassigned owner of the deleted consumer group at the delete op.
    Owner(InstallConsumerGroupOwnerRequest),
}

/// One partition that a pending delete waits for.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LifecyclePartition {
    /// The topic of the partition.
    pub topic_id: u32,
    /// The partition.
    pub partition_id: u32,
    /// The fence that the partition installs.
    pub fence: LifecycleFence,
    /// The op of the partition log that installed the fence. `None` while the
    /// install is pending, [`RETIRED_PARTITION_OP`] for a retired incarnation.
    pub partition_op: Option<u64>,
    /// Bit per node that retired its lost copy of a deleted partition. See
    /// [`retired_member_op`].
    #[serde(default)]
    pub retired_members: u32,
}

/// Retained until every affected partition durably installs its exact fence.
///
/// A partition whose only replica failed recovery retires its incarnation instead
/// (see [`RETIRED_PARTITION_OP`]). The original request identity stays stable
/// through retry, failover and restore.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LifecycleIntent {
    /// The context of the delete. Its `metadata_op` keys the intent.
    pub context: ApplyContext,
    /// The stream of the delete.
    pub stream_id: u32,
    /// The topic of the delete. `None` for the delete of a stream.
    pub topic_id: Option<u32>,
    /// The delete that applies once every fence is installed.
    pub action: LifecycleAction,
    /// The affected partitions, each once.
    pub partitions: Vec<LifecyclePartition>,
    #[serde(skip)]
    partition_index: BTreeMap<(u32, u32), usize>,
    #[serde(skip)]
    remaining_partitions: usize,
}

/// The length of the msgpack array a [`LifecycleIntent`] encodes as.
const LIFECYCLE_INTENT_FIELDS: usize = 5;

/// Writes what the derived `Serialize` of the intent map writes, one step at
/// a time: the fields of an intent ahead of its partitions, then one
/// [`LifecyclePartition`] per step. The intent of a large topic or stream
/// holds one row for each of its partitions.
#[derive(Debug)]
pub(crate) struct LifecycleIntentsEncoder {
    /// The count of intents, until the first step wrote it.
    len: Option<usize>,
    intents: std::collections::btree_map::IntoIter<u64, LifecycleIntent>,
    /// The rows of the intent that the steps are inside.
    partitions: ArraySteps<LifecyclePartition>,
}

impl From<BTreeMap<u64, LifecycleIntent>> for LifecycleIntentsEncoder {
    fn from(intents: BTreeMap<u64, LifecycleIntent>) -> Self {
        Self {
            len: Some(intents.len()),
            intents: intents.into_iter(),
            partitions: ArraySteps::default(),
        }
    }
}

impl LifecycleIntentsEncoder {
    /// Append the next step to `out` and return whether steps remain.
    pub(crate) fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        if let Some(len) = self.len.take() {
            encode_map_len(out, len)?;
        }
        if !self.partitions.is_done() {
            let _: bool = self.partitions.encode_next(out)?;
        } else if let Some((op, intent)) = self.intents.next() {
            encode_value(out, &op)?;
            encode_array_len(out, LIFECYCLE_INTENT_FIELDS)?;
            encode_value(out, &intent.context)?;
            encode_value(out, &intent.stream_id)?;
            encode_value(out, &intent.topic_id)?;
            encode_value(out, &intent.action)?;
            self.partitions = intent.partitions.into();
            let _: bool = self.partitions.encode_next(out)?;
        }
        Ok(!self.partitions.is_done() || self.intents.len() > 0)
    }
}

/// The stream, the topic (`None` for a stream-wide intent) and the metadata op
/// of one pending intent. A stream-wide intent sorts before the topic-scoped
/// intents of its stream.
pub(crate) type LifecycleScope = (usize, Option<usize>, u64);

impl LifecycleIntent {
    pub(crate) fn scope(&self) -> LifecycleScope {
        (
            self.stream_id as usize,
            self.topic_id.map(|id| id as usize),
            self.context.metadata_op,
        )
    }

    pub(crate) fn rebuild_partition_index(&mut self) {
        self.partition_index = self
            .partitions
            .iter()
            .enumerate()
            .map(|(index, partition)| ((partition.topic_id, partition.partition_id), index))
            .collect();
        self.remaining_partitions = self
            .partitions
            .iter()
            .filter(|partition| partition.partition_op.is_none())
            .count();
    }
}

/// The `partition_op` of a target whose only replica failed recovery. No log
/// can install its fence, so a durable retirement fence that keeps the
/// incarnation offline completes it instead.
pub const RETIRED_PARTITION_OP: u64 = u64::MAX;

/// The `partition_op` with which `node` reports retiring its lost copy of a
/// partition that a delete removes.
///
/// It only records the member. Once too few members remain to commit, a member
/// completes the target with [`RETIRED_PARTITION_OP`], since then no log can
/// install its fence either.
#[must_use]
pub const fn retired_member_op(node: u8) -> u64 {
    RETIRED_PARTITION_OP - 1 - node as u64
}

/// The node a [`retired_member_op`] names.
#[must_use]
pub const fn retiring_member(partition_op: u64) -> Option<u8> {
    match (RETIRED_PARTITION_OP - 1).checked_sub(partition_op) {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the guard keeps `node` below `u32::BITS`, so it fits `u8`"
        )]
        Some(node) if node < u32::BITS as u64 => Some(node as u8),
        _ => None,
    }
}

/// The installed fence of one partition of a pending delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LifecycleCompletion {
    /// The topic of the partition.
    pub topic_id: u32,
    /// The partition.
    pub partition_id: u32,
    /// The op of the partition log that installed the fence, never zero. See
    /// [`retired_member_op`] and [`RETIRED_PARTITION_OP`] for a lost copy.
    pub partition_op: u64,
}

/// The installed fences of one intent that one reporter relays.
///
/// The completions are not empty, at most [`LIFECYCLE_COMPLETIONS_MAX`], and
/// strictly ascending by `(topic_id, partition_id)`, so a batch names each
/// target once. Construction and decode enforce the same rules: no committed
/// batch can fail to decode on a replica.
#[derive(Debug, Clone)]
pub struct CompleteLifecycleRequest {
    /// The op that began the intent.
    pub metadata_op: u64,
    /// The stream of the intent. A batch for another stream is rejected.
    pub stream_id: u32,
    completions: Vec<LifecycleCompletion>,
}

impl CompleteLifecycleRequest {
    /// `None` when the batch breaks a rule of the type or a completion lacks an op.
    #[must_use]
    pub fn new(
        metadata_op: u64,
        stream_id: u32,
        completions: Vec<LifecycleCompletion>,
    ) -> Option<Self> {
        let well_formed = metadata_op != 0
            && (1..=LIFECYCLE_COMPLETIONS_MAX).contains(&completions.len())
            && completions
                .iter()
                .all(|completion| completion.partition_op != 0)
            && completions.windows(2).all(|pair| {
                (pair[0].topic_id, pair[0].partition_id) < (pair[1].topic_id, pair[1].partition_id)
            });
        well_formed.then_some(Self {
            metadata_op,
            stream_id,
            completions,
        })
    }

    /// The completions, ascending by `(topic_id, partition_id)`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn completions(&self) -> &[LifecycleCompletion] {
        &self.completions
    }
}

impl WireEncode for CompleteLifecycleRequest {
    fn encoded_size(&self) -> usize {
        LIFECYCLE_BATCH_HEADER_SIZE + self.completions.len() * LIFECYCLE_COMPLETION_SIZE
    }

    #[expect(
        clippy::expect_used,
        reason = "`new` is the only constructor, and it admits at most \
                  `LIFECYCLE_COMPLETIONS_MAX` (1024) completions"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.metadata_op);
        buf.put_u32_le(self.stream_id);
        buf.put_u32_le(
            u32::try_from(self.completions.len())
                .expect("LIFECYCLE_COMPLETIONS_MAX bounds the batch"),
        );
        for completion in &self.completions {
            buf.put_u32_le(completion.topic_id);
            buf.put_u32_le(completion.partition_id);
            buf.put_u64_le(completion.partition_op);
        }
    }
}

impl WireDecode for CompleteLifecycleRequest {
    fn decode_from(buf: &[u8]) -> Result<Self, WireError> {
        let (request, consumed) = Self::decode(buf)?;
        if consumed != buf.len() {
            return Err(WireError::Validation(
                "trailing lifecycle completion bytes".into(),
            ));
        }
        Ok(request)
    }

    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let metadata_op = read_u64_le(buf, 0)?;
        let stream_id = read_u32_le(buf, 8)?;
        let count = read_u32_le(buf, 12)? as usize;
        let mut completions = Vec::with_capacity(count.min(LIFECYCLE_COMPLETIONS_MAX));
        for index in 0..count {
            let offset = LIFECYCLE_BATCH_HEADER_SIZE + index * LIFECYCLE_COMPLETION_SIZE;
            completions.push(LifecycleCompletion {
                topic_id: read_u32_le(buf, offset)?,
                partition_id: read_u32_le(buf, offset + size_of::<u32>())?,
                partition_op: read_u64_le(buf, offset + 2 * size_of::<u32>())?,
            });
        }
        let request = Self::new(metadata_op, stream_id, completions)
            .ok_or_else(|| WireError::Validation("malformed lifecycle completion batch".into()))?;
        let size = request.encoded_size();
        Ok((request, size))
    }
}

impl Streams {
    /// Whether the delete that `metadata_op` began still waits for fences.
    pub fn lifecycle_pending(&self, metadata_op: u64) -> bool {
        self.read(|state| state.lifecycle_intents.contains_key(&metadata_op))
    }

    /// Whether the stored reply to `metadata_op`, a request of `operation`
    /// with `body`, must wait for a pending delete. A group delete taken over
    /// by a stream or topic delete has no intent of its own, yet its group
    /// stays until that delete completes. [`Self::lifecycle_pending`] keeps
    /// ignoring it, as no completion is due for a taken-over intent.
    pub fn lifecycle_reply_pending(
        &self,
        metadata_op: u64,
        operation: Operation,
        body: &[u8],
    ) -> bool {
        self.read(|state| {
            state.lifecycle_intents.contains_key(&metadata_op)
                || (operation == Operation::DeleteConsumerGroup
                    && state.group_deletion_taken_over(body))
        })
    }

    /// Whether any delete still waits for fences.
    pub fn has_pending_lifecycles(&self) -> bool {
        self.read(|state| !state.lifecycle_intents.is_empty())
    }

    /// The pending deletes, in the order of their ops.
    pub fn pending_lifecycles(&self) -> Vec<LifecycleIntent> {
        self.read(|state| state.lifecycle_intents.values().cloned().collect())
    }

    /// Whether a pending delete blocks changes to the stream, or to the topic
    /// when `topic_id` is set.
    pub fn lifecycle_blocks(&self, stream_id: usize, topic_id: Option<usize>) -> bool {
        self.read(|state| state.lifecycle_blocks(stream_id, topic_id))
    }

    /// The id of the consumer group, and whether a delete of the group itself
    /// still waits for fences. A pending delete of its topic or stream does not
    /// count. One read tells both, so no delete can begin between them. `None`
    /// if the stream, the topic or the group does not resolve.
    pub fn resolve_group_and_deletion(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        group_id: &WireIdentifier,
    ) -> Option<(u64, bool)> {
        self.read(|state| {
            let stream_id = state.resolve_stream_id(stream_id)?;
            let topic_id = state.resolve_topic_id(stream_id, topic_id)?;
            let topic = state.items.get(stream_id)?.topics.get(topic_id)?;
            let group_id = topic.resolve_group_id(group_id)?;
            // Every offset write asks this, and deletes seldom wait.
            let deleting = !state.lifecycle_intents.is_empty()
                && state
                    .lifecycle_blockers(stream_id, Some(topic_id))
                    .any(|intent| {
                        matches!(
                            intent.action,
                            LifecycleAction::DeleteConsumerGroup { group_id: deleted }
                                if u64::from(deleted) == group_id
                        )
                    });
            Some((group_id, deleting))
        })
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the operations named here change a stream or a topic that a pending \
                  delete covers, and every other operation of the protocol passes"
    )]
    pub(crate) fn request_lifecycle_blocked(&self, operation: Operation, body: &[u8]) -> bool {
        // The generic patch names its scope in the first byte. A user patch
        // touches no stream, a stream or topic patch is gated like the
        // per-resource update it replaces.
        let (topic_scoped, body) = match operation {
            Operation::UpdateResource => match body.split_first() {
                Some((&OPTIONS_SCOPE_STREAM, identifiers)) => (false, identifiers),
                Some((&OPTIONS_SCOPE_TOPIC, identifiers)) => (true, identifiers),
                _ => return false,
            },
            Operation::DeleteStream | Operation::CreateTopic => (false, body),
            Operation::DeleteTopic
            | Operation::CreatePartitions
            | Operation::DeletePartitions
            | Operation::CreateConsumerGroup
            | Operation::DeleteConsumerGroup
            | Operation::JoinConsumerGroup
            | Operation::LeaveConsumerGroup => (true, body),
            _ => return false,
        };
        let Ok((stream_identifier, consumed)) = WireIdentifier::decode(body) else {
            return false;
        };
        self.read(|state| {
            let Some(stream_id) = state.resolve_stream_id(&stream_identifier) else {
                return false;
            };
            if operation == Operation::CreateTopic {
                return state.lifecycle_blocks_topic_creation(stream_id);
            }
            if !topic_scoped {
                if operation == Operation::DeleteStream {
                    return state.lifecycle_blocks_delete(stream_id, None);
                }
                return state.lifecycle_blocks(stream_id, None);
            }
            let Ok((topic_identifier, topic_bytes)) = WireIdentifier::decode(&body[consumed..])
            else {
                return false;
            };
            let Some(topic_id) = state.resolve_topic_id(stream_id, &topic_identifier) else {
                return false;
            };
            if operation == Operation::CreateConsumerGroup {
                return state.lifecycle_blocks_consumer(stream_id, topic_id, None);
            }
            if matches!(
                operation,
                Operation::JoinConsumerGroup | Operation::LeaveConsumerGroup
            ) {
                let Ok((group, _)) = WireIdentifier::decode(&body[consumed + topic_bytes..]) else {
                    return false;
                };
                let group_id = state
                    .items
                    .get(stream_id)
                    .and_then(|stream| stream.topics.get(topic_id))
                    .and_then(|topic| topic.resolve_group_id(&group));
                return state.lifecycle_blocks_consumer(stream_id, topic_id, group_id);
            }
            if operation == Operation::DeleteTopic {
                return state.lifecycle_blocks_delete(stream_id, Some(topic_id));
            }
            state.lifecycle_blocks(stream_id, Some(topic_id))
        })
    }
}

impl StreamsInner {
    pub(crate) fn lifecycle_blocks(&self, stream_id: usize, topic_id: Option<usize>) -> bool {
        self.lifecycle_blockers(stream_id, topic_id)
            .next()
            .is_some()
    }

    /// A topic or stream delete removes the topic's consumer groups too, so a
    /// pending group deletion does not hold it back: the delete takes it over.
    /// A group deletion whose partition can never elect a primary would
    /// otherwise keep the topic from ever being deleted.
    pub(crate) fn lifecycle_blocks_delete(
        &self,
        stream_id: usize,
        topic_id: Option<usize>,
    ) -> bool {
        self.lifecycle_blockers(stream_id, topic_id)
            .any(|intent| !matches!(intent.action, LifecycleAction::DeleteConsumerGroup { .. }))
    }

    fn take_over_group_deletions(&mut self, stream_id: usize, topic_id: Option<usize>) {
        let taken: Vec<u64> = self
            .lifecycle_blockers(stream_id, topic_id)
            .filter(|intent| matches!(intent.action, LifecycleAction::DeleteConsumerGroup { .. }))
            .map(|intent| intent.context.metadata_op)
            .collect();
        for metadata_op in taken {
            if let Some(intent) = self.lifecycle_intents.remove(&metadata_op) {
                let _: bool = self.lifecycle_scopes.remove(&intent.scope());
            }
        }
    }

    /// Whether the group that `body`, a `DeleteConsumerGroup` request, names
    /// still exists under a pending delete that takes group deletions over.
    fn group_deletion_taken_over(&self, body: &[u8]) -> bool {
        let Ok((request, _)) = DeleteConsumerGroupRequest::decode(body) else {
            return false;
        };
        let Some(stream_id) = self.resolve_stream_id(&request.stream_id) else {
            return false;
        };
        let Some(topic_id) = self.resolve_topic_id(stream_id, &request.topic_id) else {
            return false;
        };
        let group_exists = self
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
            .and_then(|topic| topic.resolve_group_id(&request.group_id))
            .is_some();
        group_exists
            && self
                .lifecycle_blockers(stream_id, Some(topic_id))
                .any(|intent| {
                    matches!(
                        intent.action,
                        LifecycleAction::DeleteStream | LifecycleAction::DeleteTopic
                    )
                })
    }

    /// Whether a pending intent holds the partition. Its completion counts
    /// the partition's members, which a move would change under it.
    pub(crate) fn lifecycle_holds_partition(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> bool {
        let (Ok(topic), Ok(partition)) = (u32::try_from(topic_id), u32::try_from(partition_id))
        else {
            return false;
        };
        self.lifecycle_blockers(stream_id, Some(topic_id))
            .any(|intent| intent.partition_index.contains_key(&(topic, partition)))
    }

    /// A topic-scoped intent leaves the rest of its stream writable, so only a
    /// stream-wide intent blocks a new topic. Admission and apply share this rule.
    pub(crate) fn lifecycle_blocks_topic_creation(&self, stream_id: usize) -> bool {
        self.lifecycle_blockers(stream_id, None)
            .any(|intent| intent.topic_id.is_none())
    }

    pub(crate) fn lifecycle_blocks_consumer(
        &self,
        stream_id: usize,
        topic_id: usize,
        group_id: Option<u64>,
    ) -> bool {
        self.lifecycle_blockers(stream_id, Some(topic_id))
            .any(|intent| {
                !matches!(intent.action, LifecycleAction::DeleteConsumerGroup { group_id: deleted }
                if Some(u64::from(deleted)) != group_id)
            })
    }

    /// A poll asks this twice, so it walks only the stream-wide intents of
    /// `stream_id` and the intents of the requested topic, or of every topic
    /// when `topic_id` is `None`.
    fn lifecycle_blockers(
        &self,
        stream_id: usize,
        topic_id: Option<usize>,
    ) -> impl Iterator<Item = &LifecycleIntent> {
        let (first_topic, last_topic) = topic_id.map_or((0, usize::MAX), |id| (id, id));
        let stream_wide = (stream_id, None, 0)..=(stream_id, None, u64::MAX);
        let topic_scoped =
            (stream_id, Some(first_topic), 0)..=(stream_id, Some(last_topic), u64::MAX);
        self.lifecycle_scopes
            .range(stream_wide)
            .chain(self.lifecycle_scopes.range(topic_scoped))
            .filter_map(move |(_, _, op)| self.lifecycle_intents.get(op))
    }

    /// Keeps `lifecycle_scopes` exact, also when the op of `intent` already
    /// holds an intent.
    fn insert_lifecycle(&mut self, intent: LifecycleIntent) {
        let scope = intent.scope();
        if let Some(replaced) = self
            .lifecycle_intents
            .insert(intent.context.metadata_op, intent)
        {
            let _: bool = self.lifecycle_scopes.remove(&replaced.scope());
        }
        let _: bool = self.lifecycle_scopes.insert(scope);
    }

    /// Called after command validation, before its destructive metadata effect.
    /// Empty scopes finish in this same apply; all other scopes retain their rows.
    pub(crate) fn begin_lifecycle(
        &mut self,
        stream_id: usize,
        scope_topic_id: Option<usize>,
        action: LifecycleAction,
    ) -> Option<ApplyReply> {
        if self.finalizing_lifecycle.is_some() {
            return None;
        }
        let deletes = matches!(
            action,
            LifecycleAction::DeleteStream | LifecycleAction::DeleteTopic
        );
        let busy = if deletes {
            self.lifecycle_blocks_delete(stream_id, scope_topic_id)
        } else {
            self.lifecycle_blocks(stream_id, scope_topic_id)
        };
        if busy {
            return Some(ApplyReply::err(IggyError::LifecycleBusy.as_code()));
        }
        let stream = self.items.get(stream_id)?;
        let Ok(wire_stream_id) = u32::try_from(stream_id) else {
            return Some(ApplyReply::err(IggyError::InvalidCommand.as_code()));
        };
        let Ok(wire_topic_id) = scope_topic_id.map(u32::try_from).transpose() else {
            return Some(ApplyReply::err(IggyError::InvalidCommand.as_code()));
        };
        let mut partitions = Vec::new();
        for (id, topic) in &stream.topics {
            if scope_topic_id.is_some_and(|wanted| wanted != id) {
                continue;
            }
            let first = match action {
                LifecycleAction::DeletePartitions { count } => {
                    topic.partitions.len().checked_sub(count as usize)?
                }
                LifecycleAction::DeleteStream
                | LifecycleAction::DeleteTopic
                | LifecycleAction::DeleteConsumerGroup { .. } => 0,
            };
            for partition in &topic.partitions[first..] {
                let incarnation = partition.created_revision;
                let fence = if let LifecycleAction::DeleteConsumerGroup { group_id } = action {
                    if !topic.consumer_groups.contains_key(&u64::from(group_id)) {
                        return None;
                    }
                    // A partition skips an install below its owner's generation.
                    // The delete op exceeds every op that decided an owner before it.
                    LifecycleFence::Owner(InstallConsumerGroupOwnerRequest {
                        incarnation,
                        group_id: u64::from(group_id),
                        owner: ConsumerGroupOwner {
                            client_id: 0,
                            session: 0,
                            generation: self.apply_context.metadata_op,
                        },
                        metadata_op: self.apply_context.metadata_op,
                    })
                } else {
                    LifecycleFence::History(TransitionPartitionHistoryRequest {
                        incarnation,
                        metadata_op: self.apply_context.metadata_op,
                    })
                };
                let (Ok(topic_id), Ok(partition_id)) =
                    (u32::try_from(id), u32::try_from(partition.id))
                else {
                    return Some(ApplyReply::err(IggyError::InvalidCommand.as_code()));
                };
                partitions.push(LifecyclePartition {
                    topic_id,
                    partition_id,
                    fence,
                    partition_op: None,
                    retired_members: 0,
                });
            }
        }
        if !partitions.is_empty() && self.apply_context.metadata_op == 0 {
            return Some(ApplyReply::err(IggyError::InvalidCommand.as_code()));
        }
        if deletes {
            self.take_over_group_deletions(stream_id, scope_topic_id);
        }
        if partitions.is_empty() {
            return None;
        }
        let mut intent = LifecycleIntent {
            context: self.apply_context,
            stream_id: wire_stream_id,
            topic_id: wire_topic_id,
            action,
            partitions,
            partition_index: BTreeMap::new(),
            remaining_partitions: 0,
        };
        intent.rebuild_partition_index();
        self.insert_lifecycle(intent);
        self.revision = self.revision.wrapping_add(1);
        Some(ApplyReply::ok(Bytes::new()))
    }
}

impl StateHandler for CompleteLifecycleRequest {
    type State = StreamsInner;

    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Entry::Occupied(mut entry) = state.lifecycle_intents.entry(self.metadata_op) else {
            return ApplyReply::ok(Bytes::new());
        };
        let pending = entry.get_mut();
        if pending.stream_id != self.stream_id {
            return ApplyReply::err(IggyError::InvalidCommand.as_code());
        }
        // A batch applies whole or not at all, so nothing is recorded until
        // every completion passes.
        let mut recorded = Vec::with_capacity(self.completions.len());
        let mut retirements = Vec::new();
        for completion in &self.completions {
            let Some(&index) = pending
                .partition_index
                .get(&(completion.topic_id, completion.partition_id))
            else {
                return ApplyReply::err(IggyError::InvalidCommand.as_code());
            };
            let Some(partition) = pending.partitions.get(index) else {
                return ApplyReply::err(IggyError::InvalidCommand.as_code());
            };
            if let Some(node) = retiring_member(completion.partition_op) {
                // Only a delete may lose a copy for good.
                if !matches!(partition.fence, LifecycleFence::History(_)) {
                    return ApplyReply::err(IggyError::InvalidCommand.as_code());
                }
                if partition.partition_op.is_none() {
                    retirements.push((index, node));
                }
                continue;
            }
            match partition.partition_op {
                None => recorded.push((index, completion.partition_op)),
                Some(op) if op == completion.partition_op => {}
                Some(_) => return ApplyReply::err(IggyError::InvalidCommand.as_code()),
            }
        }
        for &(index, node) in &retirements {
            if let Some(partition) = pending.partitions.get_mut(index) {
                partition.retired_members |= 1 << node;
            }
        }
        for &(index, partition_op) in &recorded {
            if let Some(partition) = pending.partitions.get_mut(index) {
                partition.partition_op = Some(partition_op);
            }
        }
        pending.remaining_partitions -= recorded.len();
        if pending.remaining_partitions != 0 {
            return ApplyReply::ok(Bytes::new());
        }
        let mut intent = entry.remove();
        let _: bool = state.lifecycle_scopes.remove(&intent.scope());
        let stream_id = WireIdentifier::numeric(intent.stream_id);
        let topic_id = WireIdentifier::numeric(intent.topic_id.unwrap_or_default());
        // The deferred request applies at this op, not at the intent op: an
        // owner its rebalance decides must outrank every owner decided since.
        state.finalizing_lifecycle = Some(intent.context);
        let reply = match intent.action {
            LifecycleAction::DeleteStream => {
                DeleteStreamRequest { stream_id }.apply(state, timestamp)
            }
            LifecycleAction::DeleteTopic => DeleteTopicRequest {
                stream_id,
                topic_id,
            }
            .apply(state, timestamp),
            LifecycleAction::DeletePartitions { count } => DeletePartitionsRequest {
                stream_id,
                topic_id,
                partitions_count: count,
            }
            .apply(state, timestamp),
            LifecycleAction::DeleteConsumerGroup { group_id } => DeleteConsumerGroupRequest {
                stream_id,
                topic_id,
                group_id: WireIdentifier::numeric(group_id),
            }
            .apply(state, timestamp),
        };
        state.finalizing_lifecycle = None;
        if reply.code != 0 {
            // Keep the final report pending so reconciliation can retry finalization.
            for &(index, _) in &recorded {
                if let Some(partition) = intent.partitions.get_mut(index) {
                    partition.partition_op = None;
                }
            }
            intent.remaining_partitions += recorded.len();
            state.insert_lifecycle(intent);
        }
        reply
    }
}

/// Owner rows and lifecycle targets look partitions up by id. A scan per row
/// made recovery quadratic in partitions per topic. The first duplicate wins,
/// as it did for the scan.
fn partition_index(topic: &TopicSnapshot) -> AHashMap<usize, &PartitionSnapshot> {
    let mut index = AHashMap::with_capacity(topic.partitions.len());
    for partition in &topic.partitions {
        let _: &mut &PartitionSnapshot = index.entry(partition.id).or_insert(partition);
    }
    index
}

impl StreamsSnapshot {
    pub(crate) fn validate_ownership_history(&self, metadata_op: u64) -> Result<(), SnapshotError> {
        for (_, stream) in &self.items {
            for (_, topic) in &stream.topics {
                validate_topic_ownership(topic, metadata_op)?;
            }
        }
        let mut scopes = BTreeSet::new();
        for (&op, intent) in &self.lifecycle_intents {
            self.validate_lifecycle_intent(op, intent, metadata_op, &mut scopes)?;
        }
        Ok(())
    }

    /// The rules of the pending intent that `op` began. `scopes` holds the
    /// topics of the intents before it, so no two intents cover one topic.
    fn validate_lifecycle_intent(
        &self,
        op: u64,
        intent: &LifecycleIntent,
        metadata_op: u64,
        scopes: &mut BTreeSet<(u32, usize)>,
    ) -> Result<(), SnapshotError> {
        if op == 0
            || op != intent.context.metadata_op
            || op > metadata_op
            || intent.partitions.is_empty()
            || intent
                .partitions
                .iter()
                .all(|target| target.partition_op.is_some())
        {
            return Err(SnapshotError::InvalidState(
                "invalid lifecycle identity or completion",
            ));
        }
        let stream_wide = matches!(intent.action, LifecycleAction::DeleteStream);
        if stream_wide != intent.topic_id.is_none() {
            return Err(SnapshotError::InvalidState(
                "lifecycle scope does not match its action",
            ));
        }
        let stream = self
            .items
            .iter()
            .find(|(id, _)| *id == intent.stream_id as usize)
            .map(|(_, stream)| stream)
            .ok_or(SnapshotError::InvalidState("lifecycle stream is absent"))?;
        let mut expected = expected_lifecycle_targets(stream, intent, scopes)?;
        let mut topics = AHashMap::with_capacity(stream.topics.len());
        for (topic_id, topic) in &stream.topics {
            let _: &mut (&TopicSnapshot, AHashMap<usize, &PartitionSnapshot>) = topics
                .entry(*topic_id)
                .or_insert_with(|| (topic, partition_index(topic)));
        }
        for target in &intent.partitions {
            let (topic, partitions) = topics
                .get(&(target.topic_id as usize))
                .ok_or(SnapshotError::InvalidState("lifecycle topic is absent"))?;
            let partition = partitions
                .get(&(target.partition_id as usize))
                .ok_or(SnapshotError::InvalidState("lifecycle partition is absent"))?;
            if !expected.remove(&(target.topic_id as usize, target.partition_id as usize))
                || target.partition_op == Some(0)
            {
                return Err(SnapshotError::InvalidState(
                    "duplicate or unexpected lifecycle partition",
                ));
            }
            validate_lifecycle_fence(op, intent.action, target.fence, topic, partition)?;
        }
        if !expected.is_empty() {
            return Err(SnapshotError::InvalidState(
                "lifecycle omits affected partitions",
            ));
        }
        Ok(())
    }
}

/// The consumer group rules of one topic: group allocation, ownership
/// coverage, member identities and owner installations, none decided after
/// `metadata_op`.
fn validate_topic_ownership(topic: &TopicSnapshot, metadata_op: u64) -> Result<(), SnapshotError> {
    let partitions = partition_index(topic);
    for (group_id, group) in &topic.consumer_groups {
        if group.id != *group_id || *group_id >= topic.next_consumer_group_id {
            return Err(SnapshotError::InvalidState(
                "consumer group allocation is inconsistent",
            ));
        }
        let covers_all_partitions = group.assignments.len() == topic.partitions.len();
        if (!group.members.is_empty() || !group.assignments.is_empty()) && !covers_all_partitions {
            return Err(SnapshotError::InvalidState(
                "incomplete consumer ownership coverage",
            ));
        }
        let mut members = BTreeSet::new();
        for (_, member) in &group.members {
            if member.client_id == 0
                || member.session.is_none_or(|session| session == 0)
                || !members.insert((member.client_id, member.session))
            {
                return Err(SnapshotError::InvalidState(
                    "invalid consumer member identity",
                ));
            }
        }
        for (&partition_id, assignment) in &group.assignments {
            let partition = partitions
                .get(&partition_id)
                .ok_or(SnapshotError::InvalidState(
                    "owner refers to an absent partition",
                ))?;
            if assignment.incarnation != partition.created_revision {
                return Err(SnapshotError::InvalidState(
                    "owner belongs to another history",
                ));
            }
            if assignment.owner.is_some_and(|owner| {
                owner.is_unassigned()
                    || owner.client_id == 0
                    || owner.session == 0
                    || owner.generation == 0
                    || owner.generation > metadata_op
                    || (assignment.pending.is_none()
                        && !members.contains(&(owner.client_id, Some(owner.session))))
            }) {
                return Err(SnapshotError::InvalidState(
                    "invalid installed owner identity",
                ));
            }
            if let Some(pending) = assignment.pending
                && ((pending.owner.client_id == 0) != (pending.owner.session == 0)
                    || pending.owner.generation == 0
                    || pending.owner.generation != pending.metadata_op
                    || pending.metadata_op == 0
                    || pending.metadata_op > metadata_op
                    || (!pending.owner.is_unassigned()
                        && !members
                            .contains(&(pending.owner.client_id, Some(pending.owner.session))))
                    || assignment
                        .owner
                        .is_some_and(|owner| pending.owner.generation <= owner.generation))
            {
                return Err(SnapshotError::InvalidState(
                    "invalid pending owner installation",
                ));
            }
        }
    }
    Ok(())
}

/// The partitions that `intent` must fence in `stream`, as
/// `(topic_id, partition_id)`. Adds each topic of the intent to `scopes`,
/// and refuses a topic that an earlier intent covers.
fn expected_lifecycle_targets(
    stream: &StreamSnapshot,
    intent: &LifecycleIntent,
    scopes: &mut BTreeSet<(u32, usize)>,
) -> Result<BTreeSet<(usize, usize)>, SnapshotError> {
    let mut expected = BTreeSet::new();
    for (topic_id, topic) in &stream.topics {
        if intent.topic_id.is_some_and(|id| id as usize != *topic_id) {
            continue;
        }
        if !scopes.insert((intent.stream_id, *topic_id)) {
            return Err(SnapshotError::InvalidState("overlapping lifecycle intents"));
        }
        let first = if let LifecycleAction::DeletePartitions { count } = intent.action {
            if count == 0 {
                return Err(SnapshotError::InvalidState("empty partition deletion"));
            }
            topic.partitions.len().checked_sub(count as usize).ok_or(
                SnapshotError::InvalidState("partition deletion exceeds its topic"),
            )?
        } else {
            0
        };
        for partition in &topic.partitions[first..] {
            let _: bool = expected.insert((*topic_id, partition.id));
        }
    }
    Ok(expected)
}

/// The fence of one target of an intent with `action` that `op` began,
/// against the topic and the partition that the target names.
fn validate_lifecycle_fence(
    op: u64,
    action: LifecycleAction,
    fence: LifecycleFence,
    topic: &TopicSnapshot,
    partition: &PartitionSnapshot,
) -> Result<(), SnapshotError> {
    match (action, fence) {
        (
            LifecycleAction::DeleteConsumerGroup { group_id },
            LifecycleFence::Owner(installation),
        ) => {
            if !topic
                .consumer_groups
                .iter()
                .any(|(id, _)| *id == u64::from(group_id))
            {
                return Err(SnapshotError::InvalidState(
                    "deleted consumer group is absent",
                ));
            }
            if installation.incarnation != partition.created_revision
                || installation.metadata_op != op
                || installation.group_id != u64::from(group_id)
                || !installation.owner.is_unassigned()
                || installation.owner.generation == 0
                || installation.owner.generation != op
            {
                return Err(SnapshotError::InvalidState(
                    "incorrect consumer group deletion fence",
                ));
            }
        }
        (LifecycleAction::DeleteConsumerGroup { .. }, _) | (_, LifecycleFence::Owner(_)) => {
            return Err(SnapshotError::InvalidState(
                "incorrect lifecycle fence kind",
            ));
        }
        (_, LifecycleFence::History(transition)) => {
            if transition.incarnation != partition.created_revision || transition.metadata_op != op
            {
                return Err(SnapshotError::InvalidState(
                    "incorrect partition history fence",
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn apply_with_lifecycle_completion<R: StateHandler<State = StreamsInner>>(
    request: &R,
    state: &mut StreamsInner,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    state.apply_context.metadata_op += 1;
    let op = state.apply_context.metadata_op;
    let reply = request.apply(state, timestamp);
    if reply.code == 0 {
        complete_lifecycle(op, state, timestamp);
    }
    reply
}

/// Completes every partition of the intent pending at `op`, if there is one.
#[cfg(test)]
pub(crate) fn complete_lifecycle(op: u64, state: &mut StreamsInner, timestamp: IggyTimestamp) {
    let Some(intent) = state.lifecycle_intents.get(&op).cloned() else {
        return;
    };
    for (index, partition) in intent.partitions.iter().enumerate() {
        state.apply_context.metadata_op += 1;
        let completion = LifecycleCompletion {
            topic_id: partition.topic_id,
            partition_id: partition.partition_id,
            partition_op: u64::try_from(index).unwrap() + 1,
        };
        let result = CompleteLifecycleRequest::new(op, intent.stream_id, vec![completion])
            .unwrap()
            .apply(state, timestamp);
        assert_eq!(
            result.code, 0,
            "fixture must complete each matching partition fence"
        );
    }
    assert!(!state.lifecycle_intents.contains_key(&op));
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]
mod tests {
    use super::*;
    use crate::stm::State;
    use crate::stm::consumer_group::{
        CompleteConsumerGroupRevocationRequest, ConsumerGroup, ConsumerGroupAssignment,
        ConsumerGroupMember, ConsumerGroupOwnershipTransition, ConsumerGroupSnapshot,
    };
    use crate::stm::snapshot::Snapshotable;
    use crate::stm::stamped_slab::WITHOUT_OP;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::consumer_groups::{
        CreateConsumerGroupRequest, JoinConsumerGroupRequest,
    };
    use iggy_binary_protocol::requests::system::{
        ResourceTarget, UpdateResourceRequest, WireResetKeys,
    };
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::{Operation, PrepareHeader, WireName, WireOptions};
    use iggy_common::Either;
    use server_common::Message;
    use server_common::sharding::IggyNamespace;
    use std::sync::Arc;

    const INTENT_OP: u64 = 50;

    /// A named change that a validation must refuse.
    type Mutation<T> = (&'static str, fn(&mut T));

    fn streams() -> Streams {
        let streams: Streams = StreamsInner::new().into();
        streams.seed_namespace(IggyNamespace::new(0, 0, 1), 2, 0);
        streams
    }

    fn context() -> ApplyContext {
        ApplyContext {
            metadata_op: INTENT_OP,
            client_id: 17,
            session: 5,
            request: 8,
            user_id: 0,
            ..ApplyContext::default()
        }
    }

    fn apply(
        streams: &Streams,
        operation: Operation,
        request: &impl WireEncode,
        context: ApplyContext,
    ) -> ApplyReply {
        let body = request.to_bytes();
        let size = iggy_binary_protocol::HEADER_SIZE + body.len();
        let mut prepare = Message::<PrepareHeader>::new(size).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = iggy_binary_protocol::Command::Prepare;
                header.operation = operation;
                header.op = context.metadata_op;
                header.client = context.client_id;
                header.session = context.session;
                header.request = context.request;
                header.timestamp = 100;
                header.size = u32::try_from(size).unwrap();
            },
        );
        prepare.as_mut_slice()[iggy_binary_protocol::HEADER_SIZE..].copy_from_slice(&body);
        match State::apply(streams, prepare).unwrap() {
            Either::Left(reply) => reply,
            Either::Right(_) => panic!("lifecycle operation was not dispatched"),
        }
    }

    fn completion(partition_id: u32, partition_op: u64) -> LifecycleCompletion {
        LifecycleCompletion {
            topic_id: 0,
            partition_id,
            partition_op,
        }
    }

    fn complete_batch(
        streams: &Streams,
        completions: Vec<LifecycleCompletion>,
        metadata_op: u64,
    ) -> ApplyReply {
        apply(
            streams,
            Operation::CompleteLifecycle,
            &CompleteLifecycleRequest::new(INTENT_OP, 0, completions).unwrap(),
            ApplyContext {
                metadata_op,
                ..ApplyContext::default()
            },
        )
    }

    fn complete(streams: &Streams, partition_id: u32, partition_op: u64) {
        let reply = complete_batch(
            streams,
            vec![completion(partition_id, partition_op)],
            INTENT_OP + 1 + u64::from(partition_id),
        );
        assert_eq!(reply.code, 0);
    }

    /// One member owns partition 0 and awaits partition 1, both decided at
    /// `owner_op`, and the group's deletion is pending at `INTENT_OP`.
    fn pending_owned_group_deletion(owner_op: u64) -> Streams {
        let streams = streams();
        let partitions = streams.read(|inner| inner.items[0].topics[0].partitions.clone());
        let mut group = ConsumerGroup::new(0, Arc::from("group"));
        let mut member = ConsumerGroupMember::new(0, 17);
        member.session = Some(5);
        group.members.insert(member);
        group.rebalance_members(&partitions, owner_op, 100);
        let assignment = &group.assignments[&0];
        let pending = assignment.pending.unwrap();
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: group.id,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        assert!(group.complete_revocation(0, &installation, 12));
        let mut snapshot = streams.to_snapshot();
        let topic = &mut snapshot.items[0].1.topics[0].1;
        topic.next_consumer_group_id = 1;
        topic
            .consumer_groups
            .push((0, ConsumerGroupSnapshot::from_group(&group)));
        let streams = Streams::from_snapshot(snapshot).unwrap();
        let reply = apply(
            &streams,
            Operation::DeleteConsumerGroup,
            &DeleteConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
            },
            context(),
        );
        assert_eq!(reply.code, 0);
        assert!(streams.lifecycle_pending(INTENT_OP));
        streams
    }

    fn snapshot_group(snapshot: &mut StreamsSnapshot) -> &mut ConsumerGroupSnapshot {
        &mut snapshot.items[0].1.topics[0].1.consumer_groups[0].1
    }

    fn snapshot_assignment(
        snapshot: &mut StreamsSnapshot,
        partition_id: usize,
    ) -> &mut ConsumerGroupAssignment {
        snapshot_group(snapshot)
            .assignments
            .get_mut(&partition_id)
            .unwrap()
    }

    fn snapshot_deletion_fence(
        snapshot: &mut StreamsSnapshot,
    ) -> &mut InstallConsumerGroupOwnerRequest {
        let intent = snapshot.lifecycle_intents.get_mut(&INTENT_OP).unwrap();
        let LifecycleFence::Owner(installation) = &mut intent.partitions[0].fence else {
            panic!("a group deletion fences owners");
        };
        installation
    }

    #[test]
    fn given_group_with_owners_when_deleting_should_fence_partitions_at_the_delete_op() {
        let streams = pending_owned_group_deletion(INTENT_OP - 1);
        let decided = streams.read(|inner| {
            inner.items[0].topics[0].consumer_groups[&0]
                .assignments
                .values()
                .flat_map(|assignment| {
                    assignment
                        .owner
                        .into_iter()
                        .chain(assignment.pending.map(|pending| pending.owner))
                })
                .map(|owner| owner.generation)
                .max()
                .unwrap()
        });
        let intents = streams.pending_lifecycles();
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].partitions.len(), 2);
        for target in &intents[0].partitions {
            let LifecycleFence::Owner(installation) = target.fence else {
                panic!("a group deletion fences owners, got {:?}", target.fence);
            };
            assert!(installation.owner.is_unassigned());
            assert_eq!(installation.owner.generation, INTENT_OP);
            assert_eq!(installation.metadata_op, INTENT_OP);
            assert!(installation.owner.generation > decided);
        }
    }

    /// The finalization removes the group's transitions, so a read under one
    /// guard never offers a decision that the deletion made obsolete.
    #[test]
    fn given_pending_group_deletion_when_a_member_reregisters_should_offer_no_transition_for_the_group()
     {
        const REGISTER_OP: u64 = INTENT_OP + 1;
        const NEW_SESSION: u64 = 6;
        const NO_TRANSITIONS: [ConsumerGroupOwnershipTransition; 0] = [];
        let streams = pending_owned_group_deletion(INTENT_OP - 1);
        streams.refresh_consumer_group_session(
            17,
            NEW_SESSION,
            REGISTER_OP,
            IggyTimestamp::default(),
            None,
        );
        let decided = streams.consumer_group_pending_revocations();
        assert_eq!(decided.len(), 2);
        for transition in &decided {
            assert_eq!(transition.installation.owner.session, NEW_SESSION);
            assert_eq!(transition.installation.owner.generation, REGISTER_OP);
        }
        assert_eq!(
            streams.consumer_group_unblocked_revocations(),
            NO_TRANSITIONS
        );

        let reply = complete_batch(
            &streams,
            vec![completion(0, 12), completion(1, 23)],
            REGISTER_OP + 1,
        );
        assert_eq!(reply.code, 0);
        assert!(!streams.lifecycle_pending(INTENT_OP));
        assert_eq!(streams.consumer_group_pending_revocations(), NO_TRANSITIONS);
        assert_eq!(
            streams.consumer_group_unblocked_revocations(),
            NO_TRANSITIONS
        );
    }

    #[test]
    fn given_op_minted_ownership_when_restoring_snapshot_should_enforce_strict_op_bounds() {
        const OWNER_OP: u64 = INTENT_OP - 1;
        let valid = pending_owned_group_deletion(OWNER_OP).to_snapshot();
        let restore = |streams: StreamsSnapshot| {
            let mut snapshot = crate::stm::snapshot::MetadataSnapshot::new(INTENT_OP);
            snapshot.streams = Some(streams);
            crate::stm::snapshot::MetadataSnapshot::decode(&snapshot.encode().unwrap())
        };
        assert!(restore(valid.clone()).is_ok());
        let mutations: &[Mutation<StreamsSnapshot>] = &[
            ("owner decided after the snapshot", |snapshot| {
                snapshot_assignment(snapshot, 0)
                    .owner
                    .as_mut()
                    .unwrap()
                    .generation = INTENT_OP + 1;
            }),
            ("pending owner minted below its op", |snapshot| {
                snapshot_assignment(snapshot, 1)
                    .pending
                    .as_mut()
                    .unwrap()
                    .owner
                    .generation = OWNER_OP - 1;
            }),
            ("pending owner minted above its op", |snapshot| {
                snapshot_assignment(snapshot, 1)
                    .pending
                    .as_mut()
                    .unwrap()
                    .owner
                    .generation = OWNER_OP + 1;
            }),
            ("deletion fence below its op", |snapshot| {
                snapshot_deletion_fence(snapshot).owner.generation = INTENT_OP - 1;
            }),
            ("deletion fence above its op", |snapshot| {
                snapshot_deletion_fence(snapshot).owner.generation = INTENT_OP + 1;
            }),
        ];
        for (label, mutate) in mutations {
            let mut invalid = valid.clone();
            mutate(&mut invalid);
            assert!(restore(invalid).is_err(), "{label}");
        }
    }

    /// Each row breaks one rule that no other rule of the check covers, so
    /// the check must reject it by that rule alone.
    #[test]
    fn given_one_broken_ownership_rule_when_validating_history_should_reject() {
        const OWNER_OP: u64 = INTENT_OP - 1;
        let valid = pending_owned_group_deletion(OWNER_OP).to_snapshot();
        assert!(valid.validate_ownership_history(INTENT_OP).is_ok());
        let mutations: &[Mutation<StreamsSnapshot>] = &[
            ("group id differs from its key", |snapshot| {
                snapshot_group(snapshot).id += 1;
            }),
            ("members without assignments", |snapshot| {
                snapshot_group(snapshot).assignments.clear();
            }),
            ("member without a client", |snapshot| {
                let group = snapshot_group(snapshot);
                let mut member = group.members[0].1.clone();
                member.client_id = 0;
                group.members.push((1, member));
            }),
            ("installed owner without a client", |snapshot| {
                let mut owner = snapshot_assignment(snapshot, 0).owner.unwrap();
                owner.client_id = 0;
                owner.generation = OWNER_OP - 1;
                snapshot_assignment(snapshot, 1).owner = Some(owner);
            }),
            ("pending owner minted above the snapshot", |snapshot| {
                let pending = snapshot_assignment(snapshot, 1).pending.as_mut().unwrap();
                pending.metadata_op = INTENT_OP + 1;
                pending.owner.generation = INTENT_OP + 1;
            }),
            ("lifecycle context names another op", |snapshot| {
                let intent = snapshot.lifecycle_intents.get_mut(&INTENT_OP).unwrap();
                intent.context.metadata_op = INTENT_OP + 1;
            }),
            ("deletion fence installed at another op", |snapshot| {
                snapshot_deletion_fence(snapshot).metadata_op = INTENT_OP + 1;
            }),
            ("installed owner without a session", |snapshot| {
                let mut owner = snapshot_assignment(snapshot, 0).owner.unwrap();
                owner.session = 0;
                owner.generation = OWNER_OP - 1;
                snapshot_assignment(snapshot, 1).owner = Some(owner);
            }),
            ("lifecycle intent above the snapshot", |snapshot| {
                let mut intent = snapshot.lifecycle_intents.remove(&INTENT_OP).unwrap();
                intent.context.metadata_op = INTENT_OP + 1;
                for target in &mut intent.partitions {
                    if let LifecycleFence::Owner(installation) = &mut target.fence {
                        installation.metadata_op = INTENT_OP + 1;
                        installation.owner.generation = INTENT_OP + 1;
                    }
                }
                snapshot.lifecycle_intents.insert(INTENT_OP + 1, intent);
            }),
            ("deletion fence naming an owner", |snapshot| {
                let owner = snapshot_assignment(snapshot, 0).owner.unwrap();
                let fence = &mut snapshot_deletion_fence(snapshot).owner;
                fence.client_id = owner.client_id;
                fence.session = owner.session;
            }),
        ];
        for (label, mutate) in mutations {
            let mut invalid = valid.clone();
            mutate(&mut invalid);
            assert!(
                invalid.validate_ownership_history(INTENT_OP).is_err(),
                "{label}"
            );
        }
    }

    #[test]
    fn given_an_owner_awaiting_a_newer_pending_owner_when_validating_history_should_accept() {
        let mut snapshot = pending_owned_group_deletion(INTENT_OP - 1).to_snapshot();
        let mut owner = snapshot_assignment(&mut snapshot, 0).owner.unwrap();
        owner.generation -= 1;
        snapshot_assignment(&mut snapshot, 1).owner = Some(owner);
        assert!(snapshot.validate_ownership_history(INTENT_OP).is_ok());
    }

    #[test]
    fn given_invalid_lifecycle_snapshot_when_restoring_should_reject_without_mutating_state() {
        let streams = streams();
        assert_eq!(
            apply(
                &streams,
                Operation::DeleteTopic,
                &DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                },
                context()
            )
            .code,
            0
        );
        let valid = streams.to_snapshot();
        let mutations: &[Mutation<LifecycleIntent>] = &[
            ("missing partition", |intent| {
                intent.partitions.pop();
            }),
            ("duplicate partition", |intent| {
                intent.partitions.push(intent.partitions[0].clone());
            }),
            ("wrong scope", |intent| {
                intent.topic_id = Some(7);
            }),
            ("zero completion", |intent| {
                intent.partitions[0].partition_op = Some(0);
            }),
            ("false completion", |intent| {
                for partition in &mut intent.partitions {
                    partition.partition_op = Some(1);
                }
            }),
            ("wrong history", |intent| {
                if let LifecycleFence::History(transition) = &mut intent.partitions[0].fence {
                    transition.incarnation += 1;
                }
            }),
        ];
        for (label, mutate) in mutations {
            let mut invalid = valid.clone();
            mutate(invalid.lifecycle_intents.get_mut(&INTENT_OP).unwrap());
            let mut snapshot = crate::stm::snapshot::MetadataSnapshot::new(INTENT_OP);
            snapshot.streams = Some(invalid);
            let encoded = snapshot.encode().unwrap();
            assert!(
                crate::stm::snapshot::MetadataSnapshot::decode(&encoded).is_err(),
                "{label}"
            );
            assert!(
                crate::stm::snapshot::RestoreSnapshotInPlace::restore_snapshot_in_place(
                    &streams, &snapshot
                )
                .is_err(),
                "{label}"
            );
            assert_eq!(
                rmp_serde::to_vec(&streams.to_snapshot()).unwrap(),
                rmp_serde::to_vec(&valid).unwrap(),
                "{label}"
            );
        }
    }

    #[test]
    fn given_invalid_owner_snapshot_when_restoring_should_reject_missing_or_unrelated_authority() {
        let streams = streams();
        let partitions = streams.read(|inner| inner.items[0].topics[0].partitions.clone());
        let mut group = ConsumerGroup::new(0, Arc::from("group"));
        let mut member = ConsumerGroupMember::new(0, 17);
        member.session = Some(5);
        group.members.insert(member);
        group.rebalance_members(&partitions, INTENT_OP, 100);
        let assignment = &group.assignments[&0];
        let pending = assignment.pending.unwrap();
        assert!(group.complete_revocation(
            0,
            &InstallConsumerGroupOwnerRequest {
                incarnation: assignment.incarnation,
                group_id: 0,
                owner: pending.owner,
                metadata_op: pending.metadata_op,
            },
            12
        ));
        let mut valid = streams.to_snapshot();
        let topic = &mut valid.items[0].1.topics[0].1;
        topic.next_consumer_group_id = 1;
        topic
            .consumer_groups
            .push((0, ConsumerGroupSnapshot::from_group(&group)));
        assert!(valid.validate_ownership_history(INTENT_OP).is_ok());
        for mutation in 0..4 {
            let mut invalid = valid.clone();
            let group = &mut invalid.items[0].1.topics[0].1.consumer_groups[0].1;
            match mutation {
                0 => {
                    group.assignments.remove(&1);
                }
                1 => {
                    group
                        .assignments
                        .get_mut(&0)
                        .unwrap()
                        .owner
                        .as_mut()
                        .unwrap()
                        .session += 1;
                }
                2 => {
                    group
                        .assignments
                        .get_mut(&1)
                        .unwrap()
                        .pending
                        .as_mut()
                        .unwrap()
                        .owner
                        .client_id += 1;
                }
                _ => {
                    group.members[0].1.session = None;
                }
            }
            let mut snapshot = crate::stm::snapshot::MetadataSnapshot::new(INTENT_OP);
            snapshot.streams = Some(invalid);
            assert!(
                crate::stm::snapshot::MetadataSnapshot::decode(&snapshot.encode().unwrap())
                    .is_err()
            );
        }
    }

    #[test]
    fn given_partial_delete_when_restored_should_retain_identity_and_wait_for_every_partition() {
        let streams = streams();
        let namespaces = [IggyNamespace::new(0, 0, 0), IggyNamespace::new(0, 0, 1)];
        let reply = apply(
            &streams,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
            context(),
        );
        assert_eq!(reply.code, 0);
        assert!(streams.lifecycle_pending(INTENT_OP));
        complete(&streams, 0, 12);
        for namespace in namespaces {
            assert!(streams.created_revision_for_namespace(namespace).is_some());
        }

        let snapshot = streams.to_snapshot();
        let encoded = rmp_serde::to_vec_named(&snapshot).unwrap();
        let restored = Streams::from_snapshot(rmp_serde::from_slice(&encoded).unwrap()).unwrap();
        let pending = restored.pending_lifecycles();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].context.client_id, 17);
        assert_eq!(pending[0].context.session, 5);
        assert_eq!(pending[0].context.request, 8);
        assert_eq!(pending[0].partitions[0].partition_op, Some(12));
        assert_eq!(pending[0].remaining_partitions, 1);
        complete(&restored, 0, 12);
        assert!(restored.lifecycle_pending(INTENT_OP));
        assert_eq!(restored.pending_lifecycles()[0].remaining_partitions, 1);
        for namespace in namespaces {
            assert!(restored.created_revision_for_namespace(namespace).is_some());
        }
        complete(&restored, 1, 23);
        assert!(!restored.lifecycle_pending(INTENT_OP));
        for namespace in namespaces {
            assert_eq!(restored.created_revision_for_namespace(namespace), None);
        }
    }

    #[test]
    fn given_restored_ownership_transitions_when_completed_should_retain_other_targets() {
        let streams = streams();
        let partitions = streams.read(|inner| inner.items[0].topics[0].partitions.clone());
        let mut snapshot = streams.to_snapshot();
        let topic = &mut snapshot.items[0].1.topics[0].1;
        for group_id in 0..2 {
            let mut group = ConsumerGroup::new(group_id, Arc::from(format!("group-{group_id}")));
            let mut member = ConsumerGroupMember::new(0, 17);
            member.session = Some(5);
            group.members.insert(member);
            group.rebalance_members(&partitions, INTENT_OP - 1, 100);
            topic
                .consumer_groups
                .push((group_id, ConsumerGroupSnapshot::from_group(&group)));
        }
        topic.next_consumer_group_id = 2;
        let encoded = rmp_serde::to_vec_named(&snapshot).unwrap();
        let restored = Streams::from_snapshot(rmp_serde::from_slice(&encoded).unwrap()).unwrap();
        let pending = restored.consumer_group_pending_revocations();
        assert_eq!(pending.len(), 4);
        let target = pending[0];
        let completion = CompleteConsumerGroupRevocationRequest {
            stream_id: WireIdentifier::numeric(target.stream_id),
            topic_id: WireIdentifier::numeric(target.topic_id),
            partition_id: target.partition_id,
            installation: target.installation,
            partition_op: 12,
        };
        assert_eq!(
            apply(
                &restored,
                Operation::CompleteConsumerGroupRevocation,
                &completion,
                context()
            )
            .code,
            0
        );
        let remaining = restored.consumer_group_pending_revocations();
        assert_eq!(remaining.len(), 3);
        assert!(
            !remaining
                .iter()
                .any(|transition| transition.partition_id == target.partition_id
                    && transition.installation.group_id == target.installation.group_id)
        );
        assert_eq!(
            apply(
                &restored,
                Operation::CompleteConsumerGroupRevocation,
                &completion,
                context()
            )
            .code,
            0
        );
        assert_eq!(restored.consumer_group_pending_revocations().len(), 3);
        let encoded = rmp_serde::to_vec_named(&restored.to_snapshot()).unwrap();
        let restored = Streams::from_snapshot(rmp_serde::from_slice(&encoded).unwrap()).unwrap();
        assert_eq!(restored.consumer_group_pending_revocations().len(), 3);
    }

    /// Each of three members owns one partition. While the deletion of the last
    /// partition waits, a logout moves partition 1 to another member, and that
    /// owner installs. The finalization moves partition 1 again, and a
    /// partition ignores an install below its installed generation.
    #[test]
    fn given_owner_installed_during_partition_deletion_when_finalizing_should_decide_above_it() {
        const OWNER_OP: u64 = 10;
        const LOGOUT_OP: u64 = INTENT_OP + 1;
        let streams: Streams = StreamsInner::new().into();
        streams.seed_namespace(IggyNamespace::new(0, 0, 2), 3, 0);
        let partitions = streams.read(|inner| inner.items[0].topics[0].partitions.clone());
        let mut group = ConsumerGroup::new(0, Arc::from("group"));
        for (member_id, client_id, session) in [(0, 17, 5), (1, 18, 6), (2, 19, 7)] {
            let mut member = ConsumerGroupMember::new(member_id, client_id);
            member.session = Some(session);
            group.members.insert(member);
        }
        group.rebalance_members(&partitions, OWNER_OP, 100);
        for partition in &partitions {
            let assignment = &group.assignments[&partition.id];
            let pending = assignment.pending.unwrap();
            let installation = InstallConsumerGroupOwnerRequest {
                incarnation: assignment.incarnation,
                group_id: 0,
                owner: pending.owner,
                metadata_op: pending.metadata_op,
            };
            assert!(group.complete_revocation(partition.id, &installation, 12));
        }
        let mut snapshot = streams.to_snapshot();
        let topic = &mut snapshot.items[0].1.topics[0].1;
        topic.next_consumer_group_id = 1;
        topic
            .consumer_groups
            .push((0, ConsumerGroupSnapshot::from_group(&group)));
        let streams = Streams::from_snapshot(snapshot).unwrap();
        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        assert_eq!(
            apply(&streams, Operation::DeletePartitions, &delete, context()).code,
            0
        );
        assert!(streams.lifecycle_pending(INTENT_OP));

        streams.remove_consumer_group_member(18, IggyTimestamp::default(), LOGOUT_OP, None);
        let moved = streams.consumer_group_pending_revocations();
        assert_eq!(moved.len(), 1);
        assert_eq!(moved[0].partition_id, 1);
        assert_eq!(moved[0].installation.owner.client_id, 17);
        assert_eq!(moved[0].installation.owner.generation, LOGOUT_OP);
        let install = CompleteConsumerGroupRevocationRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 1,
            installation: moved[0].installation,
            partition_op: 13,
        };
        assert_eq!(
            apply(
                &streams,
                Operation::CompleteConsumerGroupRevocation,
                &install,
                ApplyContext {
                    metadata_op: LOGOUT_OP + 1,
                    ..context()
                },
            )
            .code,
            0
        );

        complete(&streams, 2, 14);
        assert!(!streams.lifecycle_pending(INTENT_OP));
        let decided = streams.consumer_group_pending_revocations();
        assert_eq!(decided.len(), 1);
        assert_eq!(decided[0].partition_id, 1);
        assert_eq!(decided[0].installation.owner.client_id, 19);
        assert!(
            decided[0].installation.owner.generation > LOGOUT_OP,
            "generation {} must outrank the installed owner from op {LOGOUT_OP}",
            decided[0].installation.owner.generation
        );
    }

    #[test]
    fn given_pending_lifecycle_when_preflighting_generic_patch_should_gate_like_the_scope() {
        let streams = streams();
        streams.seed_namespace(IggyNamespace::new(0, 1, 0), 3, 0);
        streams.seed_namespace(IggyNamespace::new(1, 0, 0), 4, 0);
        assert_eq!(
            apply(
                &streams,
                Operation::DeleteTopic,
                &DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                },
                context()
            )
            .code,
            0
        );
        assert!(streams.lifecycle_pending(INTENT_OP));
        let blocked = |target| {
            let body = UpdateResourceRequest {
                target,
                reset: WireResetKeys::try_from(vec![WireName::new("message_expiry").unwrap()])
                    .unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes();
            streams.request_lifecycle_blocked(Operation::UpdateResource, &body)
        };
        let topic = |topic_id| ResourceTarget::Topic {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
        };
        let stream = |stream_id| ResourceTarget::Stream {
            stream_id: WireIdentifier::numeric(stream_id),
        };

        assert!(blocked(topic(0)));
        assert!(!blocked(topic(1)));
        // A stream patch waits for every intent in its stream, as the
        // per-stream update it replaces did.
        assert!(blocked(stream(0)));
        assert!(!blocked(stream(1)));
        // A user identifier that names stream 0 if the gate read an identifier
        // at byte 0 instead of the scope.
        assert!(!blocked(ResourceTarget::User {
            user_id: WireIdentifier::numeric(0),
        }));
    }

    #[test]
    fn given_pending_group_deletion_when_other_consumers_arrive_should_isolate_the_group() {
        let streams = streams();
        let partitions = streams.read(|inner| inner.items[0].topics[0].partitions.clone());
        let mut snapshot = streams.to_snapshot();
        let topic = &mut snapshot.items[0].1.topics[0].1;
        for group_id in 0..2 {
            let mut group = ConsumerGroup::new(group_id, Arc::from(format!("group-{group_id}")));
            group.rebalance_members(&partitions, INTENT_OP - 1, 100);
            topic
                .consumer_groups
                .push((group_id, ConsumerGroupSnapshot::from_group(&group)));
        }
        topic.next_consumer_group_id = 2;
        let streams = Streams::from_snapshot(snapshot).unwrap();
        assert_eq!(
            apply(
                &streams,
                Operation::DeleteConsumerGroup,
                &DeleteConsumerGroupRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    group_id: WireIdentifier::numeric(0),
                },
                context()
            )
            .code,
            0
        );
        assert!(streams.lifecycle_pending(INTENT_OP));
        assert!(streams.read(|inner| inner.lifecycle_blocks_consumer(0, 0, Some(0))));
        assert!(!streams.read(|inner| inner.lifecycle_blocks_consumer(0, 0, Some(1))));
        assert!(!streams.read(|inner| inner.lifecycle_blocks_consumer(0, 0, None)));
        for group_id in 0..2 {
            let request = JoinConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(group_id),
            };
            assert_eq!(
                streams
                    .request_lifecycle_blocked(Operation::JoinConsumerGroup, &request.to_bytes()),
                group_id == 0
            );
        }
        assert!(!streams.request_lifecycle_blocked(Operation::SendMessages, &[]));
        assert!(
            !streams.request_lifecycle_blocked(
                Operation::DeleteTopic,
                &DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                }
                .to_bytes()
            ),
            "a topic delete takes the group deletion over"
        );
        complete(&streams, 0, 12);
        assert!(streams.read(|inner| inner.lifecycle_blocks_consumer(0, 0, Some(0))));
        complete(&streams, 1, 23);
        assert!(!streams.read(|inner| inner.lifecycle_blocks_consumer(0, 0, Some(0))));
        assert!(!streams.lifecycle_pending(INTENT_OP));
        assert_eq!(
            streams.read(|inner| inner.items[0].topics[0]
                .consumer_groups
                .keys()
                .copied()
                .collect::<Vec<_>>()),
            vec![1]
        );
    }

    #[test]
    fn given_a_pending_delete_when_asked_for_a_group_should_tell_only_the_deletion_of_that_group() {
        let streams = pending_owned_group_deletion(INTENT_OP - 1);
        let zero = WireIdentifier::numeric(0);
        let at = |metadata_op| ApplyContext {
            metadata_op,
            ..context()
        };
        let created = apply(
            &streams,
            Operation::CreateConsumerGroup,
            &CreateConsumerGroupRequest {
                stream_id: zero.clone(),
                topic_id: zero.clone(),
                name: WireName::new("another-group").unwrap(),
            },
            at(INTENT_OP + 1),
        );
        assert_eq!(created.code, 0);
        let resolve =
            |group: &WireIdentifier| streams.resolve_group_and_deletion(&zero, &zero, group);

        assert_eq!(
            resolve(&WireIdentifier::named("group").unwrap()),
            Some((0, true))
        );
        assert_eq!(resolve(&zero), Some((0, true)));
        assert_eq!(
            resolve(&WireIdentifier::named("another-group").unwrap()),
            Some((1, false))
        );
        assert_eq!(resolve(&WireIdentifier::numeric(2)), None);

        let taken_over = apply(
            &streams,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: zero.clone(),
                topic_id: zero.clone(),
            },
            at(INTENT_OP + 2),
        );
        assert_eq!(taken_over.code, 0);
        assert!(streams.lifecycle_pending(INTENT_OP + 2));
        assert_eq!(
            resolve(&zero),
            Some((0, false)),
            "the offsets of the group go with the topic, whose delete does not count"
        );
    }

    #[test]
    fn given_pending_delete_when_conflicting_delete_arrives_should_retain_retirement_coverage() {
        let streams = streams();
        let namespace = IggyNamespace::new(0, 0, 0);
        let incarnation = streams.created_revision_for_namespace(namespace).unwrap();
        let reply = apply(
            &streams,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
            context(),
        );
        assert_eq!(reply.code, 0);
        complete(&streams, 0, 12);
        assert_eq!(
            streams.created_revision_for_namespace(namespace),
            Some(incarnation)
        );
        let conflict = apply(
            &streams,
            Operation::DeletePartitions,
            &DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            ApplyContext {
                metadata_op: 60,
                ..context()
            },
        );
        assert_eq!(conflict.code, IggyError::LifecycleBusy.as_code());
        assert_eq!(streams.pending_lifecycles().len(), 1);
        complete(&streams, 1, 23);
        assert_eq!(streams.created_revision_for_namespace(namespace), None);
        streams.seed_namespace(namespace, 3, 0);
        assert!(streams.created_revision_for_namespace(namespace).unwrap() > incarnation);
    }

    #[test]
    fn given_pending_intent_when_topic_is_created_should_admit_and_apply_alike() {
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("other").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        };
        for stream_wide in [false, true] {
            let streams = streams();
            let intent = if stream_wide {
                apply(
                    &streams,
                    Operation::DeleteStream,
                    &DeleteStreamRequest {
                        stream_id: WireIdentifier::numeric(0),
                    },
                    context(),
                )
            } else {
                apply(
                    &streams,
                    Operation::DeleteTopic,
                    &DeleteTopicRequest {
                        stream_id: WireIdentifier::numeric(0),
                        topic_id: WireIdentifier::numeric(0),
                    },
                    context(),
                )
            };
            assert_eq!(intent.code, 0);
            assert!(streams.lifecycle_pending(INTENT_OP));
            assert_eq!(
                streams.request_lifecycle_blocked(
                    Operation::CreateTopic,
                    &create_topic.request.to_bytes()
                ),
                stream_wide,
                "admission, stream_wide={stream_wide}"
            );
            let created = apply(
                &streams,
                Operation::CreateTopicWithAssignments,
                &create_topic,
                ApplyContext {
                    metadata_op: INTENT_OP + 10,
                    ..context()
                },
            );
            let expected = if stream_wide {
                IggyError::LifecycleBusy.as_code()
            } else {
                0
            };
            assert_eq!(created.code, expected, "apply, stream_wide={stream_wide}");
        }
    }

    #[test]
    fn given_group_deletion_when_lifecycle_completes_should_label_catalog_with_completion_op() {
        const DELETED_CREATE_OP: u64 = 10;
        const SIBLING_CREATE_OP: u64 = 20;
        const REMOVAL_OP: u64 = INTENT_OP + 2;
        let streams = streams();
        let catalog = |streams: &Streams| {
            streams.read(|inner| {
                let topic = &inner.items[0].topics[0];
                let mut live: Vec<u64> = topic.consumer_groups.keys().copied().collect();
                live.sort_unstable();
                (
                    topic.consumer_group_catalog_op,
                    topic.next_consumer_group_id,
                    live,
                )
            })
        };
        for (name, metadata_op) in [
            ("deleted", DELETED_CREATE_OP),
            ("sibling", SIBLING_CREATE_OP),
        ] {
            let request = CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new(name).unwrap(),
            };
            let context = ApplyContext {
                metadata_op,
                ..context()
            };
            let reply = apply(&streams, Operation::CreateConsumerGroup, &request, context);
            assert_eq!(reply.code, 0);
        }
        assert_eq!(catalog(&streams), (SIBLING_CREATE_OP, 2, vec![0, 1]));
        let reply = apply(
            &streams,
            Operation::DeleteConsumerGroup,
            &DeleteConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
            },
            context(),
        );
        assert_eq!(reply.code, 0);
        complete(&streams, 0, 12);
        assert_eq!(
            catalog(&streams),
            (SIBLING_CREATE_OP, 2, vec![0, 1]),
            "a pending deletion keeps the group and its label"
        );
        complete(&streams, 1, 23);
        assert_eq!(catalog(&streams), (REMOVAL_OP, 2, vec![1]));

        let mut snapshot = crate::stm::snapshot::MetadataSnapshot::new(REMOVAL_OP);
        snapshot.streams = Some(streams.to_snapshot());
        let decoded =
            crate::stm::snapshot::MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let restored = Streams::from_snapshot(decoded.streams.unwrap()).unwrap();
        assert_eq!(catalog(&restored), (REMOVAL_OP, 2, vec![1]));
    }

    /// A group deletion can wait forever on a partition that cannot elect, so
    /// it must not keep its topic from being deleted: the topic delete takes
    /// it over and removes the group with the topic.
    #[test]
    fn given_a_pending_group_deletion_when_preflighting_its_stream_should_admit_only_the_delete() {
        let streams = pending_owned_group_deletion(INTENT_OP - 1);
        let delete = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        };
        let patch = UpdateResourceRequest {
            target: ResourceTarget::Stream {
                stream_id: WireIdentifier::numeric(0),
            },
            reset: WireResetKeys::try_from(vec![WireName::new("message_expiry").unwrap()]).unwrap(),
            options: WireOptions::empty(),
        };

        assert!(!streams.request_lifecycle_blocked(Operation::DeleteStream, &delete.to_bytes()));
        assert!(streams.request_lifecycle_blocked(Operation::UpdateResource, &patch.to_bytes()));
    }

    #[test]
    fn given_no_intent_or_only_completed_ones_when_asking_for_pending_lifecycles_should_find_none()
    {
        let streams = streams();
        assert!(!streams.has_pending_lifecycles());
        let reply = apply(
            &streams,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
            context(),
        );
        assert_eq!(reply.code, 0);
        assert!(streams.has_pending_lifecycles());

        complete(&streams, 0, 7);
        complete(&streams, 1, 7);
        assert!(!streams.has_pending_lifecycles());
    }

    #[test]
    fn given_a_pending_group_deletion_when_deleting_its_topic_should_take_it_over() {
        const TOPIC_DELETE_OP: u64 = INTENT_OP + 10;
        let streams = pending_owned_group_deletion(INTENT_OP - 1);
        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        assert!(!streams.request_lifecycle_blocked(Operation::DeleteTopic, &delete.to_bytes()));
        let create_partitions =
            iggy_binary_protocol::requests::partitions::CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            };
        assert!(
            streams.request_lifecycle_blocked(
                Operation::CreatePartitions,
                &create_partitions.to_bytes()
            ),
            "only a delete of the scope takes a group deletion over"
        );

        let refused = apply(
            &streams,
            Operation::DeleteTopic,
            &delete,
            ApplyContext {
                metadata_op: 0,
                ..context()
            },
        );
        assert_eq!(refused.code, IggyError::InvalidCommand.as_code());
        assert!(
            streams.lifecycle_pending(INTENT_OP),
            "a refused delete leaves the group deletion in place"
        );

        let reply = apply(
            &streams,
            Operation::DeleteTopic,
            &delete,
            ApplyContext {
                metadata_op: TOPIC_DELETE_OP,
                ..context()
            },
        );
        assert_eq!(reply.code, 0);
        assert!(
            !streams.lifecycle_pending(INTENT_OP),
            "no completion is relayed for a taken-over group deletion"
        );
        assert!(streams.lifecycle_pending(TOPIC_DELETE_OP));
        let group_delete = DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
        }
        .to_bytes();
        assert!(
            streams.lifecycle_reply_pending(
                INTENT_OP,
                Operation::DeleteConsumerGroup,
                &group_delete
            ),
            "the group delete's reply waits for the topic delete that took it over"
        );

        for (partition_id, metadata_op) in [(0, TOPIC_DELETE_OP + 1), (1, TOPIC_DELETE_OP + 2)] {
            let reply = apply(
                &streams,
                Operation::CompleteLifecycle,
                &CompleteLifecycleRequest::new(
                    TOPIC_DELETE_OP,
                    0,
                    vec![completion(partition_id, 3)],
                )
                .unwrap(),
                ApplyContext {
                    metadata_op,
                    ..ApplyContext::default()
                },
            );
            assert_eq!(reply.code, 0);
        }
        assert!(!streams.lifecycle_pending(TOPIC_DELETE_OP));
        assert!(streams.read(|inner| inner.items[0].topics.is_empty()));
        assert!(!streams.lifecycle_reply_pending(
            INTENT_OP,
            Operation::DeleteConsumerGroup,
            &group_delete
        ));
    }

    /// Only a stream or topic delete takes a group deletion over. A group
    /// recreated under the name of a completed deletion does not hold that
    /// deletion's reply while a partition delete is pending.
    #[test]
    fn given_a_recreated_group_when_its_partitions_are_being_deleted_should_not_hold_the_completed_reply()
     {
        let streams = pending_owned_group_deletion(INTENT_OP - 1);
        let group_delete = DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::named("group").unwrap(),
        }
        .to_bytes();
        complete(&streams, 0, 3);
        complete(&streams, 1, 3);
        assert!(!streams.lifecycle_reply_pending(
            INTENT_OP,
            Operation::DeleteConsumerGroup,
            &group_delete
        ));
        let reply = apply(
            &streams,
            Operation::CreateConsumerGroup,
            &CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("group").unwrap(),
            },
            ApplyContext {
                metadata_op: INTENT_OP + 5,
                ..context()
            },
        );
        assert_eq!(reply.code, 0);

        let reply = apply(
            &streams,
            Operation::DeletePartitions,
            &DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            ApplyContext {
                metadata_op: INTENT_OP + 10,
                ..context()
            },
        );
        assert_eq!(reply.code, 0);
        assert!(streams.lifecycle_pending(INTENT_OP + 10));
        assert!(!streams.lifecycle_reply_pending(
            INTENT_OP,
            Operation::DeleteConsumerGroup,
            &group_delete
        ));
    }

    #[test]
    fn given_a_member_retirement_when_completing_should_record_it_and_leave_the_target_pending() {
        assert_eq!(retiring_member(retired_member_op(5)), Some(5));
        assert_eq!(retiring_member(RETIRED_PARTITION_OP), None);
        assert_eq!(retiring_member(12), None);
        // `retired_members` is a u32 mask, so node 31 is the last one it holds.
        assert_eq!(retiring_member(u64::MAX - 32), Some(31));
        assert_eq!(retiring_member(u64::MAX - 33), None);
        let streams = streams();
        let reply = apply(
            &streams,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
            context(),
        );
        assert_eq!(reply.code, 0);
        let retire = |streams: &Streams, metadata_op| {
            complete_batch(
                streams,
                vec![completion(0, retired_member_op(2))],
                metadata_op,
            )
            .code
        };
        assert_eq!(retire(&streams, INTENT_OP + 1), 0);
        assert_eq!(
            retire(&streams, INTENT_OP + 2),
            0,
            "a repeated report changes nothing"
        );
        let retired =
            |streams: &Streams| streams.pending_lifecycles()[0].partitions[0].retired_members;
        assert_eq!(retired(&streams), 1 << 2);
        assert!(
            streams.lifecycle_pending(INTENT_OP),
            "a retirement completes no target"
        );

        let mut snapshot = crate::stm::snapshot::MetadataSnapshot::new(INTENT_OP + 2);
        snapshot.streams = Some(streams.to_snapshot());
        let decoded =
            crate::stm::snapshot::MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let restored = Streams::from_snapshot(decoded.streams.unwrap()).unwrap();
        assert_eq!(retired(&restored), 1 << 2);

        for (partition_id, partition_op, metadata_op) in [
            (0, RETIRED_PARTITION_OP, INTENT_OP + 3),
            (1, 7, INTENT_OP + 4),
        ] {
            let reply = complete_batch(
                &streams,
                vec![completion(partition_id, partition_op)],
                metadata_op,
            );
            assert_eq!(reply.code, 0);
        }
        assert!(!streams.lifecycle_pending(INTENT_OP));
    }

    #[test]
    fn given_a_group_deletion_when_a_member_reports_retiring_its_copy_should_refuse() {
        let streams = pending_owned_group_deletion(INTENT_OP - 1);
        let reply = complete_batch(
            &streams,
            vec![completion(0, retired_member_op(1))],
            INTENT_OP + 1,
        );
        assert_eq!(reply.code, IggyError::InvalidCommand.as_code());
        assert_eq!(
            streams.pending_lifecycles()[0].partitions[0].retired_members,
            0
        );
    }

    #[test]
    fn given_completion_batch_when_decoding_should_accept_only_canonical_batches() {
        let batch =
            CompleteLifecycleRequest::new(INTENT_OP, 3, vec![completion(0, 12), completion(1, 23)])
                .unwrap();
        let decoded = CompleteLifecycleRequest::decode_from(&batch.to_bytes()).unwrap();
        assert_eq!((decoded.metadata_op, decoded.stream_id), (INTENT_OP, 3));
        assert_eq!(
            decoded.completions(),
            [completion(0, 12), completion(1, 23)]
        );

        let encode = |metadata_op: u64, completions: &[LifecycleCompletion]| {
            let mut buf = BytesMut::new();
            buf.put_u64_le(metadata_op);
            buf.put_u32_le(0);
            buf.put_u32_le(u32::try_from(completions.len()).unwrap());
            for completion in completions {
                buf.put_u32_le(completion.topic_id);
                buf.put_u32_le(completion.partition_id);
                buf.put_u64_le(completion.partition_op);
            }
            buf.freeze()
        };
        let oversized: Vec<_> = (0..=LIFECYCLE_COMPLETIONS_MAX)
            .map(|id| completion(u32::try_from(id).unwrap(), 1))
            .collect();
        let encoded = batch.to_bytes();
        let mut trailing = BytesMut::from(&encoded[..]);
        trailing.put_u8(0);
        for (label, body) in [
            ("empty", encode(INTENT_OP, &[])),
            (
                "unordered",
                encode(INTENT_OP, &[completion(1, 23), completion(0, 12)]),
            ),
            (
                "duplicate",
                encode(INTENT_OP, &[completion(0, 12), completion(0, 12)]),
            ),
            ("zero partition op", encode(INTENT_OP, &[completion(0, 0)])),
            ("zero metadata op", encode(0, &[completion(0, 12)])),
            ("oversized", encode(INTENT_OP, &oversized)),
            ("truncated", encoded.slice(..encoded.len() - 1)),
            ("trailing", trailing.freeze()),
        ] {
            assert!(
                CompleteLifecycleRequest::decode_from(&body).is_err(),
                "{label}"
            );
        }
    }

    #[test]
    fn given_batch_with_invalid_completion_when_applied_should_record_nothing() {
        let streams = streams();
        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        assert_eq!(
            apply(&streams, Operation::DeleteTopic, &delete, context()).code,
            0
        );
        complete(&streams, 0, 12);
        for (offset, label, completions) in [
            (
                2,
                "unknown target",
                vec![completion(1, 23), completion(7, 1)],
            ),
            (
                3,
                "conflicting op",
                vec![completion(0, 13), completion(1, 23)],
            ),
        ] {
            let reply = complete_batch(&streams, completions, INTENT_OP + offset);
            assert_eq!(reply.code, IggyError::InvalidCommand.as_code(), "{label}");
            let pending = streams.pending_lifecycles();
            assert_eq!(pending[0].partitions[1].partition_op, None, "{label}");
            assert_eq!(pending[0].remaining_partitions, 1, "{label}");
        }

        let reply = complete_batch(
            &streams,
            vec![completion(0, 12), completion(1, 23)],
            INTENT_OP + 4,
        );
        assert_eq!(reply.code, 0);
        assert!(!streams.lifecycle_pending(INTENT_OP));
        for partition_id in 0..2 {
            let namespace = IggyNamespace::new(0, 0, partition_id);
            assert_eq!(streams.created_revision_for_namespace(namespace), None);
        }
    }

    /// The group cannot vanish while its deletion is pending, so the test
    /// removes it from the state directly to make the finalization fail.
    #[test]
    fn given_failing_finalization_when_batch_completes_should_reopen_every_recorded_target() {
        let streams = streams();
        let create = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: WireName::new("group").unwrap(),
        };
        let create_context = ApplyContext {
            metadata_op: INTENT_OP - 1,
            ..context()
        };
        let reply = apply(
            &streams,
            Operation::CreateConsumerGroup,
            &create,
            create_context,
        );
        assert_eq!(reply.code, 0);
        let delete = DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
        };
        let reply = apply(&streams, Operation::DeleteConsumerGroup, &delete, context());
        assert_eq!(reply.code, 0);
        let mut inner = StreamsInner::inner_from_snapshot(streams.to_snapshot(), Arc::default());
        inner.items.make_mut(0, WITHOUT_OP).unwrap().topics[0]
            .consumer_groups
            .remove(&0);

        let batch =
            CompleteLifecycleRequest::new(INTENT_OP, 0, vec![completion(0, 12), completion(1, 23)])
                .unwrap();
        assert_ne!(batch.apply(&mut inner, IggyTimestamp::now()).code, 0);
        let intent = &inner.lifecycle_intents[&INTENT_OP];
        assert!(
            intent
                .partitions
                .iter()
                .all(|target| target.partition_op.is_none())
        );
        assert_eq!(intent.remaining_partitions, 2);
    }

    #[test]
    fn given_lifecycle_changes_when_applied_should_keep_scope_index_exact() {
        const STREAM_DELETE_OP: u64 = INTENT_OP + 10;
        let streams = streams();
        streams.seed_namespace(IggyNamespace::new(1, 0, 0), 3, 0);
        let create = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: WireName::new("group").unwrap(),
        };
        let create_context = ApplyContext {
            metadata_op: INTENT_OP - 1,
            ..context()
        };
        let reply = apply(
            &streams,
            Operation::CreateConsumerGroup,
            &create,
            create_context,
        );
        assert_eq!(reply.code, 0);
        let delete_group = DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
        };
        let reply = apply(
            &streams,
            Operation::DeleteConsumerGroup,
            &delete_group,
            context(),
        );
        assert_eq!(reply.code, 0);
        let delete_stream = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(1),
        };
        let stream_context = ApplyContext {
            metadata_op: STREAM_DELETE_OP,
            ..context()
        };
        let reply = apply(
            &streams,
            Operation::DeleteStream,
            &delete_stream,
            stream_context,
        );
        assert_eq!(reply.code, 0);
        let scopes = |streams: &Streams| streams.read(|inner| inner.lifecycle_scopes.clone());
        let both = BTreeSet::from([(0, Some(0), INTENT_OP), (1, None, STREAM_DELETE_OP)]);
        assert_eq!(scopes(&streams), both, "begin");

        complete(&streams, 0, 12);
        assert_eq!(scopes(&streams), both, "partial completion");

        let mut restored = StreamsInner::inner_from_snapshot(streams.to_snapshot(), Arc::default());
        assert_eq!(restored.lifecycle_scopes, both, "restore");

        // The group cannot vanish while its deletion is pending, so the test
        // removes it directly to make the finalization fail and reopen.
        restored.items.make_mut(0, WITHOUT_OP).unwrap().topics[0]
            .consumer_groups
            .remove(&0);
        let last = CompleteLifecycleRequest::new(INTENT_OP, 0, vec![completion(1, 23)]).unwrap();
        assert_ne!(last.apply(&mut restored, IggyTimestamp::now()).code, 0);
        assert_eq!(restored.lifecycle_scopes, both, "reopen");
        assert!(restored.lifecycle_blocks_consumer(0, 0, Some(0)));

        complete(&streams, 1, 23);
        let remaining = BTreeSet::from([(1, None, STREAM_DELETE_OP)]);
        assert_eq!(scopes(&streams), remaining, "final completion");

        let mut reused = StreamsInner::inner_from_snapshot(streams.to_snapshot(), Arc::default());
        let mut replacement = reused.lifecycle_intents[&STREAM_DELETE_OP].clone();
        replacement.stream_id = 0;
        replacement.topic_id = Some(0);
        reused.insert_lifecycle(replacement);
        assert_eq!(
            reused.lifecycle_scopes,
            BTreeSet::from([(0, Some(0), STREAM_DELETE_OP)]),
            "reused op"
        );
    }

    #[test]
    fn given_intents_in_other_scopes_when_querying_one_stream_should_find_only_its_blockers() {
        const TOPIC_ONE_OP: u64 = INTENT_OP;
        const TOPIC_TWO_OP: u64 = INTENT_OP + 1;
        const OTHER_TOPIC_OP: u64 = INTENT_OP + 2;
        const STREAM_OP: u64 = INTENT_OP + 3;
        let streams = streams();
        streams.seed_namespace(IggyNamespace::new(0, 1, 0), 3, 0);
        streams.seed_namespace(IggyNamespace::new(0, 2, 0), 4, 0);
        streams.seed_namespace(IggyNamespace::new(1, 0, 0), 5, 0);
        streams.seed_namespace(IggyNamespace::new(2, 0, 0), 6, 0);
        for (op, stream_id, topic_id) in [
            (TOPIC_ONE_OP, 0, 1),
            (TOPIC_TWO_OP, 0, 2),
            (OTHER_TOPIC_OP, 2, 0),
        ] {
            let request = DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                topic_id: WireIdentifier::numeric(topic_id),
            };
            let context = ApplyContext {
                metadata_op: op,
                ..context()
            };
            let reply = apply(&streams, Operation::DeleteTopic, &request, context);
            assert_eq!(reply.code, 0, "op {op}");
        }
        let request = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(1),
        };
        let context = ApplyContext {
            metadata_op: STREAM_OP,
            ..context()
        };
        let reply = apply(&streams, Operation::DeleteStream, &request, context);
        assert_eq!(reply.code, 0);

        let blockers = |inner: &StreamsInner, stream_id, topic_id| {
            inner
                .lifecycle_blockers(stream_id, topic_id)
                .map(|intent| intent.context.metadata_op)
                .collect::<Vec<_>>()
        };
        let cases = [
            (0, Some(0), vec![]),
            (0, Some(1), vec![TOPIC_ONE_OP]),
            (0, Some(2), vec![TOPIC_TWO_OP]),
            (0, None, vec![TOPIC_ONE_OP, TOPIC_TWO_OP]),
            (1, Some(0), vec![STREAM_OP]),
            (1, None, vec![STREAM_OP]),
            (2, Some(0), vec![OTHER_TOPIC_OP]),
            (2, Some(1), vec![]),
            (3, None, vec![]),
        ];
        let found = streams.read(|inner| {
            cases
                .iter()
                .map(|&(stream_id, topic_id, _)| blockers(inner, stream_id, topic_id))
                .collect::<Vec<_>>()
        });
        for ((stream_id, topic_id, expected), found) in cases.into_iter().zip(found) {
            assert_eq!(found, expected, "stream {stream_id} topic {topic_id:?}");
        }
        assert!(!streams.read(|inner| inner.lifecycle_blocks_consumer(0, 0, None)));
        let topic_creation = streams.read(|inner| {
            [0, 1, 2].map(|stream_id| inner.lifecycle_blocks_topic_creation(stream_id))
        });
        assert_eq!(topic_creation, [false, true, false]);

        let inner = StreamsInner::inner_from_snapshot(streams.to_snapshot(), Arc::default());
        assert_eq!(blockers(&inner, 1, Some(0)), [STREAM_OP]);
    }
}
