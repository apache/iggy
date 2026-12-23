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

use super::{PollMetadata, PollTarget, Topic, find_partition};
use crate::stm::cluster::{AdmissionRecord, ClusterState};
use crate::stm::consumer_group::{ConsumerGroup, ConsumerGroupMember};
use crate::stm::shadow::{RetiredOrigin, ShadowTopic};
use crate::stm::stream::CommittedRoute;
use crate::stm::stream::MoveRecord;
use crate::stm::stream::Partition;
use crate::stm::stream::{Streams, StreamsInner};
use iggy_binary_protocol::responses::consumer_groups::get_consumer_group::{
    ConsumerGroupDetailsResponse, ConsumerGroupMemberResponse,
};
use iggy_binary_protocol::{
    KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP, WireConsumer, WireIdentifier,
};
use iggy_common::StorageIncarnation;
use iggy_common::{IggyByteSize, IggyExpiry, MaxTopicSize, is_link_group_name, link_group_origin};
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;

/// The peer's partition that a linked shadow partition copies, see
/// [`Streams::linked_shadow_source`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkedShadowSource {
    /// The peer's `geo.origin`.
    pub origin: String,
    /// The peer's cluster that this cluster adopted the stream from. A link
    /// that reaches another cluster under the same origin pulls nothing.
    pub cluster_uid: u128,
    /// The stream's id in the peer.
    pub stream_id: u64,
    /// The topic's id, the same in the peer and here.
    pub topic_id: u32,
    /// The revision the peer created the topic at, which every partition of
    /// the topic carries, the ones the peer added later included. A fetch
    /// pins it so that a topic the peer created again answers as fenced.
    pub incarnation: u64,
    /// The topic tiers in the peer, so the peer's store holds its segments.
    pub tiers: bool,
}

/// A consumer group under which a peer that pulls a `geo_link` topic keeps
/// its position, see [`Streams::geo_link_holders`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeoLinkHolder {
    /// The id of the group in the topic.
    pub group_id: u32,
    /// The `geo.origin` of the peer, from the group's name.
    pub origin: String,
}

struct PollLookup<'a> {
    stream_id: usize,
    topic_id: usize,
    topic: &'a Topic,
    group: Option<(&'a ConsumerGroup, &'a ConsumerGroupMember)>,
    client_id: u128,
    blocked: bool,
}

impl<'a> PollLookup<'a> {
    fn resolve(
        inner: &'a StreamsInner,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        wire_group_id: Option<&WireIdentifier>,
        client_id: u128,
    ) -> Result<Self, (Option<u64>, PollTarget)> {
        let missing = if wire_group_id.is_some() {
            PollTarget::NotOwned
        } else {
            PollTarget::NotFound
        };
        let Some((stream_id, topic_id, topic)) =
            inner.resolve_stream_id(stream_id).and_then(|stream_id| {
                let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
                let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
                Some((stream_id, topic_id, topic))
            })
        else {
            return Err((None, missing));
        };
        let group = match wire_group_id {
            Some(wire_id) => {
                let group = topic
                    .resolve_group_id(wire_id)
                    .and_then(|id| topic.consumer_groups.get(&id));
                let member = group.and_then(|group| {
                    group
                        .members
                        .iter()
                        .find(|(_, member)| member.client_id == client_id)
                });
                let (Some(group), Some((_, member))) = (group, member) else {
                    return Err((group.map(|group| group.id), missing));
                };
                Some((group.as_ref(), member))
            }
            None => None,
        };
        let group_id = group.map(|(group, _)| group.id);
        let blocked = inner.lifecycle_blocks_consumer(stream_id, topic_id, group_id);
        Ok(Self {
            stream_id,
            topic_id,
            topic,
            group,
            client_id,
            blocked,
        })
    }

    fn group_id(&self) -> Option<u64> {
        self.group.map(|(group, _)| group.id)
    }

    fn target(&self, partition_id: u32) -> PollTarget {
        let partition_id = partition_id as usize;
        if self
            .group
            .is_some_and(|(_, member)| !member.is_pollable(partition_id))
        {
            return PollTarget::NotOwned;
        }
        let Some(partition) = find_partition(&self.topic.partitions, partition_id) else {
            return PollTarget::NotFound;
        };
        if self.blocked {
            return PollTarget::Unavailable;
        }
        let owner = match self.group {
            Some((group, _)) => {
                let Some(owner) = group
                    .assignments
                    .get(&partition_id)
                    .filter(|assignment| assignment.incarnation == partition.created_revision)
                    .and_then(|assignment| assignment.owner)
                    .filter(|owner| owner.client_id == self.client_id)
                else {
                    return PollTarget::Unavailable;
                };
                Some((group.id, owner.generation))
            }
            None => None,
        };
        PollTarget::Pollable {
            namespace: IggyNamespace::new(self.stream_id, self.topic_id, partition_id),
            metadata: PollMetadata {
                created_revision: partition.created_revision,
                group: owner,
                client_id: self.client_id,
            },
        }
    }
}

impl Streams {
    /// The metadata of a poll of `namespace` by `client_id`, in group
    /// `group_id` when set. `None` when a lifecycle intent blocks it, the
    /// partition does not exist, or the group has not installed the client as
    /// a pollable owner of the partition.
    #[must_use]
    pub fn poll_metadata(
        &self,
        namespace: IggyNamespace,
        group_id: Option<u64>,
        client_id: u128,
    ) -> Option<PollMetadata> {
        self.consumer_metadata(namespace, group_id, client_id, true)
    }

    /// Offset commits can drain partitions awaiting cooperative revocation.
    #[must_use]
    pub fn consumer_offset_metadata(
        &self,
        namespace: IggyNamespace,
        group_id: Option<u64>,
        client_id: u128,
    ) -> Option<PollMetadata> {
        self.consumer_metadata(namespace, group_id, client_id, false)
    }

    fn consumer_metadata(
        &self,
        namespace: IggyNamespace,
        group_id: Option<u64>,
        client_id: u128,
        require_pollable: bool,
    ) -> Option<PollMetadata> {
        self.read(|inner| {
            if inner.lifecycle_blocks_consumer(
                namespace.stream_id(),
                namespace.topic_id(),
                group_id,
            ) {
                return None;
            }
            let topic = inner
                .items
                .get(namespace.stream_id())?
                .topics
                .get(namespace.topic_id())?;
            let partition = find_partition(&topic.partitions, namespace.partition_id())?;
            let group = if let Some(group_id) = group_id {
                let group = topic.consumer_groups.get(&group_id)?;
                if !group.members.iter().any(|(_, member)| {
                    member.client_id == client_id
                        && if require_pollable {
                            member.is_pollable(namespace.partition_id())
                        } else {
                            member.partitions.contains(&namespace.partition_id())
                        }
                }) {
                    return None;
                }
                let assignment = group.assignments.get(&namespace.partition_id())?;
                let owner = assignment.owner?;
                if owner.client_id != client_id
                    || assignment.incarnation != partition.created_revision
                {
                    return None;
                }
                Some((group.id, owner.generation))
            } else {
                None
            };
            Some(PollMetadata {
                created_revision: partition.created_revision,
                group,
                client_id,
            })
        })
    }

    /// The poll target of each of `partition_ids` in one topic for
    /// `client_id`, in order, and the id of the group that `wire_group_id` names.
    ///
    /// One read guard resolves the stream, the topic, the group and its member
    /// once. Each partition then runs the checks of
    /// [`Self::consumer_group_fence`] (group polls only),
    /// [`Self::namespace_from_partition`] and [`Self::poll_metadata`], in that
    /// order, so a poll of many partitions resolves as one poll per partition
    /// would.
    #[must_use]
    pub fn poll_targets(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        wire_group_id: Option<&WireIdentifier>,
        client_id: u128,
        partition_ids: &[u32],
    ) -> (Option<u64>, Vec<PollTarget>) {
        self.read(|inner| {
            match PollLookup::resolve(inner, stream_id, topic_id, wire_group_id, client_id) {
                Ok(lookup) => (
                    lookup.group_id(),
                    partition_ids.iter().map(|&id| lookup.target(id)).collect(),
                ),
                Err((group, missing)) => (group, vec![missing; partition_ids.len()]),
            }
        })
    }

    /// Resolves one partition with the same checks as [`Self::poll_targets`] in one read.
    #[must_use]
    pub fn poll_target(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        wire_group_id: Option<&WireIdentifier>,
        client_id: u128,
        partition_id: u32,
    ) -> (Option<u64>, PollTarget) {
        self.read(|inner| {
            match PollLookup::resolve(inner, stream_id, topic_id, wire_group_id, client_id) {
                Ok(lookup) => (lookup.group_id(), lookup.target(partition_id)),
                Err(missing) => missing,
            }
        })
    }

    /// Run `f` on the committed state under one read guard.
    #[must_use]
    pub fn read<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&StreamsInner) -> R,
    {
        self.inner.read(f)
    }

    /// Resolve a wire stream identifier to its committed slab id, `None` when
    /// the stream does not exist.
    #[must_use]
    pub fn resolve_stream_id(&self, stream_id: &WireIdentifier) -> Option<usize> {
        self.read(|inner| inner.resolve_stream_id(stream_id))
    }

    /// Whether `stream_id` names a shadow stream of a retired origin, which
    /// takes a client delete of itself or of its topics.
    #[must_use]
    pub fn is_retired_shadow_stream(&self, stream_id: &WireIdentifier) -> bool {
        self.read(|inner| {
            inner
                .resolve_stream_id(stream_id)
                .is_some_and(|id| inner.serves_retired_origin(id))
        })
    }

    /// The geo peers that never return, by origin name.
    #[must_use]
    pub fn retired_origins(&self) -> BTreeMap<String, RetiredOrigin> {
        self.read(|inner| inner.retired_origins.clone())
    }

    /// The admission operation `operation_id`, with its grant verifier.
    #[must_use]
    pub fn admission(&self, operation_id: u64) -> Option<AdmissionRecord> {
        self.read(|inner| inner.cluster.admission(operation_id).cloned())
    }

    /// The replicated cluster membership.
    #[must_use]
    pub fn cluster_state(&self) -> ClusterState {
        self.read(|inner| inner.cluster.clone())
    }

    /// The metadata op of the last membership change.
    #[must_use]
    pub fn cluster_revision(&self) -> u64 {
        self.read(|inner| inner.cluster.revision)
    }

    /// The admitted nodes whose disk is bound, in slot order.
    #[must_use]
    pub fn bound_nodes(&self) -> Vec<AdmissionRecord> {
        self.read(|inner| inner.cluster.bound_nodes().cloned().collect())
    }

    /// The partition move `operation_id`.
    #[must_use]
    pub fn move_record(&self, operation_id: u64) -> Option<MoveRecord> {
        self.read(|inner| inner.cluster.move_record(operation_id).cloned())
    }

    /// The move in progress of the committed partition `namespace`.
    #[must_use]
    pub fn partition_move(&self, namespace: IggyNamespace) -> Option<MoveRecord> {
        self.read(|inner| {
            inner
                .committed_partition(namespace)
                .and_then(|partition| partition.transition)
                .and_then(|operation_id| inner.cluster.move_record(operation_id))
                .cloned()
        })
    }

    /// Every partition move in progress, in operation order.
    #[must_use]
    pub fn active_moves(&self) -> Vec<MoveRecord> {
        self.read(|inner| {
            inner
                .cluster
                .moves
                .values()
                .filter(|record| record.is_active())
                .cloned()
                .collect()
        })
    }

    /// Runs `f` on every active partition move under one read guard, borrowing
    /// each record so a caller that only inspects them does not clone the set.
    pub fn for_each_active_move<F: FnMut(&MoveRecord)>(&self, mut f: F) {
        let () = self.read(|inner| {
            inner
                .cluster
                .moves
                .values()
                .filter(|record| record.is_active())
                .for_each(&mut f);
        });
    }

    /// The disk static node `slot` recorded.
    #[must_use]
    pub fn static_binding(&self, slot: u8) -> Option<StorageIncarnation> {
        self.read(|inner| inner.cluster.static_binding(slot))
    }

    /// Whether `stream_id` names a shadow stream, which takes no client
    /// writes.
    #[must_use]
    pub fn is_shadow_stream(&self, stream_id: &WireIdentifier) -> bool {
        self.read(|inner| {
            inner
                .resolve_stream_id(stream_id)
                .and_then(|id| inner.items.get(id))
                .is_some_and(|stream| stream.shadow.is_some())
        })
    }

    /// Resolve a wire (stream, topic) pair to committed slab ids, `None` when
    /// the stream or topic does not exist. Both lookups run under one read
    /// guard, so the pair comes from one committed state.
    #[must_use]
    pub fn resolve_topic_ids(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<(usize, usize)> {
        self.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            Some((stream_id, topic_id))
        })
    }

    /// Retention policy for a topic: `(message_expiry, max_topic_size,
    /// partition_count, segment_size)`, or `None` if the stream or topic is
    /// unknown. The per-shard segment cleaner reads this off-pump to decide
    /// local segment deletion; `partition_count` lets it derive a
    /// per-partition size budget and `segment_size` (`None` when the topic
    /// left the key to the node default) the floor that budget cannot go
    /// under.
    #[must_use]
    pub fn topic_retention_config(
        &self,
        stream_id: usize,
        topic_id: usize,
    ) -> Option<(IggyExpiry, MaxTopicSize, usize, Option<IggyByteSize>)> {
        self.inner.read(|inner| {
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            // A linked shadow holds a copy of the peer's log, which keeps
            // what the peer's topic keeps, not what the stored options of
            // the shadow say.
            let (message_expiry, max_topic_size) =
                topic.shadow.filter(ShadowTopic::is_linked).map_or(
                    (topic.resolved.message_expiry, topic.resolved.max_topic_size),
                    |shadow| {
                        (
                            shadow.retention.message_expiry(),
                            shadow.retention.topic_size(),
                        )
                    },
                );
            Some((
                message_expiry,
                max_topic_size,
                topic.partitions.len(),
                topic.resolved.runtime.segment_size,
            ))
        })
    }

    /// Where the link pulls the partition of `namespace` from, when it is a
    /// partition of a linked shadow topic that the link still feeds: the
    /// peer is known to hold the topic, and its origin did not retire.
    #[must_use]
    pub fn linked_shadow_source(&self, namespace: IggyNamespace) -> Option<LinkedShadowSource> {
        self.inner.read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let source = stream
                .shadow
                .as_ref()
                .filter(|source| !inner.retired_origins.contains_key(&source.origin))?;
            let topic = stream.topics.get(namespace.topic_id())?;
            let shadow = topic.shadow.filter(ShadowTopic::follows_link)?;
            let _: &Partition = find_partition(&topic.partitions, namespace.partition_id())?;
            Some(LinkedShadowSource {
                origin: source.origin.clone(),
                cluster_uid: source.cluster_uid,
                stream_id: source.stream_id,
                topic_id: u32::try_from(namespace.topic_id()).ok()?,
                incarnation: shadow.created_revision,
                tiers: topic.origin_tiers(),
            })
        })
    }

    /// The consumer groups of the `geo_link` topic of `namespace` whose
    /// stored offsets hold its retention: the groups under which the peers
    /// that pull the topic keep their positions, see
    /// [`iggy_common::link_group_name`], of the peers whose origin `peers`
    /// names. The group of any other peer holds nothing. Empty for any other
    /// topic.
    #[must_use]
    pub fn geo_link_holders(
        &self,
        namespace: IggyNamespace,
        peers: &[String],
    ) -> Vec<GeoLinkHolder> {
        self.inner.read(|inner| {
            let Some(topic) = inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .filter(|topic| topic.resolved.runtime.geo_link_origin)
            else {
                return Vec::new();
            };
            topic
                .consumer_groups
                .values()
                .filter_map(|group| {
                    let origin = link_group_origin(&group.name)?;
                    if !peers.iter().any(|peer| peer == origin) {
                        return None;
                    }
                    Some(GeoLinkHolder {
                        group_id: u32::try_from(group.id).ok()?,
                        origin: origin.to_owned(),
                    })
                })
                .collect()
        })
    }

    /// One past the highest consumer group id that the `geo_link` topic of
    /// `namespace` gave out, `None` for any other topic. Group ids are never
    /// reused, so an offset stored under a higher one belongs to a group
    /// that this copy of the metadata has not created yet.
    #[must_use]
    pub fn geo_link_group_ids_end(&self, namespace: IggyNamespace) -> Option<u64> {
        self.inner.read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .filter(|topic| topic.resolved.runtime.geo_link_origin)
                .map(|topic| topic.next_consumer_group_id)
        })
    }

    /// Whether `group` names a link group on the topic `(stream_id, topic_id)`:
    /// a name under [`iggy_common::LINK_GROUP_PREFIX`], or the id of a group
    /// that has one, on a `geo_link` topic. A name counts before its group
    /// exists, so that creating one is gated too, and so does the group of an
    /// origin that [`Self::geo_link_holders`] leaves out, which starts to hold
    /// once a node names that origin among its peers.
    #[must_use]
    pub fn names_link_group(
        &self,
        stream_id: usize,
        topic_id: usize,
        group: &WireIdentifier,
    ) -> bool {
        self.inner.read(|inner| {
            let Some(topic) = inner
                .items
                .get(stream_id)
                .and_then(|stream| stream.topics.get(topic_id))
                .filter(|topic| topic.resolved.runtime.geo_link_origin)
            else {
                return false;
            };
            match group {
                WireIdentifier::String(name) => is_link_group_name(name.as_str()),
                WireIdentifier::Numeric(id) => topic
                    .consumer_groups
                    .get(&u64::from(*id))
                    .is_some_and(|consumer_group| is_link_group_name(&consumer_group.name)),
            }
        })
    }

    /// Whether an offset op of `consumer` on the topic `(stream_id, topic_id)`
    /// names a link group, see [`Self::names_link_group`]. Both group kinds
    /// count: the external offset holds the topic's retention, and the group's
    /// own offset belongs to the link as well.
    #[must_use]
    pub fn offset_names_link_group(
        &self,
        stream_id: usize,
        topic_id: usize,
        consumer: &WireConsumer,
    ) -> bool {
        matches!(consumer.kind, KIND_CONSUMER_GROUP | KIND_EXTERNAL_GROUP)
            && self.names_link_group(stream_id, topic_id, &consumer.id)
    }

    /// What a tiered topic keeps on local disk: its `local_retention_age`
    /// and `local_retention_size`. `None` for a topic that is not tiered.
    #[must_use]
    pub fn topic_local_retention(
        &self,
        stream_id: usize,
        topic_id: usize,
    ) -> Option<(IggyExpiry, MaxTopicSize)> {
        self.inner.read(|inner| {
            let resolved = &inner.items.get(stream_id)?.topics.get(topic_id)?.resolved;
            resolved
                .tiered_storage
                .then_some((resolved.local_retention_age, resolved.local_retention_size))
        })
    }

    /// Whether any topic keeps data in the object store: a tiered topic keeps
    /// its segments there, and a geo topic in the `geo` or the `geo_tiered`
    /// mode keeps its long-term segments there, whichever mode it writes in
    /// now. A node claims the object store's root for this cluster only while
    /// no topic does.
    #[must_use]
    pub fn has_topic_with_store_data(&self) -> bool {
        self.inner.read(StreamsInner::keeps_store_data)
    }

    /// A partition's incarnation and its topic's partition count, read under
    /// one guard so a recreated topic never pairs an old incarnation with a
    /// new count. `None` while a lifecycle operation blocks the topic, as for
    /// [`Self::poll_metadata`]. The count matches `GetTopic`, so a keyed send
    /// hashes over the same partitions either way.
    #[must_use]
    pub fn partition_route(&self, namespace: IggyNamespace) -> Option<CommittedRoute> {
        self.read(|inner| {
            if inner.lifecycle_blocks_consumer(namespace.stream_id(), namespace.topic_id(), None) {
                return None;
            }
            let topic = inner
                .items
                .get(namespace.stream_id())?
                .topics
                .get(namespace.topic_id())?;
            let partition = find_partition(&topic.partitions, namespace.partition_id())?;
            Some(CommittedRoute {
                incarnation: partition.created_revision,
                partitions_count: topic.partitions.len(),
                requires_epoch_routes: partition.requires_epoch_routes(),
            })
        })
    }

    /// Whether `namespace` names a committed partition that only a client
    /// routing by configuration epoch may use.
    #[must_use]
    pub fn requires_epoch_routes(&self, namespace: IggyNamespace) -> bool {
        self.read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .and_then(|topic| find_partition(&topic.partitions, namespace.partition_id()))
                .is_some_and(Partition::requires_epoch_routes)
        })
    }

    /// A topic's current partition count, or `None` if the stream or topic is
    /// unknown. Update admission reads it to size the floor a `max_topic_size`
    /// has to clear across the whole topic; the update request itself carries
    /// no partitions count.
    #[must_use]
    pub fn topic_partitions_count(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<usize> {
        self.inner.read(|inner| {
            let stream_slab = inner.resolve_stream_id(stream_id)?;
            let topic_slab = inner.resolve_topic_id(stream_slab, topic_id)?;
            Some(
                inner
                    .items
                    .get(stream_slab)?
                    .topics
                    .get(topic_slab)?
                    .partitions
                    .len(),
            )
        })
    }

    /// A topic's explicitly set segment size, or `None` when the stream or
    /// topic is unknown or the topic left the key to the node default.
    ///
    /// Update admission reads it for the floor `max_topic_size` has to clear:
    /// `segment_size` is create-only, so the stored value is the one every one
    /// of the topic's partitions is already rotating at.
    #[must_use]
    pub fn topic_segment_size(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<IggyByteSize> {
        self.inner.read(|inner| {
            let stream_slab = inner.resolve_stream_id(stream_id)?;
            let topic_slab = inner.resolve_topic_id(stream_slab, topic_id)?;
            let topic = inner.items.get(stream_slab)?.topics.get(topic_slab)?;
            topic.resolved.runtime.segment_size
        })
    }

    /// Build the `ConsumerGroupDetailsResponse` for a group (members + their
    /// round-robin partition assignment). `partitions_count` is the topic's
    /// total partition count. `None` if the stream/topic/group is unknown.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "member ids are slab keys bounded by the live members, and partition ids and \
                  counts stay below `MAX_PARTITIONS`, so all fit `u32`"
    )]
    pub fn consumer_group_details(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        group_id: &WireIdentifier,
    ) -> Option<ConsumerGroupDetailsResponse> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            let group = topic
                .consumer_groups
                .get(&topic.resolve_group_id(group_id)?)?;
            let members = group
                .members
                .iter()
                .map(|(_, member)| ConsumerGroupMemberResponse {
                    id: member.id as u32,
                    partitions_count: member.partitions.len() as u32,
                    partitions: member.partitions.iter().map(|&p| p as u32).collect(),
                })
                .collect();
            Some(ConsumerGroupDetailsResponse {
                group: topic.consumer_group_response(group),
                members,
            })
        })
    }

    /// The requesting member's `(generation, partitions)` -- served by the
    /// `SyncConsumerGroup` endpoint for client-side partition selection.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "create refuses a partition id at or above `MAX_PARTITIONS`, which fits `u32`"
    )]
    pub fn consumer_group_member_assignment(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        group_id: &WireIdentifier,
        client_id: u128,
    ) -> Option<(u64, Vec<u32>)> {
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
            // The client polls only its non-revoked partitions; a partition
            // pending handoff stays owned (commit fence) but is no longer polled
            // so its consumer can drain + commit it, completing the revocation.
            let partitions = member
                .pollable_partitions()
                .iter()
                .map(|&p| p as u32)
                .collect();
            Some((group.generation, partitions))
        })
    }
}
