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

use crate::change_log::{AppliedChange, change_actor, stream_body, topic_body};
use crate::stm::cluster::{AdmissionRecord, ClusterState};
use crate::stm::consumer_group::{
    CONSUMER_GROUP_SNAPSHOT_FIELDS, CompleteConsumerGroupRevocationRequest, ConsumerGroup,
    ConsumerGroupMemberSnapshot, ConsumerGroupOwnershipTransition, ConsumerGroupSnapshot,
    JoinConsumerGroupRequest, LeaveConsumerGroupRequest, RefreshConsumerGroupSessionRequest,
    RemoveConsumerGroupMemberRequest, RemoveConsumerGroupMembersRequest,
};
use crate::stm::id_slab::IdSlab;
use crate::stm::lifecycle::{
    CompleteLifecycleRequest, LifecycleAction, LifecycleIntent, LifecycleIntentsEncoder,
    LifecycleScope,
};
use crate::stm::partition_directory::PartitionDirectory;
use crate::stm::result::{
    ApplyReply, CreatePartitionsResult, CreateStreamResult, CreateTopicResult,
    DeletePartitionsResult, DeleteStreamResult, DeleteTopicResult, DeletedResource,
    ShadowTopicResult, TruncatePartitionResult, UpdateStreamResult, UpdateTopicResult,
};
use crate::stm::shadow::{
    RetiredOrigin, ShadowRetention, ShadowStream, ShadowTopic, ShadowTopicRequest,
    is_shadow_stream_name,
};
use crate::stm::snapshot::{
    FillSnapshot, MetadataCapture, SnapshotError, Snapshotable, encode_array_len, encode_map_len,
    encode_value,
};
use crate::stm::walk::{Directed, range_after, slice_after};
use crate::stm::{ApplyContext, StateHandler};
use crate::{collect_handlers, define_state, impl_fill_restore};
use ahash::{AHashMap, AHashSet};
use bytes::{BufMut, Bytes, BytesMut};
use consensus::{ReplicaSet, ReplicaSetError};
use iggy_binary_protocol::codec::{WireDecode, WireEncode};
use iggy_binary_protocol::primitives::metadata_changes::{
    WireMetadataChange, WireStreamBody, WireStreamDeletedBody, WireStreamKey, WireTopicDeletedBody,
};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest,
};
#[cfg(any(test, feature = "simulator"))]
use iggy_binary_protocol::requests::partitions::CreatePartitionsRequest;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::{
    CreateStreamRequest, DeleteStreamRequest, RewrapStreamKeysRequest, UpdateStreamResolvedRequest,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
// Only the slab-seeding helpers build a bare `CreateTopicRequest`; without
// their cfg the import is dead and `-p <crate>` clippy (which skips the
// simulator feature) rejects it.
use iggy_binary_protocol::primitives::partition_history::{ConsumerGroupOwner, PartitionContext};
use iggy_binary_protocol::requests::cluster::{
    BindClusterNodeRequest, ManageClusterResolvedRequest,
};
use iggy_binary_protocol::requests::system::{RetireGeoOriginRequest, RetirementDebt};
#[cfg(any(test, feature = "simulator"))]
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicWithAssignmentsRequest, DeleteTopicRequest, UpdateTopicResolvedRequest,
};
use iggy_binary_protocol::responses::consumer_groups::consumer_group_response::ConsumerGroupResponse;
use iggy_binary_protocol::responses::consumer_groups::get_consumer_group::{
    ConsumerGroupDetailsResponse, ConsumerGroupMemberResponse,
};
use iggy_binary_protocol::responses::streams::StreamResponse;
use iggy_binary_protocol::responses::streams::get_stream::{GetStreamResponse, TopicResponse};
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;
use iggy_binary_protocol::{WireIdentifier, WireName, WireOptions};
use iggy_common::wire_conversions::{
    resource_options_from_wire, resource_options_to_wire, resource_options_to_wire_split,
};
use iggy_common::{
    HeaderKey, HeaderValue, IggyByteSize, IggyExpiry, IggyTimestamp, MaxTopicSize, NodeStats,
    NodeStatsSample, OptionKey, OptionValue, OptionsProvenance, OptionsScope,
    PartitionResizePolicy, PartitionStats, ResourceOptions, StreamStats, TopicCreateOptions,
    TopicResolvedOptions, TopicStats, TopicType, WrapSet, public_options, store_fixed_durability,
    stream_wrap_set, validate_read_cache,
};
use serde::{Deserialize, Serialize};
use server_common::sharding::{IggyNamespace, MAX_PARTITIONS, MAX_STREAMS, MAX_TOPICS};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

/// Partition changes the feed in `StreamsInner` keeps. A reader that falls
/// further behind rebuilds from the tree, which a commit of this many changes
/// costs anyway.
pub const RECENT_PARTITION_CHANGES_RETAINED: usize = 65_536;

/// Partition snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionSnapshot {
    pub id: usize,
    pub consensus_group_id: u64,
    pub created_at: IggyTimestamp,
    /// `#[serde(default)]` so snapshots predating this field restore
    /// with revision 0 instead of failing to decode.
    #[serde(default)]
    pub created_revision: u64,
    /// `#[serde(default)]` so pre-watermark snapshots restore at 0.
    #[serde(default)]
    pub deleted_up_to_offset: u64,
    /// `#[serde(default)]` so snapshots predating this field restore at 0, the
    /// view every group started in before it existed.
    #[serde(default)]
    pub created_view: u32,
    /// Node ids storing the partition, in member order. Empty for a partition
    /// every node stores, the only layout before replication factors.
    #[serde(default)]
    pub members: Vec<u8>,
    /// `#[serde(default)]` so snapshots predating retirement debt restore at 0.
    #[serde(default)]
    pub retirement_debt_op: u64,
    /// `#[serde(default)]` so older snapshots restore at 0, the frontier every
    /// partition started at before it existed.
    #[serde(default)]
    pub created_op: u64,
}

#[derive(Debug, Clone)]
pub struct Partition {
    pub id: usize,
    pub consensus_group_id: u64,
    pub created_at: IggyTimestamp,
    /// `StreamsInner::revision` at creation. Reconciler compares it to the
    /// epoch it stored at materialisation; a mismatch means a delete+recreate
    /// reused the slab key, so the local partition is stale and must be torn
    /// down before rebuild.
    pub created_revision: u64,
    /// Committed initial view selected for this partition. Every replica uses
    /// this body-carried value to seed the same primary, including late
    /// materialisation and replay after a metadata view change. Partition
    /// elections may advance beyond this floor without changing the assignment.
    pub created_view: u32,
    /// Replicated delete watermark: the reconciler on every replica removes
    /// sealed segments with `end_offset` below this. Advanced monotonically by
    /// `TruncatePartition` (the resolved form of a client `DeleteSegments`).
    /// `0` means nothing has been trimmed.
    pub deleted_up_to_offset: u64,
    /// The nodes storing this partition. `None` for one created before
    /// replication factors, which every node stores.
    pub members: Option<ReplicaSet>,
    /// Newest `FinalizeSession` op that finalized a session this incarnation
    /// had not proven retired, `0` for none. The partition pays it by
    /// committing a retirement whose `paid_through` reaches it.
    pub retirement_debt_op: u64,
    /// Metadata op that created this incarnation. Its replicas refuse every
    /// request stamped below it, so a session that ended before it needs no
    /// retirement walk over it.
    pub created_op: u64,
}

impl Partition {
    #[must_use]
    pub const fn new(
        id: usize,
        consensus_group_id: u64,
        created_at: IggyTimestamp,
        created_revision: u64,
        created_view: u32,
    ) -> Self {
        Self {
            id,
            consensus_group_id,
            created_at,
            created_revision,
            created_view,
            deleted_up_to_offset: 0,
            members: None,
            retirement_debt_op: 0,
            created_op: 0,
        }
    }

    #[must_use]
    pub const fn with_members(mut self, members: ReplicaSet) -> Self {
        self.members = Some(members);
        self
    }

    /// The nodes storing this partition in a cluster of `nodes` nodes.
    ///
    /// # Panics
    /// If `nodes` is zero or above the replica limit.
    #[must_use]
    pub fn replica_set(&self, nodes: u8) -> ReplicaSet {
        self.members.unwrap_or_else(|| ReplicaSet::all(nodes))
    }

    /// Node id of the primary `view` assigns, in a cluster of `nodes` nodes.
    #[must_use]
    pub fn primary_node(&self, view: u32, nodes: u8) -> Option<u8> {
        primary_of(self.members, view, nodes)
    }
}

/// Whether `status` reports the committed incarnation of its partition.
fn committed_report(inner: &StreamsInner, status: &PartitionStatusEntry) -> bool {
    let namespace = IggyNamespace::from_raw(status.namespace);
    inner
        .items
        .get(namespace.stream_id())
        .and_then(|stream| stream.topics.get(namespace.topic_id()))
        .and_then(|topic| find_partition(&topic.partitions, namespace.partition_id()))
        .is_some_and(|partition| partition.created_revision == status.created_revision)
}

/// Partitions short of their factor and partitions that cannot commit, as
/// [`Streams::partition_replication`] counts them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionReplication {
    pub under_replicated: usize,
    pub below_write_quorum: usize,
}

/// When each committed partition, by namespace and incarnation, was first
/// found without a report, kept by the metadata primary from one
/// [`Streams::partition_replication`] pass to the next.
#[derive(Debug, Default)]
struct UnreportedPartitions {
    since: AHashMap<(u64, u64), Instant>,
    /// The last pass's entries this pass has not found without a report yet.
    /// The end of the pass drops the rest, of partitions deleted or reported.
    previous: AHashMap<(u64, u64), Instant>,
}

/// A [`Streams::partition_replication`] pass, kept by the metadata primary
/// from one call to the next.
#[derive(Debug, Default)]
pub struct PartitionReplicationPass {
    /// Stream key, topic key and partition index where the next call starts,
    /// `None` between passes.
    cursor: Option<(usize, usize, usize)>,
    counts: PartitionReplication,
    unreported: UnreportedPartitions,
}

impl PartitionReplicationPass {
    /// Whether a pass started and has partitions left to visit.
    #[must_use]
    pub const fn in_progress(&self) -> bool {
        self.cursor.is_some()
    }
}

/// Node id of the primary `view` assigns among `members`, or among nodes
/// `0..nodes` when there is no member list.
#[must_use]
pub fn primary_of(members: Option<ReplicaSet>, view: u32, nodes: u8) -> Option<u8> {
    match members {
        Some(members) => members.node(u8::try_from(view % u32::from(members.len())).ok()?),
        None if nodes > 0 => u8::try_from(view % u32::from(nodes)).ok(),
        None => None,
    }
}

/// Decode the member list of every committed assignment. Empty means every node.
fn assignment_members(
    assignments: &[CreatedPartitionAssignment],
) -> Result<Vec<Option<ReplicaSet>>, ReplicaSetError> {
    assignments
        .iter()
        .map(|assignment| {
            (!assignment.members.is_empty())
                .then(|| ReplicaSet::new(&assignment.members))
                .transpose()
        })
        .collect()
}

/// The assignments' member lists, when each lists as many members as `topic`'s
/// replication factor, and none for a topic created without one. Admission
/// reads the factor from a possibly older view of the topic.
fn members_for_topic(
    topic: &Topic,
    assignments: &[CreatedPartitionAssignment],
) -> Option<Vec<Option<ReplicaSet>>> {
    let factor = TopicCreateOptions::from_resource_options(&topic.options)
        .replication_factor
        .map_or(0, |factor| factor as usize);
    assignments
        .iter()
        .all(|assignment| assignment.members.len() == factor)
        .then(|| assignment_members(assignments).ok())
        .flatten()
}

impl TryFrom<PartitionSnapshot> for Partition {
    type Error = ReplicaSetError;

    fn try_from(snapshot: PartitionSnapshot) -> Result<Self, Self::Error> {
        Ok(Self {
            id: snapshot.id,
            consensus_group_id: snapshot.consensus_group_id,
            created_at: snapshot.created_at,
            created_revision: snapshot.created_revision,
            created_view: snapshot.created_view,
            deleted_up_to_offset: snapshot.deleted_up_to_offset,
            members: (!snapshot.members.is_empty())
                .then(|| ReplicaSet::new(&snapshot.members))
                .transpose()?,
            retirement_debt_op: snapshot.retirement_debt_op,
            created_op: snapshot.created_op,
        })
    }
}

/// Committed partitions counted the ways placement reads them, so it needs no
/// walk. Rebuilt on restore.
#[derive(Debug, Clone, Default)]
pub(crate) struct PlacementIndex {
    /// Partitions without a member list, by created view.
    pub(crate) created_views: BTreeMap<u32, u64>,
    /// Partitions with a member list, by the node their created view names.
    pub(crate) created_primaries: BTreeMap<u8, u64>,
    /// Partitions with a member list, once for every node storing them.
    pub(crate) stored_replicas: BTreeMap<u8, u64>,
    /// Every committed partition.
    pub(crate) partitions: usize,
}

impl PlacementIndex {
    fn build(items: &IdSlab<Arc<Stream>>) -> Self {
        let mut index = Self::default();
        for partition in items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .flat_map(|(_, topic)| topic.partitions.iter())
        {
            index.insert(partition);
        }
        index
    }

    fn insert(&mut self, partition: &Partition) {
        self.partitions += 1;
        let Some(members) = partition.members else {
            *self
                .created_views
                .entry(partition.created_view)
                .or_default() += 1;
            return;
        };
        if let Some(primary) = primary_of(Some(members), partition.created_view, members.len()) {
            *self.created_primaries.entry(primary).or_default() += 1;
        }
        for node in members.nodes() {
            *self.stored_replicas.entry(*node).or_default() += 1;
        }
    }

    fn remove(&mut self, partition: &Partition) {
        fn decrement<K: Ord>(counts: &mut BTreeMap<K, u64>, key: &K) {
            if let Some(count) = counts.get_mut(key) {
                *count -= 1;
                if *count == 0 {
                    counts.remove(key);
                }
            }
        }
        self.partitions = self.partitions.saturating_sub(1);
        let Some(members) = partition.members else {
            decrement(&mut self.created_views, &partition.created_view);
            return;
        };
        if let Some(primary) = primary_of(Some(members), partition.created_view, members.len()) {
            decrement(&mut self.created_primaries, &primary);
        }
        for node in members.nodes() {
            decrement(&mut self.stored_replicas, node);
        }
    }
}

/// Committed topics and consumer groups, kept by the applies so a stats read
/// needs no walk. Rebuilt on restore.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct CatalogCounts {
    pub(crate) topics: usize,
    pub(crate) consumer_groups: usize,
}

impl CatalogCounts {
    fn build(items: &IdSlab<Arc<Stream>>) -> Self {
        let mut counts = Self::default();
        for (_, topic) in items.iter().flat_map(|(_, stream)| stream.topics.iter()) {
            counts.topics += 1;
            counts.consumer_groups += topic.consumer_groups.len();
        }
        counts
    }

    fn remove_topic(&mut self, topic: &Topic) {
        self.topics = self.topics.saturating_sub(1);
        self.consumer_groups = self
            .consumer_groups
            .saturating_sub(topic.consumer_groups.len());
    }
}

/// Committed resources of every kind, counted without a walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceCounts {
    pub streams: usize,
    pub topics: usize,
    pub partitions: usize,
    pub consumer_groups: usize,
}

/// Stats snapshot representation for serialization.
///
/// Carried for format compatibility only. Every restore path recomputes the
/// totals it describes: `restore_in_place` rebuilds them from the partition
/// entries this node holds, and boot zeroes them and re-folds the on-disk
/// deltas. Dropping the fields would break decode of existing checkpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatsSnapshot {
    pub size_bytes: u64,
    pub messages_count: u64,
    pub segments_count: u32,
}

/// Topic snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicSnapshot {
    pub id: usize,
    pub name: String,
    pub created_at: IggyTimestamp,
    pub stats: StatsSnapshot,
    pub partitions: Vec<PartitionSnapshot>,
    // `round_robin_counter` is intentionally NOT snapshotted. It is a local
    // load-balancing hint advanced on the `Balanced`-send read path (outside
    // the replicated apply), so each replica's value drifts independently;
    // persisting it would make the snapshot diverge per replica. Restored to 0.
    #[serde(default)]
    pub consumer_groups: Vec<(u64, ConsumerGroupSnapshot)>,
    #[serde(default)]
    pub next_consumer_group_id: u64,
    #[serde(default)]
    pub options: ResourceOptions,
    #[serde(default)]
    pub consumer_group_catalog_op: u64,
    /// Metadata op that created this topic incarnation. A reused topic id
    /// gets a new value.
    pub created_op: u64,
    /// The peer's topic incarnation that a shadow topic serves.
    #[serde(default)]
    pub shadow: Option<ShadowTopic>,
    /// The cluster that lost every disk whose topic this one restores.
    #[serde(default)]
    pub recovered_from: Option<u128>,
}

#[derive(Debug, Clone)]
pub struct Topic {
    pub id: usize,
    pub name: Arc<str>,
    pub created_at: IggyTimestamp,
    /// The client's explicit keys plus the defaults derived at admission, the
    /// single source of truth for the topic's settings. `partitions_count` is
    /// never stored here, the partitions vec is the authority. Replace it
    /// through [`Topic::set_options`] so `resolved` follows.
    pub options: ResourceOptions,
    /// Typed view of `options`, rebuilt whenever they change. Not persisted.
    pub resolved: TopicResolvedOptions,

    pub stats: Arc<TopicStats>,
    pub partitions: Vec<Partition>,
    pub round_robin_counter: Arc<AtomicUsize>,

    /// Consumer groups belonging to this topic, keyed by monotonic group id.
    /// Co-located so a stream/topic delete drops them automatically.
    ///
    /// Boxed, because a B-tree leaf reserves room for 11 values: a topic with
    /// one group holds about 330 B this way and about 1.3 KB with plain values.
    pub consumer_groups: BTreeMap<u64, Box<ConsumerGroup>>,
    /// Group name -> id, for per-topic name uniqueness + name resolution.
    pub consumer_group_index: AHashMap<Arc<str>, u64>,
    /// Monotonic group-id counter; never reused so the partition-plane offset
    /// key (keyed by group id) can't be inherited by a recreated group.
    ///
    /// Ceiling: the partition-plane offset key is `u32`, so a group id must stay
    /// within `u32::MAX` (the wire rewrite in `the server` clamps past-ceiling
    /// ids to `u32::MAX` rather than panic). ~4 billion group creates on a
    /// single topic is unreachable in practice, but the cap is real -- past it
    /// clamped wire ids all collide on `u32::MAX`, including with a live
    /// group's offset key.
    pub next_consumer_group_id: u64,
    /// Op of the last apply that changed `next_consumer_group_id` or the group
    /// set. A partition expects one allocation boundary per op, so a reader
    /// takes the catalog and this op from the same published state.
    pub consumer_group_catalog_op: u64,
    /// Metadata op that created this topic incarnation.
    pub created_op: u64,
    /// The peer's topic incarnation, for a topic of a shadow stream.
    pub shadow: Option<ShadowTopic>,
    /// The `cluster_uid` of the cluster that lost every disk, for a geo topic
    /// that a recovery restored from its store. Every replica that builds
    /// one of its partitions installs what the recovery took of it first.
    pub recovered_from: Option<u128>,
}

impl Default for Topic {
    fn default() -> Self {
        Self {
            id: 0,
            name: Arc::from(""),
            created_at: IggyTimestamp::default(),
            options: ResourceOptions::new(),
            resolved: TopicResolvedOptions::from(&ResourceOptions::new()),
            stats: Arc::new(TopicStats::default()),
            partitions: Vec::new(),
            round_robin_counter: Arc::new(AtomicUsize::new(0)),
            consumer_groups: BTreeMap::new(),
            consumer_group_index: AHashMap::default(),
            next_consumer_group_id: 0,
            consumer_group_catalog_op: 0,
            created_op: 0,
            shadow: None,
            recovered_from: None,
        }
    }
}

impl Topic {
    pub fn new(name: Arc<str>, created_at: IggyTimestamp, stream_stats: Arc<StreamStats>) -> Self {
        Self {
            id: 0,
            name,
            created_at,
            options: ResourceOptions::new(),
            resolved: TopicResolvedOptions::from(&ResourceOptions::new()),
            stats: Arc::new(TopicStats::new(stream_stats)),
            partitions: Vec::new(),
            round_robin_counter: Arc::new(AtomicUsize::new(0)),
            consumer_groups: BTreeMap::new(),
            consumer_group_index: AHashMap::default(),
            next_consumer_group_id: 0,
            consumer_group_catalog_op: 0,
            created_op: 0,
            shadow: None,
            recovered_from: None,
        }
    }

    /// Replace the stored options and rebuild the typed view from them, with
    /// the durability that the topic's mode fixes.
    pub fn set_options(&mut self, mut options: ResourceOptions) {
        self.resolved =
            store_fixed_durability(&mut options, self.shadow.map(|shadow| shadow.geo_mode));
        self.options = options;
    }

    /// Whether the topic is a geo topic.
    #[must_use]
    pub fn is_geo(&self) -> bool {
        self.resolved.topic_type == TopicType::Geo
    }

    /// Whether the deletes of removed incarnations leave the objects of the
    /// topic's partitions alone. A geo topic's objects wait for the topic's
    /// tombstone, and a shadow topic keeps none in this cluster's store.
    #[must_use]
    pub fn skips_object_deletes(&self) -> bool {
        self.is_geo() || self.shadow.is_some()
    }

    pub fn rebalance_consumer_groups(&mut self, metadata_op: u64, timestamp: IggyTimestamp) {
        for group in self.consumer_groups.values_mut() {
            group.rebalance_members(&self.partitions, metadata_op, timestamp.as_micros());
        }
    }

    /// Resolve a consumer-group identifier to its monotonic id within this
    /// topic. Numeric resolves directly; string via the name index.
    #[must_use]
    pub fn resolve_group_id(&self, group_id: &WireIdentifier) -> Option<u64> {
        match group_id {
            WireIdentifier::Numeric(id) => {
                let id = u64::from(*id);
                self.consumer_groups.contains_key(&id).then_some(id)
            }
            WireIdentifier::String(name) => self.consumer_group_index.get(name.as_str()).copied(),
        }
    }

    /// The consumer groups after the group id `after`, in id order. Group ids
    /// are never used again, so id order is creation order.
    pub fn consumer_groups_after(
        &self,
        after: Option<u64>,
        descending: bool,
    ) -> impl Iterator<Item = &ConsumerGroup> {
        Directed::new(
            self.consumer_groups
                .range(range_after(after.as_ref(), descending)),
            descending,
        )
        .map(|(_, group)| group.as_ref())
    }

    /// The list item of `group`, one of the consumer groups of this topic.
    #[must_use]
    #[allow(clippy::cast_possible_truncation, clippy::missing_panics_doc)]
    pub fn consumer_group_response(&self, group: &ConsumerGroup) -> ConsumerGroupResponse {
        ConsumerGroupResponse {
            id: group.id as u32,
            partitions_count: self.partitions.len() as u32,
            members_count: group.members.len() as u32,
            // The name was validated at create, so the fallback is unreachable.
            name: WireName::new(group.name.as_ref())
                .unwrap_or_else(|_| WireName::new("unknown").expect("valid")),
        }
    }

    /// The partitions after the partition id `after`, in id order. A create
    /// appends ids above the highest and a delete cuts the tail, so ids ascend
    /// over the vector and id order is creation order.
    #[must_use]
    pub fn partitions_after(
        &self,
        after: Option<usize>,
        descending: bool,
    ) -> Directed<std::slice::Iter<'_, Partition>> {
        slice_after(
            &self.partitions,
            |partition| partition.id,
            after,
            descending,
        )
    }

    /// [`Self::partitions_after`] and [`partition_position`] miss partitions
    /// when ids do not ascend over `partitions`. A create refuses such ids
    /// before it appends, so this guards the append itself.
    fn debug_assert_partition_ids_ascend(&self) {
        debug_assert!(
            self.partitions
                .is_sorted_by(|left, right| left.id < right.id),
            "partition ids must ascend over Topic::partitions"
        );
    }
}

/// Stream snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamSnapshot {
    pub id: usize,
    pub name: String,
    pub created_at: IggyTimestamp,
    pub stats: StatsSnapshot,
    pub topics: Vec<(usize, TopicSnapshot)>,
    #[serde(default)]
    pub options: ResourceOptions,
    /// Metadata op that created this stream incarnation. A reused stream id
    /// gets a new value, so per-stream key material never carries over.
    pub created_op: u64,
    /// The peer stream that a shadow stream holds the geo topics of.
    #[serde(default)]
    pub shadow: Option<ShadowStream>,
}

#[derive(Debug)]
pub struct Stream {
    pub id: usize,
    pub name: Arc<str>,
    pub created_at: IggyTimestamp,
    pub options: ResourceOptions,
    /// Metadata op that created this stream incarnation.
    pub created_op: u64,
    /// The peer stream whose geo topics this shadow stream holds. `None` for
    /// a stream of this cluster.
    pub shadow: Option<ShadowStream>,

    pub stats: Arc<StreamStats>,
    pub topics: IdSlab<Topic>,
    pub(crate) topic_index: AHashMap<Arc<str>, usize>,
    pub(crate) topics_by_creation: BTreeSet<(u64, usize)>,
}

impl Default for Stream {
    fn default() -> Self {
        Self {
            id: 0,
            name: Arc::from(""),
            created_at: IggyTimestamp::default(),
            options: ResourceOptions::default(),
            created_op: 0,
            shadow: None,
            stats: Arc::new(StreamStats::default()),
            topics: IdSlab::new(),
            topic_index: AHashMap::default(),
            topics_by_creation: BTreeSet::new(),
        }
    }
}

impl Clone for Stream {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            name: self.name.clone(),
            created_at: self.created_at,
            options: self.options.clone(),
            created_op: self.created_op,
            shadow: self.shadow.clone(),
            stats: self.stats.clone(),
            topics: self.topics.clone(),
            topic_index: self.topic_index.clone(),
            topics_by_creation: self.topics_by_creation.clone(),
        }
    }
}

impl Stream {
    #[must_use]
    pub fn new(name: Arc<str>, created_at: IggyTimestamp) -> Self {
        Self {
            id: 0,
            name,
            created_at,
            options: ResourceOptions::new(),
            created_op: 0,
            shadow: None,
            stats: Arc::new(StreamStats::default()),
            topics: IdSlab::new(),
            topic_index: AHashMap::default(),
            topics_by_creation: BTreeSet::new(),
        }
    }

    pub fn topics_by_created_after(
        &self,
        after: Option<(u64, usize)>,
        descending: bool,
    ) -> impl Iterator<Item = ((u64, usize), &Topic)> {
        Directed::new(
            self.topics_by_creation
                .range(range_after(after.as_ref(), descending)),
            descending,
        )
        .filter_map(|&key| Some((key, self.topics.get(key.1)?)))
    }

    #[must_use]
    pub fn with_stats(name: Arc<str>, created_at: IggyTimestamp, stats: Arc<StreamStats>) -> Self {
        Self {
            id: 0,
            name,
            created_at,
            options: ResourceOptions::new(),
            created_op: 0,
            shadow: None,
            stats,
            topics: IdSlab::new(),
            topic_index: AHashMap::default(),
            topics_by_creation: BTreeSet::new(),
        }
    }
}

/// Cross-buffer shared aggregate stats.
///
/// The metadata STM is left-right double-buffered; `create_stream` /
/// `create_topic` / snapshot restore run on BOTH buffers (Absorb
/// re-dispatches each op), which would mint a distinct `Arc<StreamStats>` /
/// `Arc<TopicStats>` per buffer. Aggregate message/size counters are
/// `AtomicU64`s the partition plane increments DIRECTLY (outside the consensus
/// op-log), so per-buffer Arcs silently drop those increments on a buffer swap
/// (a read lands on the other, un-incremented buffer -- hence the
/// `messages_count_inconsistent` naming). This registry hands both buffers the
/// SAME `Arc` (get-or-create by id), so a direct increment is visible on every
/// read.
///
/// Shared across buffers and reader shards via `Arc` (a `StreamsInner` clone
/// shares it). Shard 0's writer owns the map mutations that ride the op-log,
/// but it is NOT the only writer: [`Self::partition`] is a get-or-create the
/// owning shard's reconciler calls when it materializes a namespace, and boot
/// recovery calls it from every shard at once. The `Mutex` is load-bearing for
/// that concurrency, not merely for `Sync`. Ids are deterministic across
/// replicas (same op order), so both buffers resolve the same key.
///
/// Every eviction here therefore runs twice, once per buffer, and the second
/// run is deferred. Two properties keep that from doing damage, and neither is
/// guaranteed by the `Absorb` trait:
///
/// * `WriteCell::apply` is `append(cmd).publish()`, so a batch is one op. Batch
///   two and a delete could be absorbed on the second buffer AFTER a create
///   that re-minted the same id, and the delete would then evict the new
///   partition's entry. The one multi-op batch,
///   `Streams::remove_consumer_group_members`, touches no entry here.
/// * `left_right` drains the previous batch's `absorb_second` before the
///   current batch's `absorb_first` (0.11.8 `write.rs`), which is an
///   implementation detail, not a contract -- which is why the workspace
///   manifest pins `left-right` to `=0.11.8` rather than floating 0.11.x.
///
/// Narrowing both, `fetch_partition_build_inputs` refuses to register a
/// partition the committed topic does not list. It does not close the window:
/// the check reads the left-right READ side, and the eviction lands in
/// `absorb_first` on the write side, so a get-or-create between that apply and
/// the next `publish()` still sees the partition listed and can mint the entry
/// back. What it does buy is that the resurrected entry carries an id the
/// evicting op named, so the deferred `absorb_second` run evicts it again.
///
/// It also carries the [`PartitionDirectory`]: the same node-local, cross-shard
/// lifetime, for partitions this node hears about but does not store.
#[derive(Debug, Default)]
pub struct StatsRegistry {
    node: Arc<NodeStats>,
    streams: std::sync::Mutex<AHashMap<usize, Arc<StreamStats>>>,
    topics: std::sync::Mutex<AHashMap<(usize, usize), Arc<TopicStats>>>,
    partitions: std::sync::Mutex<AHashMap<(usize, usize, usize), PartitionEntry>>,
    directory: PartitionDirectory,
}

/// Shared partition counters plus the identity of the partition they count.
#[derive(Debug)]
struct PartitionEntry {
    stats: Arc<PartitionStats>,
    /// The committed [`Partition::created_revision`] these counters belong to.
    ///
    /// Slab keys are recycled, so the key alone does not say WHICH partition an
    /// entry counts. [`StatsRegistry::retain_from_snapshot`] is where that
    /// matters: a donor that recycled a key would otherwise leave the receiver
    /// holding the dead occupant's counters, and `rebuild_parent_totals` then
    /// makes them the topic and stream totals.
    created_revision: u64,
}

/// Partition counters and node totals read under one hold of the partition
/// map guard.
struct CounterSample {
    partitions: AHashMap<(usize, usize, usize), (u64, u64, u32)>,
    node: NodeStatsSample,
}

impl StatsRegistry {
    #[must_use]
    pub const fn directory(&self) -> &PartitionDirectory {
        &self.directory
    }

    /// The totals of every stream this node holds.
    #[must_use]
    pub fn node(&self) -> &NodeStats {
        &self.node
    }

    pub(crate) fn stream(&self, id: usize) -> Arc<StreamStats> {
        self.streams
            .lock()
            .expect("stats registry mutex poisoned")
            .entry(id)
            .or_insert_with(|| Arc::new(StreamStats::new(Arc::clone(&self.node))))
            .clone()
    }

    fn topic(
        &self,
        stream_id: usize,
        topic_id: usize,
        parent: Arc<StreamStats>,
    ) -> Arc<TopicStats> {
        self.topics
            .lock()
            .expect("stats registry mutex poisoned")
            .entry((stream_id, topic_id))
            .or_insert_with(|| Arc::new(TopicStats::new(parent)))
            .clone()
    }

    /// Get-or-create the shared per-partition stats. The owning shard calls
    /// this when it materializes the partition; any shard's `get_topic` reply
    /// reads the same `Arc`, so partition-plane counters are visible
    /// cross-shard without a gather.
    ///
    /// Takes the committed record rather than a bare id, because a fresh entry
    /// inherits its `created_revision`, the identity `retain_from_snapshot`
    /// compares against.
    ///
    /// Caller contract, unchecked either way: `partition` must be the committed
    /// record listed under `(stream_id, topic_id)`, and `parent` the committed
    /// topic's own `Arc`. A fresh entry inherits both without comparing them to
    /// anything, so a record from another topic seeds the identity gate with a
    /// revision that never matches, and a parent from another topic sends this
    /// partition's increments into a stranger's totals for the entry's whole
    /// life. Read all three out of one `streams().read` (see
    /// `fetch_partition_build_inputs` in the reconciler) and both hold by
    /// construction.
    ///
    /// # Panics
    /// If the registry mutex is poisoned.
    pub fn partition(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition: &Partition,
        parent: Arc<TopicStats>,
    ) -> Arc<PartitionStats> {
        self.partitions
            .lock()
            .expect("stats registry mutex poisoned")
            .entry((stream_id, topic_id, partition.id))
            .or_insert_with(|| PartitionEntry {
                stats: Arc::new(PartitionStats::new(parent)),
                created_revision: partition.created_revision,
            })
            .stats
            .clone()
    }

    /// Read-only lookup for reply builders: `None` until the owning shard
    /// materializes the partition.
    ///
    /// # Panics
    /// If the registry mutex is poisoned.
    pub fn partition_get(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> Option<Arc<PartitionStats>> {
        self.partitions
            .lock()
            .expect("stats registry mutex poisoned")
            .get(&(stream_id, topic_id, partition_id))
            .map(|entry| entry.stats.clone())
    }

    /// Roll a deleted stream out of the node totals and drop every entry under
    /// it. Each topic goes as in [`Self::remove_topic`], partitions first, so
    /// no total loses the same bytes twice.
    ///
    /// Keyed off the committed tree the caller still holds, not a predicate
    /// sweep: every entry in the three maps was inserted under ids taken from
    /// that tree, so walking it names all of them, and a `retain` would instead
    /// walk every entry on the node per deleted stream.
    fn remove_stream(&self, id: usize, stream: &Stream) {
        for (topic_id, topic) in &stream.topics {
            let partition_ids: Vec<usize> = topic
                .partitions
                .iter()
                .map(|partition| partition.id)
                .collect();
            self.remove_topic(id, topic_id, &partition_ids);
        }
        let stream = self
            .streams
            .lock()
            .expect("stats registry mutex poisoned")
            .remove(&id);
        // Settles on the node what the topics did not account for, as
        // `remove_topic` does on the stream.
        if let Some(stream) = stream {
            stream.zero_out_all();
        }
    }

    /// Roll a deleted topic out of its stream and drop every entry under it.
    ///
    /// `partition_ids` comes off the committed topic the caller is about to
    /// drop. Keyed, not swept: see [`Self::remove_partitions`].
    fn remove_topic(&self, stream_id: usize, topic_id: usize, partition_ids: &[usize]) {
        // Partitions first: each one's rollback cascades through its parent
        // topic into the stream, so zeroing the topic ahead of them would
        // subtract the same bytes from the stream twice.
        self.remove_partitions(stream_id, topic_id, partition_ids);
        let topic = self
            .topics
            .lock()
            .expect("stats registry mutex poisoned")
            .remove(&(stream_id, topic_id));
        // Whatever the topic still counts after the loop above is what its
        // partitions did not account for: a snapshot restore that stored a
        // total this node's partition entries never contributed, or bytes a
        // partition kept adding after its own entry was evicted. Swapping it
        // out settles that residue on the stream instead of stranding it.
        if let Some(topic) = topic {
            topic.zero_out_all();
        }
    }

    /// Roll the named partitions out of their parents and drop their entries.
    ///
    /// Both halves are load-bearing. A partition reports by incrementing its
    /// parents through the `Arc`, so evicting alone strands what it contributed
    /// in the topic and stream totals. And zeroing alone leaves an entry that
    /// outlives its ids: a topic's slab key is recycled by the next
    /// `create_topic`, and `DeletePartitions` truncates the tail so the next
    /// `CreatePartitions` mints the freed ids again.
    ///
    /// Ids, never positions. `DeletePartitions` truncates the tail of a `Vec`,
    /// and a count-based predicate (`id >= retained`) only picks the same set
    /// while ids happen to be dense; when they are not it evicts and zeroes a
    /// SURVIVING partition, which strips its bytes from the parents and resets
    /// the offset its clients store against.
    ///
    /// # Panics
    /// If the registry mutex is poisoned.
    pub fn remove_partitions(&self, stream_id: usize, topic_id: usize, removed_ids: &[usize]) {
        // Keyed removes, not a predicate: the ids are known, and a predicate
        // makes the map walk every entry on the node to drop a handful of them.
        // Bulk deletes call this per topic, so that walk squares.
        let dropped: Vec<Arc<PartitionStats>> = {
            let mut entries = self
                .partitions
                .lock()
                .expect("stats registry mutex poisoned");
            removed_ids
                .iter()
                .filter_map(|partition_id| entries.remove(&(stream_id, topic_id, *partition_id)))
                .map(|entry| entry.stats)
                .collect()
        };
        // Guard released first: the rollback cascades into parent totals, which
        // the partition map has no part in.
        for stats in dropped {
            stats.zero_out_all();
        }
    }

    /// Drop every entry the snapshot does not describe, keeping the rest.
    ///
    /// Used by the in-place restore (state transfer), which replaces the whole
    /// stream tree but must not replace the registry: partition counters live
    /// only here (never snapshotted), so survivors have to keep their `Arc`s
    /// or every already-materialized partition reads (0,0,0,0) forever. Slab
    /// keys are recycled, so anything the snapshot dropped has to go with it.
    ///
    /// A partition key is kept only when the snapshot's `created_revision`
    /// matches the entry's. The key alone says nothing about identity: behind a
    /// donor that deleted and re-created a partition into the same slot, a
    /// key-only retain hands the new occupant the dead one's counters, and
    /// [`Self::rebuild_parent_totals`] then makes them the topic and stream
    /// totals. Dropping the mismatch instead costs one re-registration by the
    /// reconciler, which folds the on-disk delta back in.
    ///
    /// # Panics
    /// If the registry mutex is poisoned.
    fn retain_from_snapshot(&self, snapshot: &StreamsSnapshot) {
        let mut live_streams: AHashSet<usize> = AHashSet::new();
        let mut live_topics: AHashSet<(usize, usize)> = AHashSet::new();
        let mut live_partitions: AHashMap<(usize, usize, usize), u64> = AHashMap::new();
        for (stream_key, stream) in &snapshot.items {
            live_streams.insert(*stream_key);
            for (topic_key, topic) in &stream.topics {
                live_topics.insert((*stream_key, *topic_key));
                for partition in &topic.partitions {
                    live_partitions.insert(
                        (*stream_key, *topic_key, partition.id),
                        partition.created_revision,
                    );
                }
            }
        }
        self.streams
            .lock()
            .expect("stats registry mutex poisoned")
            .retain(|id, _| live_streams.contains(id));
        self.topics
            .lock()
            .expect("stats registry mutex poisoned")
            .retain(|key, _| live_topics.contains(key));
        // Zeroing is the other half of the eviction, exactly as in
        // [`Self::remove_partitions`]: a stale incarnation still mounted holds
        // the same `Arc`, and its `ConfirmRemove` rolls those counters back
        // through it. `rebuild_parent_totals` runs right after this and counts
        // only survivors, so an entry dropped full leaves that later rollback
        // to come out of a live sibling's totals.
        let dropped: Vec<Arc<PartitionStats>> = {
            let mut entries = self
                .partitions
                .lock()
                .expect("stats registry mutex poisoned");
            entries
                .extract_if(|key, entry| {
                    live_partitions
                        .get(key)
                        .is_none_or(|created_revision| *created_revision != entry.created_revision)
                })
                .map(|(_, entry)| entry.stats)
                .collect()
        };
        // Guard released first: the rollback cascades into parent totals, which
        // the partition map has no part in.
        for stats in dropped {
            stats.zero_out_all();
        }
    }

    /// Recompute every topic, stream and node total as the sum of the partition
    /// entries this node holds.
    ///
    /// A snapshot carries the DONOR's topic and stream totals, but partition
    /// counters are node-local and never snapshotted: they keep moving on the
    /// receiver while the snapshot is captured, shipped and installed. Storing
    /// the donor's totals over the receiver's own children leaves
    /// `topic < sum(partitions)` as the ordinary post-transfer shape, and the
    /// next delete then subtracts a child from a parent that never counted it.
    /// Every rollback in this file assumes `parent == sum(children)`; this is
    /// where that gets re-established.
    ///
    /// Partitions this node has not materialized yet contribute nothing, the
    /// same convergence boot relies on: the reconciler registers each one and
    /// folds its on-disk delta in as it goes.
    ///
    /// The counters are sampled under the guard and summed without it: the walk
    /// visits every partition in the tree, and the same mutex is on the
    /// get-or-create path the reconciler and every shard's boot recovery take.
    /// Holding it across the walk would serialize them behind it.
    ///
    /// The guard fences the MAP, never the counters, which the data plane
    /// reaches through the `Arc` regardless. Topic and stream totals are
    /// stored, so each loses every change other shards make to its partitions
    /// between the sample and that store, however many the walk lets through.
    /// The saturating rollback absorbs that residue; quiescing the data plane
    /// for a metadata install would cost far more than it buys.
    ///
    /// The node totals move by the difference between the rebuilt sums and
    /// their own sample instead, so the changes made during the walk stay on
    /// them. Only a change that lands while the sample is taken can miscount,
    /// either way: one on a partition already sampled is lost, and one caught
    /// between its partition and the node is counted twice. After a walk that
    /// raced, the node no longer equals the sum of the stream totals, and a
    /// delete of such a stream leaves the difference on the node until the
    /// next rebuild or a restart.
    ///
    /// # Panics
    /// If the registry mutex is poisoned.
    fn rebuild_parent_totals(&self, streams: &IdSlab<Arc<Stream>>) {
        let sample = self.sample_counters();
        self.rebuild_from_sample(streams, &sample);
    }

    /// The node totals are read under the same guard as the partitions, so an
    /// entry registered after the partition sample cannot add to the node
    /// ahead of the node sample.
    fn sample_counters(&self) -> CounterSample {
        let entries = self
            .partitions
            .lock()
            .expect("stats registry mutex poisoned");
        let partitions = entries
            .iter()
            .map(|(key, entry)| {
                (
                    *key,
                    (
                        entry.stats.size_bytes_inconsistent(),
                        entry.stats.messages_count_inconsistent(),
                        entry.stats.segments_count_inconsistent(),
                    ),
                )
            })
            .collect();
        let node = self.node.sample();
        drop(entries);
        CounterSample { partitions, node }
    }

    fn rebuild_from_sample(&self, streams: &IdSlab<Arc<Stream>>, sample: &CounterSample) {
        let mut node_size_bytes = 0u64;
        let mut node_messages_count = 0u64;
        let mut node_segments_count = 0u64;
        let mut partitions_with_segments = 0u64;
        for (stream_key, stream) in streams {
            let mut stream_size_bytes = 0u64;
            let mut stream_messages_count = 0u64;
            let mut stream_segments_count = 0u32;
            for (topic_key, topic) in &stream.topics {
                let mut topic_size_bytes = 0u64;
                let mut topic_messages_count = 0u64;
                let mut topic_segments_count = 0u32;
                for partition in &topic.partitions {
                    let Some((size_bytes, messages_count, segments_count)) = sample
                        .partitions
                        .get(&(stream_key, topic_key, partition.id))
                    else {
                        continue;
                    };
                    topic_size_bytes = topic_size_bytes.saturating_add(*size_bytes);
                    topic_messages_count = topic_messages_count.saturating_add(*messages_count);
                    topic_segments_count = topic_segments_count.saturating_add(*segments_count);
                    if *segments_count > 0 {
                        partitions_with_segments += 1;
                    }
                }
                topic.stats.store_from_snapshot(
                    topic_size_bytes,
                    topic_messages_count,
                    topic_segments_count,
                );
                stream_size_bytes = stream_size_bytes.saturating_add(topic_size_bytes);
                stream_messages_count = stream_messages_count.saturating_add(topic_messages_count);
                stream_segments_count = stream_segments_count.saturating_add(topic_segments_count);
            }
            stream.stats.store_from_snapshot(
                stream_size_bytes,
                stream_messages_count,
                stream_segments_count,
            );
            node_size_bytes = node_size_bytes.saturating_add(stream_size_bytes);
            node_messages_count = node_messages_count.saturating_add(stream_messages_count);
            node_segments_count =
                node_segments_count.saturating_add(u64::from(stream_segments_count));
        }
        self.node.apply_rebuilt(
            sample.node,
            node_size_bytes,
            node_messages_count,
            node_segments_count,
            partitions_with_segments,
        );
    }
}

define_state! {
    Streams {
        pub(crate) index: AHashMap<Arc<str>, usize>,
        // Each stream sits behind an `Arc`, so a checkpoint capture copies
        // pointers. Change a stream only through `IdSlab::make_mut`, which
        // copies it while a capture still shares it.
        pub items: IdSlab<Arc<Stream>>,
        // Monotonic counter bumped by every commit that creates, removes or
        // truncates partitions, by the final consumer group delete, and by a
        // few ownership and lifecycle commits. Each new partition takes it as
        // `Partition::created_revision`, which peers compare as the partition
        // incarnation, so no bump may move or go away. Readers of
        // `recent_partition_changes` use it as their cursor. Deterministic
        // across replicas: same ops, same order.
        pub revision: u64,
        // Changes with the set of partition incarnations, never with a
        // truncation. Keys the caches that the retirement sweep builds from
        // that set.
        pub namespace_revision: u64,
        // Newest op that recorded a retirement debt. Rebuilt on restore.
        pub retirement_debt_revision: u64,
        // Debts the newest commits recorded, so a debt reader absorbs only new
        // ones without a walk. A restore starts it empty.
        pub(crate) recent_retirement_debts: RecentRetirementDebts,
        pub lifecycle_intents: BTreeMap<u64, LifecycleIntent>,
        // The keys of `lifecycle_intents` ordered by stream and topic, so a
        // blocker query visits only its own scope. Rebuilt on restore.
        pub(crate) lifecycle_scopes: BTreeSet<LifecycleScope>,
        // The context of the intent a `CompleteLifecycle` is finishing, so its
        // delete records name the request and the requester.
        pub(crate) finalizing_lifecycle: Option<ApplyContext>,
        // Set while a `ShadowTopic` op applies, the one writer of shadow
        // streams.
        pub(crate) shadow_write: bool,
        // The geo peers that never return, by origin name.
        pub retired_origins: BTreeMap<String, RetiredOrigin>,
        // The membership revision, the admission operations and their requests.
        pub cluster: ClusterState,
        // Rebuilt after membership changes and restore; ticks visit only open transitions.
        pub(crate) pending_revocations: BTreeMap<(usize, usize, u64, usize), ConsumerGroupOwnershipTransition>,
        // Locations are (stream, topic, group, member); never persisted.
        pub(crate) consumer_group_members: AHashMap<u128, Vec<(usize, usize, u64, usize)>>,
        pub(crate) placement_index: PlacementIndex,
        pub(crate) catalog_counts: CatalogCounts,
        // Partition changes of the newest commits, so placement and the
        // reconcilers catch up without a walk. A restore starts it empty.
        pub(crate) recent_partition_changes: RecentPartitionChanges,
        // Shared aggregate stats, one `Arc` per stream/topic across both
        // left-right buffers (see `StatsRegistry`). Not snapshotted -- rebuilt
        // as streams/topics restore.
        pub stats_registry: Arc<StatsRegistry>,
        // `(created_at micros, stream id)` of every stream, so a page in
        // creation order seeks by key. Never persisted, rebuilt on restore.
        pub(crate) created_index: BTreeSet<(u64, usize)>,
    }
}

impl StreamsInner {
    /// The streams after `after` in creation order, newest first when
    /// `descending`. The key of a stream is `(created_at micros, stream id)`.
    pub fn streams_by_created(
        &self,
        after: Option<(u64, usize)>,
        descending: bool,
    ) -> impl Iterator<Item = ((u64, usize), &Stream)> {
        Directed::new(
            self.created_index
                .range(range_after(after.as_ref(), descending)),
            descending,
        )
        .filter_map(|&key| {
            let stream = self.items.get(key.1)?;
            (stream.created_at.as_micros() == key.0).then_some((key, stream.as_ref()))
        })
    }
}

/// A partition owing a retirement: `(namespace, created_revision, debt_op)`.
pub type OwedRetirement = (IggyNamespace, u64, u64);

/// Debt entries [`RecentRetirementDebts`] keeps. A reader that falls further
/// behind rescans the tree.
pub(crate) const RECENT_RETIREMENT_DEBTS_RETAINED: usize = 65_536;

/// Entries that recent commits recorded, oldest first, each stamped with its
/// commit. Only the newest `RETAINED` stay, so a reader that last looked
/// before [`Self::since`] can answer must start over.
#[derive(Debug, Clone)]
pub(crate) struct RecentEntries<T, const RETAINED: usize> {
    entries: VecDeque<(u64, T)>,
    /// Newest stamp whose entries are gone, evicted or never recorded.
    forgotten_through: u64,
}

impl<T, const RETAINED: usize> RecentEntries<T, RETAINED> {
    /// A feed that holds nothing recorded through `stamp`, as after a restore.
    pub(crate) const fn after(stamp: u64) -> Self {
        Self {
            entries: VecDeque::new(),
            forgotten_through: stamp,
        }
    }

    /// Every entry recorded after `stamp`, or `None` when some of them are no
    /// longer recorded.
    pub(crate) fn since(&self, stamp: u64) -> Option<impl Iterator<Item = &(u64, T)>> {
        (self.forgotten_through <= stamp).then(|| {
            let first = self
                .entries
                .partition_point(|(recorded, _)| *recorded <= stamp);
            self.entries.range(first..)
        })
    }

    fn push(&mut self, stamp: u64, entry: T) {
        if self.entries.len() == RETAINED
            && let Some((evicted, _)) = self.entries.pop_front()
        {
            self.forgotten_through = evicted;
        }
        self.entries.push_back((stamp, entry));
    }
}

impl<T, const RETAINED: usize> Default for RecentEntries<T, RETAINED> {
    fn default() -> Self {
        Self::after(0)
    }
}

/// Retirement debts of recent commits, each stamped with the op that recorded
/// it.
pub(crate) type RecentRetirementDebts =
    RecentEntries<RetirementDebt, RECENT_RETIREMENT_DEBTS_RETAINED>;

/// What one commit did to a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionChangeKind {
    Created,
    Removed,
    Truncated,
    /// A consumer group of the partition's topic was deleted, so the group's
    /// offsets on the partition are now dead.
    ConsumerGroupDeleted,
    /// The partition's topic turned tiered storage on, so every replica of
    /// the partition starts its chain file.
    TieringEnabled,
}

/// One partition change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionChange {
    pub namespace: IggyNamespace,
    pub created_revision: u64,
    pub kind: PartitionChangeKind,
    /// Whether the deletes of removed incarnations leave the partition's
    /// objects alone, see [`Topic::skips_object_deletes`].
    pub skips_object_deletes: bool,
}

/// Partition changes of recent commits, each stamped with the `revision` its
/// commit bumped `StreamsInner::revision` to.
///
/// The applies that bump `revision` push here. Creates, removals, truncates
/// and the final consumer group delete push one entry per partition they
/// touch. `begin_lifecycle`, `RemoveConsumerGroupMembers` and
/// `CompleteConsumerGroupRevocation` push nothing: what they change is read by
/// reconciler duties that run on every wake.
pub(crate) type RecentPartitionChanges =
    RecentEntries<PartitionChange, RECENT_PARTITION_CHANGES_RETAINED>;

/// Server-originated request that advances a partition's delete watermark.
///
/// `up_to_offset` is resolved on the owning shard from a client
/// `DeleteSegments` count, then replicated through metadata so every replica
/// applies the same monotonic watermark (see [`Partition::deleted_up_to_offset`]).
#[derive(Debug, Clone)]
pub struct TruncatePartitionRequest {
    pub stream_id: WireIdentifier,
    pub topic_id: WireIdentifier,
    pub partition_id: u32,
    pub up_to_offset: u64,
    /// `created_revision` captured with the offset on its owner. Absent in
    /// unresolved-target rejections and owner-missing no-ops.
    pub expected_history: Option<u64>,
}

impl WireEncode for TruncatePartitionRequest {
    fn encoded_size(&self) -> usize {
        self.stream_id.encoded_size()
            + self.topic_id.encoded_size()
            + 4
            + 8
            + self.expected_history.map_or(0, |_| size_of::<u64>())
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        buf.put_u32_le(self.partition_id);
        buf.put_u64_le(self.up_to_offset);
        if let Some(created_revision) = self.expected_history {
            buf.put_u64_le(created_revision);
        }
    }
}

impl WireDecode for TruncatePartitionRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let (stream_id, mut pos) = WireIdentifier::decode(buf)?;
        let (topic_id, n) = WireIdentifier::decode(&buf[pos..])?;
        pos += n;
        let partition_slice = buf.get(pos..pos + 4).ok_or_else(|| {
            iggy_binary_protocol::WireError::UnexpectedEof {
                offset: pos,
                need: 4,
                have: buf.len().saturating_sub(pos),
            }
        })?;
        let partition_id = u32::from_le_bytes(partition_slice.try_into().expect("4 bytes"));
        pos += 4;
        let offset_slice = buf.get(pos..pos + 8).ok_or_else(|| {
            iggy_binary_protocol::WireError::UnexpectedEof {
                offset: pos,
                need: 8,
                have: buf.len().saturating_sub(pos),
            }
        })?;
        let up_to_offset = u64::from_le_bytes(offset_slice.try_into().expect("8 bytes"));
        pos += 8;
        let expected_history = if pos == buf.len() {
            None
        } else {
            let history_size = size_of::<u64>();
            let history = buf.get(pos..pos + history_size).ok_or_else(|| {
                iggy_binary_protocol::WireError::UnexpectedEof {
                    offset: pos,
                    need: history_size,
                    have: buf.len().saturating_sub(pos),
                }
            })?;
            pos += history_size;
            Some(u64::from_le_bytes(history.try_into().expect("8 bytes")))
        };
        Ok((
            Self {
                stream_id,
                topic_id,
                partition_id,
                up_to_offset,
                expected_history,
            },
            pos,
        ))
    }
}

impl StateHandler for TruncatePartitionRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        // The committed form of a client `DeleteSegments`: an unresolvable
        // target commits as a rejection, so the outcome is recorded against
        // the client's request id (its retry dedups) while surfacing the
        // typed error an empty ack would swallow.
        let (namespace, created_revision, skips_object_deletes) = {
            let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
                return ApplyReply::err(TruncatePartitionResult::StreamNotFound);
            };
            if state.refuses_shadow_write(stream_id) {
                return ApplyReply::err(TruncatePartitionResult::ShadowStreamReadOnly);
            }
            let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
                return ApplyReply::err(TruncatePartitionResult::TopicNotFound);
            };
            if state.lifecycle_blocks(stream_id, Some(topic_id)) {
                return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
            }

            let Some(stream) = state.items.get(stream_id) else {
                return ApplyReply::err(TruncatePartitionResult::StreamNotFound);
            };
            let Some(topic) = stream.topics.get(topic_id) else {
                return ApplyReply::err(TruncatePartitionResult::TopicNotFound);
            };
            let skips_object_deletes = topic.skips_object_deletes();
            let Some(index) = topic
                .partitions
                .iter()
                .position(|partition| partition.id == self.partition_id as usize)
            else {
                return ApplyReply::err(TruncatePartitionResult::PartitionNotFound);
            };
            let partition = &topic.partitions[index];
            if self
                .expected_history
                .is_some_and(|created_revision| created_revision != partition.created_revision)
            {
                return ApplyReply::err(TruncatePartitionResult::HistoryChanged);
            }
            let truncated = (
                IggyNamespace::new(stream_id, topic_id, partition.id),
                partition.created_revision,
                skips_object_deletes,
            );
            // Monotonic within the resolved history.
            if self.up_to_offset > partition.deleted_up_to_offset
                && let Some(partition) = state
                    .items
                    .make_mut(stream_id)
                    .and_then(|stream| stream.topics.get_mut(topic_id))
                    .and_then(|topic| topic.partitions.get_mut(index))
            {
                partition.deleted_up_to_offset = self.up_to_offset;
            }
            truncated
        };
        // Bump and record on every applied truncate (partition resolved), even
        // when the watermark did not advance. A client `DeleteSegments`
        // re-resolving to an already-committed offset must still re-drive the
        // reconciler so segments the consumer barrier has since released are
        // removed -- legacy `delete_segments` re-evaluates the barrier on every
        // call. The watermark itself stays monotonic (set above); only the
        // reconcile-trigger fires unconditionally.
        state.revision = state.revision.wrapping_add(1);
        state.recent_partition_changes.push(
            state.revision,
            PartitionChange {
                namespace,
                created_revision,
                kind: PartitionChangeKind::Truncated,
                skips_object_deletes,
            },
        );
        ApplyReply::ok(Bytes::new())
    }
}

collect_handlers! {
    Streams {
        CreateStream,
        UpdateStreamResolved,
        DeleteStream,
        CreateTopicWithAssignments,
        UpdateTopicResolved,
        DeleteTopic,
        CreatePartitionsWithAssignments,
        DeletePartitions,
        // Consumer groups are co-located under the topic, so the Streams STM
        // applies these too. `Join`/`Leave` use the enriched request types from
        // `crate::stm::consumer_group` (imported above) which carry the VSR
        // client id.
        CreateConsumerGroup,
        DeleteConsumerGroup,
        JoinConsumerGroup,
        LeaveConsumerGroup,
        RemoveConsumerGroupMember,
        CompleteConsumerGroupRevocation,
        TruncatePartition,
        CompleteLifecycle,
        RewrapStreamKeys,
        ShadowTopic,
        RetireGeoOrigin,
        ManageClusterResolved,
        BindClusterNode,
    }
    internal { RefreshConsumerGroupSession, RemoveConsumerGroupMembers, RecordRetirementDebt }
}

/// The retirement debts of one committed `FinalizeSession`. Never decoded from
/// the wire: the op body carries them.
#[derive(Debug, Clone)]
pub struct RecordRetirementDebtRequest {
    pub debts: Vec<RetirementDebt>,
}

impl StateHandler for RecordRetirementDebtRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let op = state.apply_context.metadata_op;
        for debt in &self.debts {
            let namespace = IggyNamespace::from_raw(debt.namespace);
            // A recreated incarnation never inherits an older one's debt. Read
            // first: `make_mut` copies a stream that a checkpoint capture shares.
            let owes = state
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .and_then(|topic| find_partition(&topic.partitions, namespace.partition_id()))
                .is_some_and(|partition| partition.created_revision == debt.created_revision);
            if !owes {
                continue;
            }
            let Some(partition) = state
                .items
                .make_mut(namespace.stream_id())
                .and_then(|stream| stream.topics.get_mut(namespace.topic_id()))
                .and_then(|topic| {
                    find_partition_mut(&mut topic.partitions, namespace.partition_id())
                })
            else {
                continue;
            };
            partition.retirement_debt_op = partition.retirement_debt_op.max(op);
            state.retirement_debt_revision = state.retirement_debt_revision.max(op);
            state.recent_retirement_debts.push(op, *debt);
        }
        ApplyReply::ok(Bytes::new())
    }
}

impl StreamsInner {
    #[must_use]
    pub const fn resource_counts(&self) -> ResourceCounts {
        ResourceCounts {
            streams: self.items.len(),
            topics: self.catalog_counts.topics,
            partitions: self.placement_index.partitions,
            consumer_groups: self.catalog_counts.consumer_groups,
        }
    }

    /// Rebuild derived group metadata after membership/revocation changes or restore.
    /// A session refresh changes no membership, so it re-indexes only the groups it
    /// rebalances instead of calling this. A tree built by hand needs it too:
    /// member removals find their groups through this index.
    pub fn recompute_consumer_group_metadata(&mut self) {
        self.pending_revocations.clear();
        for memberships in self.consumer_group_members.values_mut() {
            memberships.clear();
        }
        for (stream_id, stream) in &self.items {
            for (topic_id, topic) in &stream.topics {
                for group in topic.consumer_groups.values() {
                    group.index_pending_revocations(
                        stream_id,
                        topic_id,
                        &mut self.pending_revocations,
                    );
                    for (member_id, member) in &group.members {
                        self.consumer_group_members
                            .entry(member.client_id)
                            .or_default()
                            .push((stream_id, topic_id, group.id, member_id));
                    }
                }
            }
        }
        self.consumer_group_members
            .retain(|_, memberships| !memberships.is_empty());
    }

    /// Takes partitions a commit removed out of the placement indexes, after
    /// that commit bumped `revision`.
    fn retire_partitions(
        &mut self,
        stream_id: usize,
        topic_id: usize,
        partitions: &[Partition],
        skips_object_deletes: bool,
    ) {
        for partition in partitions {
            self.placement_index.remove(partition);
            self.recent_partition_changes.push(
                self.revision,
                PartitionChange {
                    namespace: IggyNamespace::new(stream_id, topic_id, partition.id),
                    created_revision: partition.created_revision,
                    kind: PartitionChangeKind::Removed,
                    skips_object_deletes,
                },
            );
        }
    }

    /// Records `kind` for every partition of one topic, after its commit
    /// bumped `revision`.
    pub(crate) fn record_topic_partition_changes(
        &mut self,
        stream_id: usize,
        topic_id: usize,
        kind: PartitionChangeKind,
    ) {
        let Some(topic) = self
            .items
            .get(stream_id)
            .and_then(|stream| stream.topics.get(topic_id))
        else {
            return;
        };
        for partition in &topic.partitions {
            self.recent_partition_changes.push(
                self.revision,
                PartitionChange {
                    namespace: IggyNamespace::new(stream_id, topic_id, partition.id),
                    created_revision: partition.created_revision,
                    kind,
                    skips_object_deletes: topic.skips_object_deletes(),
                },
            );
        }
    }

    /// Every partition change after `revision`. `None` when the feed no
    /// longer holds all of them, or when `revision` is ahead of this state, so
    /// the reader must rebuild what it derived from the tree.
    #[must_use]
    pub fn partition_changes_since(
        &self,
        revision: u64,
    ) -> Option<impl Iterator<Item = &PartitionChange>> {
        if revision > self.revision {
            return None;
        }
        self.recent_partition_changes
            .since(revision)
            .map(|changes| changes.map(|(_, change)| change))
    }

    /// Whether a client command must leave the stream `stream_id` alone,
    /// because it is a shadow stream. A `ShadowTopic` op changes it, and so
    /// does the end of a lifecycle that such an op began.
    pub(crate) fn refuses_shadow_write(&self, stream_id: usize) -> bool {
        !self.shadow_write
            && self.finalizing_lifecycle.is_none()
            && self
                .items
                .get(stream_id)
                .is_some_and(|stream| stream.shadow.is_some())
    }

    /// Whether a client delete must leave the stream `stream_id` alone: a
    /// shadow stream takes one only once its origin retired.
    pub(crate) fn refuses_shadow_delete(&self, stream_id: usize) -> bool {
        self.refuses_shadow_write(stream_id) && !self.serves_retired_origin(stream_id)
    }

    /// Whether `stream_id` is a shadow stream of a retired origin.
    #[must_use]
    pub fn serves_retired_origin(&self, stream_id: usize) -> bool {
        self.items
            .get(stream_id)
            .and_then(|stream| stream.shadow.as_ref())
            .is_some_and(|source| self.retired_origins.contains_key(&source.origin))
    }

    /// Whether a client command may not give a stream `name`, which only a
    /// shadow stream takes.
    pub(crate) fn refuses_stream_name(&self, name: &str) -> bool {
        !self.shadow_write && is_shadow_stream_name(name)
    }

    /// Resolve a wire stream identifier to its committed slab id, `None` when
    /// the stream does not exist.
    #[must_use]
    pub fn resolve_stream_id(&self, identifier: &WireIdentifier) -> Option<usize> {
        match identifier {
            WireIdentifier::Numeric(id) => {
                let id = *id as usize;
                if self.items.contains(id) {
                    Some(id)
                } else {
                    None
                }
            }
            WireIdentifier::String(name) => self.index.get(name.as_str()).copied(),
        }
    }

    /// Resolve a wire topic identifier within the stream already resolved to
    /// slab id `stream_id` to its committed slab id, `None` when the stream or
    /// topic does not exist.
    #[must_use]
    pub fn resolve_topic_id(&self, stream_id: usize, identifier: &WireIdentifier) -> Option<usize> {
        let stream = self.items.get(stream_id)?;
        match identifier {
            WireIdentifier::Numeric(id) => {
                let id = *id as usize;
                if stream.topics.contains(id) {
                    Some(id)
                } else {
                    None
                }
            }
            WireIdentifier::String(name) => stream.topic_index.get(name.as_str()).copied(),
        }
    }
}

/// Metadata identity for a consumer operation, independent of unrelated groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollMetadata {
    created_revision: u64,
    group: Option<(u64, u64)>,
    client_id: u128,
}

impl PollMetadata {
    #[must_use]
    pub const fn context(&self, metadata_op: u64) -> PartitionContext {
        PartitionContext {
            incarnation: self.created_revision,
            owner_generation: match self.group {
                Some((_, generation)) => generation,
                None => 0,
            },
            metadata_op,
        }
    }

    #[must_use]
    pub const fn client_id(&self) -> u128 {
        self.client_id
    }

    #[must_use]
    pub fn matches_partition(&self, created_revision: Option<u64>) -> bool {
        created_revision == Some(self.created_revision)
    }

    /// Whether `owner`, installed on the partition for `group_id`, is the
    /// owner this metadata activated for the caller.
    #[must_use]
    pub fn is_installed_owner(&self, group_id: u64, owner: ConsumerGroupOwner) -> bool {
        !owner.is_unassigned()
            && owner.client_id == self.client_id
            && self.group == Some((group_id, owner.generation))
    }

    #[must_use]
    pub fn is_valid(&self, streams: &Streams, namespace: IggyNamespace) -> bool {
        streams
            .poll_metadata(namespace, self.group.map(|(id, _)| id), self.client_id)
            .as_ref()
            == Some(self)
    }

    #[must_use]
    pub fn is_valid_for_offset(&self, streams: &Streams, namespace: IggyNamespace) -> bool {
        streams
            .consumer_offset_metadata(namespace, self.group.map(|(id, _)| id), self.client_id)
            .as_ref()
            == Some(self)
    }
}

/// What one partition of [`Streams::poll_targets`] resolves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollTarget {
    Pollable {
        namespace: IggyNamespace,
        metadata: PollMetadata,
    },
    /// The group does not hold the partition pollable for the client, as
    /// [`Streams::consumer_group_fence`] decides. A group poll also gets this
    /// when its stream, topic, group or member is gone.
    NotOwned,
    /// No such stream, topic or partition.
    NotFound,
    /// [`Streams::poll_metadata`] refuses the poll: a lifecycle intent blocks
    /// it, or the installed owner is not the client in this incarnation.
    Unavailable,
}

impl Streams {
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
    /// `client_id`, in order, and the id of the group that `group_id` names.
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
        group_id: Option<&WireIdentifier>,
        client_id: u128,
        partition_ids: &[u32],
    ) -> (Option<u64>, Vec<PollTarget>) {
        self.read(|inner| {
            let missing = if group_id.is_some() {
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
                return (None, vec![missing; partition_ids.len()]);
            };
            let group = match group_id {
                Some(group_id) => {
                    let group = topic
                        .resolve_group_id(group_id)
                        .and_then(|id| topic.consumer_groups.get(&id));
                    let member = group.and_then(|group| {
                        group
                            .members
                            .iter()
                            .find(|(_, member)| member.client_id == client_id)
                    });
                    let (Some(group), Some((_, member))) = (group, member) else {
                        return (
                            group.map(|group| group.id),
                            vec![missing; partition_ids.len()],
                        );
                    };
                    Some((group, member))
                }
                None => None,
            };
            let group_id = group.map(|(group, _)| group.id);
            let blocked = inner.lifecycle_blocks_consumer(stream_id, topic_id, group_id);
            let targets = partition_ids
                .iter()
                .map(|&partition_id| {
                    let partition_id = partition_id as usize;
                    if group.is_some_and(|(_, member)| !member.is_pollable(partition_id)) {
                        return PollTarget::NotOwned;
                    }
                    let Some(partition) = find_partition(&topic.partitions, partition_id) else {
                        return PollTarget::NotFound;
                    };
                    if blocked {
                        return PollTarget::Unavailable;
                    }
                    let owner = match group {
                        Some((group, _)) => {
                            let Some(owner) = group
                                .assignments
                                .get(&partition_id)
                                .filter(|assignment| {
                                    assignment.incarnation == partition.created_revision
                                })
                                .and_then(|assignment| assignment.owner)
                                .filter(|owner| owner.client_id == client_id)
                            else {
                                return PollTarget::Unavailable;
                            };
                            Some((group.id, owner.generation))
                        }
                        None => None,
                    };
                    PollTarget::Pollable {
                        namespace: IggyNamespace::new(stream_id, topic_id, partition_id),
                        metadata: PollMetadata {
                            created_revision: partition.created_revision,
                            group: owner,
                            client_id,
                        },
                    }
                })
                .collect();
            (group_id, targets)
        })
    }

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
            Some((
                topic.resolved.message_expiry,
                topic.resolved.max_topic_size,
                topic.partitions.len(),
                topic.resolved.runtime.segment_size,
            ))
        })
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
    /// its segments there, and a topic that places its batches keeps their
    /// messages there. A node claims the object store's root for this cluster
    /// only while no topic does.
    #[must_use]
    pub fn has_topic_with_store_data(&self) -> bool {
        self.inner.read(|inner| {
            inner
                .items
                .iter()
                .flat_map(|(_, stream)| stream.topics.iter())
                .any(|(_, topic)| {
                    topic.resolved.tiered_storage || topic.resolved.runtime.places_batches
                })
        })
    }

    /// A partition's incarnation and its topic's partition count, read under
    /// one guard so a recreated topic never pairs an old incarnation with a
    /// new count. `None` while a lifecycle operation blocks the topic, as for
    /// [`Self::poll_metadata`]. The count matches `GetTopic`, so a keyed send
    /// hashes over the same partitions either way.
    #[must_use]
    pub fn partition_route(&self, namespace: IggyNamespace) -> Option<(u64, usize)> {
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
            Some((partition.created_revision, topic.partitions.len()))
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
    #[allow(clippy::cast_possible_truncation)]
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
    #[allow(clippy::cast_possible_truncation)]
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
    #[allow(clippy::cast_possible_truncation)]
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

    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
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
    #[allow(clippy::cast_possible_truncation)]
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
    #[allow(clippy::cast_possible_truncation)]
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
    #[allow(clippy::cast_possible_truncation)]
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
            tracing::error!(client_id, %error, "consumer session refresh dispatched to reader-only Streams STM");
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
                ?client_ids,
                %error,
                "remove_consumer_group_members dispatched to reader-only Streams STM"
            );
            return Vec::new();
        }
        self.last_changes()
    }

    /// Total consumer-group count across all topics (for stats).
    #[must_use]
    pub fn consumer_group_count(&self) -> usize {
        self.inner
            .read(|inner| inner.catalog_counts.consumer_groups)
    }

    /// Total committed partition count across all topics (for the node-wide
    /// `[metadata] partitions_max` admission check).
    #[must_use]
    pub fn partition_count(&self) -> usize {
        self.inner.read(|inner| inner.placement_index.partitions)
    }

    #[must_use]
    pub fn partition_count_context(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<((usize, usize), u32)> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let stream = inner.items.get(stream_id)?;
            let topic = stream.topics.get(topic_id)?;
            let next_partition_id = topic
                .partitions
                .iter()
                .map(|partition| partition.id)
                .max()
                .and_then(|partition_id| partition_id.checked_add(1))
                .and_then(|partition_id| u32::try_from(partition_id).ok())
                .unwrap_or(0);
            Some(((stream_id, topic_id), next_partition_id))
        })
    }

    #[must_use]
    pub fn current_partition_count(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<u32> {
        self.partition_count_context(stream_id, topic_id)
            .map(|(_, next_partition_id)| next_partition_id)
    }

    /// Pick the next partition for a `Balanced` send, advancing the topic's
    /// round-robin counter. `None` if the topic has no partitions.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn next_balanced_partition(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> Option<u32> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            let count = topic.partitions.len();
            if count == 0 {
                return None;
            }
            let current = topic
                .round_robin_counter
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |c| {
                    Some((c + 1) % count)
                })
                .unwrap_or(0);
            Some(topic.partitions[current % count].id as u32)
        })
    }

    /// Pick the partition for a `MessagesKey` send by hashing the key modulo
    /// the partition count. `None` if the topic has no partitions.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn partition_by_messages_key(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        key: &[u8],
    ) -> Option<u32> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let topic = inner.items.get(stream_id)?.topics.get(topic_id)?;
            let count = topic.partitions.len();
            if count == 0 {
                return None;
            }
            let index = iggy_common::calculate_32(key) as usize % count;
            Some(topic.partitions[index % count].id as u32)
        })
    }

    #[must_use]
    pub fn namespace_from_partition(
        &self,
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
        partition_id: u32,
    ) -> Option<IggyNamespace> {
        self.inner.read(|inner| {
            let stream_id = inner.resolve_stream_id(stream_id)?;
            let topic_id = inner.resolve_topic_id(stream_id, topic_id)?;
            let stream = inner.items.get(stream_id)?;
            let topic = stream.topics.get(topic_id)?;
            let partition_id = usize::try_from(partition_id).ok()?;
            find_partition(&topic.partitions, partition_id)
                .map(|_| IggyNamespace::new(stream_id, topic_id, partition_id))
        })
    }

    /// Committed [`Partition::created_revision`] for the exact partition the
    /// `namespace` tuple denotes, or `None` if any level of the tuple is not
    /// committed.
    ///
    /// Resolves by slab index rather than by name, so a delete + recreate that
    /// recycled the freed keys reports the NEW incarnation's revision under the
    /// byte-identical namespace. That difference is the only thing separating
    /// the two incarnations, so callers can use it to tell a materialised
    /// partition apart from the committed one it is impersonating.
    /// This sits on the per-request incarnation fence
    /// (`IggyShard::serves_committed_incarnation`) and on the park stamp, so it
    /// runs once per partition request rather than once per reconciler pass. A
    /// plain scan of `partitions` would therefore cost ~N element visits per
    /// request on an N-partition topic. Partitions are pushed in dense id order by
    /// `CreateTopicWithAssignments` / `CreatePartitionsWithAssignments`, so the
    /// direct index hits in one step; a binary search by id stays as the
    /// fallback because nothing in the type enforces that density.
    #[must_use]
    pub fn created_revision_for_namespace(&self, namespace: IggyNamespace) -> Option<u64> {
        self.with_committed_partition(namespace, |partition| partition.created_revision)
    }

    /// Committed [`Partition::created_view`] for the exact partition the
    /// `namespace` tuple denotes; resolved like
    /// [`Self::created_revision_for_namespace`].
    #[must_use]
    pub fn created_view_for_namespace(&self, namespace: IggyNamespace) -> Option<u32> {
        self.with_committed_partition(namespace, |partition| partition.created_view)
    }

    /// Take in partition reports from their primaries, received at `now`.
    /// Counters of a partition `self_node` does not store follow its report;
    /// a stored one keeps its own.
    pub fn record_partition_statuses(
        &self,
        statuses: &[PartitionStatusEntry],
        self_node: u8,
        nodes: u8,
        now: Instant,
    ) {
        self.inner.read(|inner| {
            let registry = &inner.stats_registry;
            for status in registry.directory().record(statuses.iter().copied(), now) {
                let namespace = IggyNamespace::from_raw(status.namespace);
                let Some(topic) = inner
                    .items
                    .get(namespace.stream_id())
                    .and_then(|stream| stream.topics.get(namespace.topic_id()))
                else {
                    continue;
                };
                let Some(partition) = find_partition(&topic.partitions, namespace.partition_id())
                else {
                    continue;
                };
                if partition.created_revision != status.created_revision
                    || partition.replica_set(nodes).member(self_node).is_some()
                {
                    continue;
                }
                registry
                    .partition(
                        namespace.stream_id(),
                        namespace.topic_id(),
                        partition,
                        topic.stats.clone(),
                    )
                    .store_reported(
                        status.size_bytes,
                        status.messages_count,
                        status.segments_count,
                        status.current_offset,
                    );
            }
        });
    }

    /// The newest directory change, so a cursor starting there sends only
    /// later ones.
    #[must_use]
    pub fn partition_status_last_change(&self) -> u64 {
        self.inner
            .read(|inner| inner.stats_registry.directory().last_change())
    }

    /// Count the reports of `namespaces` as changed after every earlier
    /// change, so a cursor that already passed them sends them again.
    pub fn mark_partition_statuses_changed(&self, namespaces: &[u64]) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .mark_changed(namespaces.iter().copied());
        });
    }

    /// How many partition reports this node holds.
    #[must_use]
    pub fn partition_status_count(&self) -> usize {
        self.inner
            .read(|inner| inner.stats_registry.directory().report_count())
    }

    /// Up to `limit` directory reports that still name a committed incarnation
    /// and changed their incarnation, view or in-sync nodes after change
    /// `after`, with the last change they reach as the next call's `after`.
    #[must_use]
    pub fn partition_status_changes(
        &self,
        after: u64,
        limit: usize,
    ) -> (Vec<PartitionStatusEntry>, u64) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .changed_after(after, limit, |status| committed_report(inner, status))
        })
    }

    /// Up to `limit` directory reports after `after` that still name a
    /// committed incarnation. A peer storing a partition reads its counters
    /// locally but still takes its report, for the in-sync nodes. Visits at
    /// most `scan_max` reports and returns the last one visited as the next
    /// cursor.
    #[must_use]
    pub fn partition_status_batch(
        &self,
        after: Option<u64>,
        limit: usize,
        scan_max: usize,
    ) -> (Vec<PartitionStatusEntry>, Option<u64>) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .scan(after, limit, scan_max, |status| {
                    committed_report(inner, status)
                })
        })
    }

    /// Narrow the in-sync nodes the directory's reports carry to
    /// `ready_nodes`, the nodes the metadata primary hears from, or stop
    /// narrowing them with `u32::MAX`.
    pub fn set_partition_directory_ready_nodes(&self, ready_nodes: u32) {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .set_ready_nodes(ready_nodes);
        });
    }

    /// The directory's latest report of `namespace`, if it still names the
    /// committed incarnation.
    #[must_use]
    pub fn partition_status(&self, namespace: IggyNamespace) -> Option<PartitionStatusEntry> {
        self.inner.read(|inner| {
            let created_revision = inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .and_then(|topic| find_partition(&topic.partitions, namespace.partition_id()))?
                .created_revision;
            inner
                .stats_registry
                .directory()
                .get(namespace, created_revision)
        })
    }

    /// Forget, among at most `limit` reports after `after`, those of
    /// partitions no longer committed in the incarnation they describe.
    /// Returns where the next chunk starts, `None` after the last one.
    pub fn retain_partition_directory(&self, after: Option<u64>, limit: usize) -> Option<u64> {
        self.inner.read(|inner| {
            inner
                .stats_registry
                .directory()
                .retain_chunk(after, limit, |status| {
                    let namespace = IggyNamespace::from_raw(status.namespace);
                    inner
                        .items
                        .get(namespace.stream_id())
                        .and_then(|stream| stream.topics.get(namespace.topic_id()))
                        .and_then(|topic| {
                            find_partition(&topic.partitions, namespace.partition_id())
                        })
                        .is_some_and(|partition| {
                            partition.created_revision == status.created_revision
                        })
                })
        })
    }

    /// Record what a committed `FinalizeSession` at `metadata_op` left owed.
    /// Applied on every replica as a side effect of that op.
    pub fn record_retirement_debt(&self, debts: &[RetirementDebt], metadata_op: u64) {
        if debts.is_empty() {
            return;
        }
        let command = StreamsCommand::RecordRetirementDebt(
            RecordRetirementDebtRequest {
                debts: debts.to_vec(),
            },
            IggyTimestamp::default(),
            ApplyContext {
                metadata_op,
                ..ApplyContext::default()
            },
        );
        if let Err(error) = self.inner.try_apply(command) {
            tracing::error!(%error, "record_retirement_debt dispatched to reader-only Streams STM");
        }
    }

    /// Every committed partition `node` stores that owes a retirement, as
    /// `(namespace, created_revision, retirement_debt_op)`, with the newest
    /// debt op. A walk: prefer [`Self::retirement_debts_since`].
    #[must_use]
    pub fn retirement_debts_stored_by(&self, node: u8, nodes: u8) -> (Vec<OwedRetirement>, u64) {
        self.inner.read(|inner| {
            let mut debts = Vec::new();
            for (stream_id, stream) in &inner.items {
                for (topic_id, topic) in &stream.topics {
                    for partition in &topic.partitions {
                        if partition.retirement_debt_op != 0
                            && partition.replica_set(nodes).member(node).is_some()
                        {
                            debts.push((
                                IggyNamespace::new(stream_id, topic_id, partition.id),
                                partition.created_revision,
                                partition.retirement_debt_op,
                            ));
                        }
                    }
                }
            }
            (debts, inner.retirement_debt_revision)
        })
    }

    /// `revision` and the partition changes after `synced`, from one read so
    /// no change lands between the two. The changes are `None` without a
    /// cursor, or when the feed no longer holds all of them.
    #[must_use]
    pub fn revision_and_partition_changes(
        &self,
        synced: Option<u64>,
    ) -> (u64, Option<Vec<PartitionChange>>) {
        self.inner.read(|inner| {
            let changes = synced
                .and_then(|synced| inner.partition_changes_since(synced))
                .map(|changes| changes.copied().collect());
            (inner.revision, changes)
        })
    }

    /// The debts of committed partitions `node` stores that ops after
    /// `seen_through` recorded, with the newest debt op, or `None` when they
    /// are no longer all recorded.
    #[must_use]
    pub fn retirement_debts_since(
        &self,
        seen_through: u64,
        node: u8,
        nodes: u8,
    ) -> Option<(Vec<OwedRetirement>, u64)> {
        self.inner.read(|inner| {
            let debts = inner
                .recent_retirement_debts
                .since(seen_through)?
                .filter_map(|(op, debt)| {
                    let namespace = IggyNamespace::from_raw(debt.namespace);
                    let partition = find_partition(
                        &inner
                            .items
                            .get(namespace.stream_id())?
                            .topics
                            .get(namespace.topic_id())?
                            .partitions,
                        namespace.partition_id(),
                    )?;
                    (partition.created_revision == debt.created_revision
                        && partition.replica_set(nodes).member(node).is_some())
                    .then_some((namespace, debt.created_revision, *op))
                })
                .collect();
            Some((debts, inner.retirement_debt_revision))
        })
    }

    /// The committed partition's retirement debt op if it is still the
    /// `created_revision` incarnation.
    #[must_use]
    pub fn retirement_debt_for(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> Option<u64> {
        self.with_committed_partition(namespace, |partition| {
            (partition.created_revision == created_revision).then_some(partition.retirement_debt_op)
        })
        .flatten()
    }

    /// A committed partition naming a member outside a cluster of `nodes`
    /// nodes, with that member: state the cluster cannot serve.
    #[must_use]
    pub fn member_outside_cluster(&self, nodes: u8) -> Option<(IggyNamespace, u8)> {
        self.inner.read(|inner| {
            inner.items.iter().find_map(|(stream_id, stream)| {
                stream.topics.iter().find_map(|(topic_id, topic)| {
                    topic.partitions.iter().find_map(|partition| {
                        let node = partition
                            .members?
                            .nodes()
                            .iter()
                            .copied()
                            .find(|node| *node >= nodes)?;
                        Some((IggyNamespace::new(stream_id, topic_id, partition.id), node))
                    })
                })
            })
        })
    }

    /// The committed partition's member list and created view, with the view
    /// its primary last reported for that incarnation, from one read.
    #[must_use]
    pub fn partition_route_inputs(
        &self,
        namespace: IggyNamespace,
    ) -> Option<(Option<ReplicaSet>, u32, Option<u32>)> {
        self.inner.read(|inner| {
            let partition = find_partition(
                &inner
                    .items
                    .get(namespace.stream_id())?
                    .topics
                    .get(namespace.topic_id())?
                    .partitions,
                namespace.partition_id(),
            )?;
            let reported = inner
                .stats_registry
                .directory()
                .get(namespace, partition.created_revision)
                .map(|status| status.view);
            Some((partition.members, partition.created_view, reported))
        })
    }

    /// How many committed partitions run short of their factor, and how many
    /// cannot commit, counted once for the whole cluster. A partition whose
    /// primary, as last reported or created before any report, is `live`
    /// counts the members of its last report that are live too. One whose
    /// primary is not live counts its live members, which must elect a primary
    /// before anything commits.
    ///
    /// A primary reports only while it leads, so a report received before
    /// `stale_before` lists no member in sync, here and in every read of it
    /// on this node. A partition with no report counts the same way once it
    /// was first found without one before `stale_before`, and is left out
    /// until then.
    ///
    /// One call visits at most `limit` partitions in tree order, from where
    /// the last call of `pass` stopped, and returns the counts once the pass
    /// reaches the end. The next call starts a new pass. A partition deleted
    /// before the pass reaches it is not counted, and one created behind the
    /// cursor counts in the next pass.
    #[must_use]
    pub fn partition_replication(
        &self,
        live: &[bool],
        now: Instant,
        stale_before: Option<Instant>,
        pass: &mut PartitionReplicationPass,
        limit: usize,
    ) -> Option<PartitionReplication> {
        let nodes = u8::try_from(live.len()).unwrap_or(u8::MAX);
        let is_live = |node: u8| live.get(usize::from(node)).copied().unwrap_or(false);
        let (first_stream, first_topic, first_partition) = pass.cursor.unwrap_or_else(|| {
            pass.unreported.previous = std::mem::take(&mut pass.unreported.since);
            (0, 0, 0)
        });
        pass.cursor = self.inner.read(|inner| {
            let directory = inner.stats_registry.directory();
            let mut visits_left = limit;
            for (stream_id, stream) in inner.items.iter_from(first_stream) {
                let same_stream = stream_id == first_stream;
                let topics = stream
                    .topics
                    .iter_from(if same_stream { first_topic } else { 0 });
                for (topic_id, topic) in topics {
                    let skipped = if same_stream && topic_id == first_topic {
                        first_partition
                    } else {
                        0
                    };
                    for (index, partition) in topic.partitions.iter().enumerate().skip(skipped) {
                        if visits_left == 0 {
                            return Some((stream_id, topic_id, index));
                        }
                        visits_left -= 1;
                        let members = partition.replica_set(nodes);
                        let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
                        let report = directory.expire_and_get(
                            namespace,
                            partition.created_revision,
                            stale_before,
                        );
                        let unreported_long = report.is_none() && {
                            let key = (namespace.inner(), partition.created_revision);
                            let since = pass.unreported.previous.remove(&key).unwrap_or(now);
                            pass.unreported.since.insert(key, since);
                            stale_before.is_some_and(|before| since < before)
                        };
                        let view = report.map_or(partition.created_view, |status| status.view);
                        let (holding, quorum) =
                            if partition.primary_node(view, nodes).is_some_and(is_live) {
                                let in_sync_nodes = match report {
                                    Some(report) => report.in_sync_nodes,
                                    None if unreported_long => 0,
                                    None => continue,
                                };
                                let in_sync = members
                                    .nodes()
                                    .iter()
                                    .filter(|&&node| {
                                        1_u32
                                            .checked_shl(u32::from(node))
                                            .is_some_and(|bit| in_sync_nodes & bit != 0)
                                    })
                                    .count();
                                (in_sync, consensus::quorum_replication(members.len()))
                            } else {
                                let live_members = members
                                    .nodes()
                                    .iter()
                                    .filter(|&&node| is_live(node))
                                    .count();
                                (live_members, consensus::quorum_view_change(members.len()))
                            };
                        pass.counts.under_replicated +=
                            usize::from(holding < usize::from(members.len()));
                        pass.counts.below_write_quorum += usize::from(holding < quorum);
                    }
                }
            }
            None
        });
        if pass.in_progress() {
            return None;
        }
        pass.unreported.previous = AHashMap::default();
        Some(std::mem::take(&mut pass.counts))
    }

    /// The committed partition's member list, `Some(None)` when every node
    /// stores it.
    #[must_use]
    pub fn members_for_namespace(&self, namespace: IggyNamespace) -> Option<Option<ReplicaSet>> {
        self.with_committed_partition(namespace, |partition| partition.members)
    }

    /// Reads the committed partition the `namespace` tuple denotes, resolved
    /// like [`Self::created_revision_for_namespace`].
    pub fn with_committed_partition<T>(
        &self,
        namespace: IggyNamespace,
        read: impl FnOnce(&Partition) -> T,
    ) -> Option<T> {
        self.inner.read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let topic = stream.topics.get(namespace.topic_id())?;
            find_partition(&topic.partitions, namespace.partition_id()).map(read)
        })
    }

    /// The retention of the shadow partition `namespace` once its origin
    /// retired: its incarnation, the retention of its topic in the peer, and
    /// the topic's partition count. `None` for any other partition.
    #[must_use]
    pub fn retired_shadow_retention(
        &self,
        namespace: IggyNamespace,
    ) -> Option<(u64, ShadowRetention, usize)> {
        self.inner.read(|inner| {
            if !inner.serves_retired_origin(namespace.stream_id()) {
                return None;
            }
            let topic = inner
                .items
                .get(namespace.stream_id())?
                .topics
                .get(namespace.topic_id())?;
            let shadow = topic.shadow?;
            let partition = find_partition(&topic.partitions, namespace.partition_id())?;
            Some((
                partition.created_revision,
                shadow.retention,
                topic.partitions.len(),
            ))
        })
    }

    /// Name of the stream that [`Self::seed_namespace`] creates at `slab`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn seeded_stream_name(slab: usize) -> String {
        format!("sim-stream-{slab}")
    }

    /// Name of the topic that [`Self::seed_namespace`] creates at `slab` under
    /// stream slab `stream_slab`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn seeded_topic_name(stream_slab: usize, slab: usize) -> String {
        format!("sim-topic-{stream_slab}-{slab}")
    }

    /// Create stream slabs `0..=stream_slab`, skipping those already present.
    #[cfg(any(test, feature = "simulator"))]
    fn seed_stream_slabs(&self, stream_slab: usize) {
        for slab in 0..=stream_slab {
            if self.read(|inner| inner.items.contains(slab)) {
                continue;
            }
            self.inner
                .try_apply(StreamsCommand::CreateStream(
                    CreateStreamRequest {
                        name: WireName::new(Self::seeded_stream_name(slab))
                            .expect("sim stream name is valid"),
                        options: WireOptions::empty(),
                    },
                    IggyTimestamp::from(1),
                    ApplyContext::default(),
                ))
                .expect("sim stream seed applies on the metadata writer");
        }
    }

    /// Create topic slabs `0..=topic_slab` under `stream_slab`, skipping those
    /// already present. Only the last slab receives `target_partitions`.
    #[cfg(any(test, feature = "simulator"))]
    fn seed_topic_slabs(
        &self,
        stream_slab: usize,
        topic_slab: usize,
        target_partitions: &[CreatedPartitionAssignment],
        durability: iggy_common::Durability,
    ) {
        let stream_wire =
            WireIdentifier::numeric(u32::try_from(stream_slab).expect("sim stream slab fits u32"));
        for slab in 0..=topic_slab {
            let present = self.read(|inner| {
                inner
                    .items
                    .get(stream_slab)
                    .is_some_and(|stream| stream.topics.contains(slab))
            });
            if present {
                continue;
            }
            let partitions = if slab == topic_slab {
                target_partitions.to_vec()
            } else {
                Vec::new()
            };
            let replication_factor = partitions
                .first()
                .filter(|partition| !partition.members.is_empty())
                .map(|partition| {
                    u32::try_from(partition.members.len()).expect("member count fits u32")
                });
            self.inner
                .try_apply(StreamsCommand::CreateTopicWithAssignments(
                    CreateTopicWithAssignmentsRequest {
                        request: CreateTopicRequest {
                            stream_id: stream_wire.clone(),
                            partitions_count: u32::try_from(partitions.len())
                                .expect("sim partition count fits u32"),
                            name: WireName::new(Self::seeded_topic_name(stream_slab, slab))
                                .expect("sim topic name is valid"),
                            options: iggy_common::TopicCreateOptions {
                                durability,
                                consumer_offset_durability: durability,
                                replication_factor,
                                ..Default::default()
                            }
                            .to_wire()
                            .expect("valid simulator durability options"),
                        },
                        derived_options: WireOptions::empty(),
                        partitions,
                    },
                    IggyTimestamp::from(1),
                    ApplyContext::default(),
                ))
                .expect("sim topic seed applies on the metadata writer");
        }
    }

    /// Seed the stream / topic / partition that `namespace` denotes straight
    /// into the STM so a simulator or test namespace resolves without driving
    /// the metadata consensus + reconciler chain (which the simulator does not
    /// wire).
    ///
    /// Slab keys are handed out in creation order, so landing on stream slab
    /// `s` / topic slab `t` means creating every slab below it too; those
    /// fillers carry no partitions and are inert. Each level is skipped when
    /// already present, so seeding sibling partitions of one topic adds only
    /// the missing partition. Mirrors [`Users::ensure_root_user`](crate::stm::user::Users::ensure_root_user): a seed
    /// helper that bypasses consensus, never a production runtime path.
    ///
    /// `created_view` supplies each seeded assignment's initial view;
    /// see [`Partition::created_view`].
    ///
    /// # Panics
    /// Panics if the apply is attempted on a reader handle rather than the
    /// writer (never for the simulator's writer-backed STM), or if a slab id
    /// exceeds the `u32` wire identifier space.
    #[cfg(any(test, feature = "simulator"))]
    pub fn seed_namespace(
        &self,
        namespace: IggyNamespace,
        consensus_group_id: u64,
        created_view: u32,
    ) {
        self.seed_namespace_with_durability(
            namespace,
            consensus_group_id,
            created_view,
            iggy_common::Durability::Persisted,
        );
    }

    /// [`Self::seed_namespace`] with the topic's message and consumer-offset
    /// durability set to `durability`. Only a topic the call creates takes it.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`].
    #[cfg(any(test, feature = "simulator"))]
    pub fn seed_namespace_with_durability(
        &self,
        namespace: IggyNamespace,
        consensus_group_id: u64,
        created_view: u32,
        durability: iggy_common::Durability,
    ) {
        self.seed_namespace_on(namespace, consensus_group_id, created_view, durability, &[]);
    }

    /// [`Self::seed_namespace_with_durability`] storing the partitions on
    /// `members`, in member order, with a topic whose replication factor is
    /// their count. Empty `members` seeds the every-node layout.
    ///
    /// # Panics
    /// As [`Self::seed_namespace`].
    #[cfg(any(test, feature = "simulator"))]
    pub fn seed_namespace_on(
        &self,
        namespace: IggyNamespace,
        consensus_group_id: u64,
        created_view: u32,
        durability: iggy_common::Durability,
        members: &[u8],
    ) {
        let stream_slab = namespace.stream_id();
        let topic_slab = namespace.topic_id();
        let partition_id =
            u32::try_from(namespace.partition_id()).expect("sim partition id fits u32");
        let stream_wire = || {
            WireIdentifier::numeric(u32::try_from(stream_slab).expect("sim stream slab fits u32"))
        };
        let topic_wire =
            || WireIdentifier::numeric(u32::try_from(topic_slab).expect("sim topic slab fits u32"));
        // Filler partitions created to keep the id range dense get the group id
        // their own namespace would carry, so the addressed one keeps the
        // caller's value.
        let sibling_group_id = |id: u32| {
            if id == partition_id {
                consensus_group_id
            } else {
                IggyNamespace::new(stream_slab, topic_slab, id as usize).inner()
            }
        };

        // Only the addressed topic carries partitions; the fillers below it
        // exist purely to advance the slab counter. Ids are absolute on the
        // topic-create command, but the additive path below can only append
        // above the current maximum, so seed the whole dense range up front and
        // leave no gap for a later sibling to fall into.
        let target_partitions: Vec<_> = (0..=partition_id)
            .map(|id| CreatedPartitionAssignment {
                initial_view: created_view,
                partition_id: id,
                consensus_group_id: sibling_group_id(id),
                members: members.to_vec(),
            })
            .collect();
        self.seed_stream_slabs(stream_slab);
        self.seed_topic_slabs(stream_slab, topic_slab, &target_partitions, durability);

        if self.created_revision_for_namespace(namespace).is_some() {
            return;
        }
        // Sibling partition of a topic seeded by an earlier call. Ids on this
        // command are relative to `max(existing) + 1`, so append the whole run
        // up to the addressed id rather than the single id itself.
        let base = self.read(|inner| {
            inner
                .items
                .get(stream_slab)
                .and_then(|stream| stream.topics.get(topic_slab))
                .and_then(|topic| topic.partitions.iter().map(|partition| partition.id).max())
                .map_or(0, |highest| highest + 1)
        });
        let base = u32::try_from(base).expect("sim partition base fits u32");
        let partitions = (base..=partition_id)
            .map(|id| CreatedPartitionAssignment {
                initial_view: created_view,
                partition_id: id - base,
                consensus_group_id: sibling_group_id(id),
                members: members.to_vec(),
            })
            .collect::<Vec<_>>();
        self.inner
            .try_apply(StreamsCommand::CreatePartitionsWithAssignments(
                CreatePartitionsWithAssignmentsRequest {
                    request: CreatePartitionsRequest {
                        stream_id: stream_wire(),
                        topic_id: topic_wire(),
                        partitions_count: u32::try_from(partitions.len())
                            .expect("sim partition count fits u32"),
                    },
                    partitions,
                },
                IggyTimestamp::from(1),
                ApplyContext::default(),
            ))
            .expect("sim partition seed applies on the metadata writer");
    }

    #[must_use]
    pub fn highest_partition_consensus_group_id(&self) -> u64 {
        self.inner.read(|inner| {
            inner
                .items
                .iter()
                .flat_map(|(_, stream)| stream.topics.iter())
                .flat_map(|(_, topic)| topic.partitions.iter())
                .map(|partition| partition.consensus_group_id)
                .max()
                .unwrap_or(0)
        })
    }
}

/// Whether the next insert's slab key still fits the packed namespace layout.
///
/// Takes `vacant_key()` rather than `len()` because the KEY is what gets packed
/// and keys are recycled on delete. The two agree at the ceiling, but the key
/// is the value whose width matters.
///
/// `ceiling` is always a compile-time `MAX_*` constant, never node config: an
/// apply that branches on local config forks the state machine the moment two
/// replicas disagree about their TOML.
pub(crate) const fn admits_slab_key(vacant_key: usize, ceiling: usize) -> bool {
    vacant_key < ceiling
}

/// The partition carrying `partition_id`, or `None` when the topic has none.
pub(crate) fn find_partition(partitions: &[Partition], partition_id: usize) -> Option<&Partition> {
    partitions.get(partition_position(partitions, partition_id)?)
}

fn find_partition_mut(partitions: &mut [Partition], partition_id: usize) -> Option<&mut Partition> {
    let index = partition_position(partitions, partition_id)?;
    partitions.get_mut(index)
}

/// The position in `partitions` of the partition carrying `partition_id`.
///
/// A primary mints dense 0-based ids, so the vector index IS the id and the
/// direct hit answers every ordinary topic. An id that the topic does not
/// hold, or a vector with a gap, takes a binary search. That search is
/// correct only because ids strictly ascend over the vector: a create and a
/// snapshot restore both refuse ids that do not.
fn partition_position(partitions: &[Partition], partition_id: usize) -> Option<usize> {
    if partitions
        .get(partition_id)
        .is_some_and(|partition| partition.id == partition_id)
    {
        return Some(partition_id);
    }
    partitions
        .binary_search_by_key(&partition_id, |partition| partition.id)
        .ok()
}

/// Range and strict ascent for the ABSOLUTE partition ids on a topic create,
/// `None` when the vector is well formed.
///
/// Range is the weaker half: two in-range entries sharing an id pack to ONE
/// namespace, landing both partitions on a single consensus group, shard,
/// directory and authorization scope. That is the aliasing the range bound
/// prevents, reached without exceeding it. Ascent rules it out, and it also
/// keeps the order that [`partition_position`] and [`Topic::partitions_after`]
/// search by.
///
/// Unreachable from a well-behaved primary, which mints dense 0-based ids under
/// `MAX_PARTITIONS_PER_REQUEST`. Apply is defensive because the prepare body is
/// primary-minted, not client-minted.
fn absolute_partition_ids_fault(
    partitions: &[CreatedPartitionAssignment],
) -> Option<CreateTopicResult> {
    let mut previous = None;
    for partition in partitions {
        if partition.partition_id as usize >= MAX_PARTITIONS {
            return Some(CreateTopicResult::PartitionIdSpaceExhausted);
        }
        if previous.is_some_and(|previous| partition.partition_id <= previous) {
            return Some(CreateTopicResult::InvalidPartitionsCount);
        }
        previous = Some(partition.partition_id);
    }
    None
}

impl StateHandler for CreateStreamRequest {
    type State = StreamsInner;
    #[allow(clippy::cast_possible_truncation)]
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        if state.refuses_stream_name(self.name.as_str()) {
            return ApplyReply::err(CreateStreamResult::InvalidStreamName);
        }
        let name_arc: Arc<str> = Arc::from(self.name.as_str());
        if state.index.contains_key(&name_arc) {
            return ApplyReply::err(CreateStreamResult::NameAlreadyExists);
        }
        let Ok(options) = resource_options_from_wire(&self.options, true) else {
            return ApplyReply::err(CreateStreamResult::InvalidOptionValue);
        };
        // The edge replaces a client key with its wrapped form. A plaintext key
        // reaching apply means that step was skipped, and it is never stored.
        if options.contains_key(&HeaderKey::from(OptionKey::EncryptionKey)) {
            return ApplyReply::err(CreateStreamResult::InvalidOptionValue);
        }

        // Share one `Arc<StreamStats>` across both left-right buffers via the
        // registry (see `StatsRegistry`). The id the next insert will use is
        // deterministic, so both buffers resolve the same registry key.
        let id = state.items.vacant_key();
        if !admits_slab_key(id, MAX_STREAMS) {
            return ApplyReply::err(CreateStreamResult::TooManyStreams);
        }
        // The reply is cached for retries and folded into snapshots, so it is
        // projected here, before caching: internal keys such as the wrapped
        // stream key never leave the state machine. The projections come from
        // committed state alone, so every node caches the same reply. A replay
        // keeps the create-time KEK fingerprints, which a later rewrap outdates.
        let reply_options = public_reply_options(OptionsScope::Stream, &options);
        let stream_stats = state.stats_registry.stream(id);
        let stream = Stream {
            id,
            name: name_arc.clone(),
            created_at: timestamp,
            options,
            created_op: state.apply_context.metadata_op,
            shadow: None,
            stats: stream_stats,
            topics: IdSlab::new(),
            topic_index: AHashMap::default(),
            topics_by_creation: BTreeSet::new(),
        };
        let inserted = state.items.insert(Arc::new(stream));
        debug_assert_eq!(inserted, id, "vacant_key must match the insert slot");
        state.index.insert(name_arc, id);
        state.created_index.insert((timestamp.as_micros(), id));
        let changes = state
            .items
            .get(id)
            .and_then(|stream| stream_body(stream))
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::StreamCreated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();

        // Reply body: a freshly created stream has no topics. The SDK
        // `create_stream` decodes a `GetStreamResponse`. Serialization is
        // local to this state machine (it owns the committed shape).
        let reply = ApplyReply::ok(
            GetStreamResponse {
                stream: StreamResponse {
                    id: id as u32,
                    created_at: timestamp.as_micros(),
                    topics_count: 0,
                    size_bytes: 0,
                    messages_count: 0,
                    name: self.name.clone(),
                    options: reply_options.0,
                    derived_options: reply_options.1,
                },
                topics: Vec::new(),
            }
            .to_bytes(),
        );
        ApplyReply { changes, ..reply }
    }
}

impl StateHandler for UpdateStreamResolvedRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(UpdateStreamResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(UpdateStreamResult::ShadowStreamReadOnly);
        }
        if self
            .name
            .as_ref()
            .is_some_and(|name| state.refuses_stream_name(name.as_str()))
        {
            return ApplyReply::err(UpdateStreamResult::InvalidStreamName);
        }
        if state.lifecycle_blocks(stream_id, None) {
            return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
        }
        let Some(stream) = state.items.get(stream_id) else {
            return ApplyReply::err(UpdateStreamResult::StreamNotFound);
        };
        // Every check runs before any mutation, so a refused patch leaves the
        // stream exactly as it was: no half-applied rename or option change.
        let new_name: Option<Arc<str>> = self.name.as_ref().map(|name| Arc::from(name.as_str()));
        if let Some(name) = &new_name
            && let Some(&existing_id) = state.index.get(name)
            && existing_id != stream_id
        {
            return ApplyReply::err(UpdateStreamResult::NameAlreadyExists);
        }
        let options = match patched_options(
            &stream.options,
            &self.explicit_options,
            &self.derived_options,
        ) {
            Ok(options) => options,
            Err(PatchError::InvalidValue) => {
                return ApplyReply::err(UpdateStreamResult::InvalidOptionValue);
            }
            Err(PatchError::TooLarge) => {
                return ApplyReply::err(UpdateStreamResult::OptionsBlockTooLarge);
            }
        };
        // An equal patch stores nothing new, so it must not copy a stream
        // that a checkpoint capture shares.
        if options == stream.options && new_name.as_ref().is_none_or(|name| *name == stream.name) {
            return ApplyReply::ok(Bytes::new());
        }
        let before = stream_body(stream);

        let Some(stream) = state.items.make_mut(stream_id) else {
            return ApplyReply::err(UpdateStreamResult::StreamNotFound);
        };
        if let Some(name) = new_name {
            state.index.remove(&stream.name);
            stream.name = name.clone();
            state.index.insert(name, stream_id);
        }
        stream.options = options;
        // A patch of options that the body leaves out changes nothing public.
        let after = stream_body(stream);
        let changes = after
            .filter(|after| before.as_ref() != Some(after))
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::StreamUpdated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for DeleteStreamRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(DeleteStreamResult::StreamNotFound);
        };
        if state.refuses_shadow_delete(stream_id) {
            return ApplyReply::err(DeleteStreamResult::ShadowStreamReadOnly);
        }

        if let Some(reply) = state.begin_lifecycle(stream_id, None, LifecycleAction::DeleteStream) {
            return reply;
        }
        let Some(stream) = state.items.get(stream_id) else {
            return ApplyReply::err(DeleteStreamResult::StreamNotFound);
        };
        let name = stream.name.clone();
        let (requested_op, actor) = state.deletion_origin();
        let deleted = WireName::new(name.as_ref())
            .ok()
            .map(|wire_name| WireStreamDeletedBody {
                key: WireStreamKey::from(stream.as_ref()),
                created_at: stream.created_at.as_micros(),
                name: wire_name,
                requested_op,
            });
        // Roll the stream out of the node totals and evict its entries, so a
        // reused slab id starts with fresh stats. Before the removal: the
        // committed tree is what names the entries.
        state.stats_registry.remove_stream(stream_id, stream);
        let removed = state.items.remove(stream_id);
        state.index.remove(&name);
        state
            .created_index
            .remove(&(removed.created_at.as_micros(), stream_id));
        state.revision = state.revision.wrapping_add(1);
        state.namespace_revision = state.revision;
        for (topic_id, topic) in &removed.topics {
            state.retire_partitions(
                stream_id,
                topic_id,
                &topic.partitions,
                topic.skips_object_deletes(),
            );
            state.catalog_counts.remove_topic(topic);
        }
        // The dropped stream may have held groups with pending revocations.
        state.recompute_consumer_group_metadata();
        ApplyReply {
            deleted_resource: Some(DeletedResource::Stream(stream_id)),
            changes: deleted
                .map(|body| AppliedChange::new(&WireMetadataChange::StreamDeleted(body), actor))
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for CreateTopicWithAssignmentsRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.request.stream_id) else {
            return ApplyReply::err(CreateTopicResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(CreateTopicResult::ShadowStreamReadOnly);
        }
        create_topic(state, stream_id, None, self, timestamp)
    }
}

/// Where a topic goes whose create does not pick its id.
#[derive(Debug, Clone, Copy)]
pub(crate) enum FixedTopic {
    /// A shadow topic: at the peer's topic id, serving the peer's
    /// incarnation.
    Shadow {
        topic_id: usize,
        shadow: ShadowTopic,
    },
    /// A geo topic taken back from the store of a cluster that lost every
    /// disk: at that cluster's topic id, with its partitions at that
    /// cluster's revision, so their objects keep their keys.
    Restored {
        topic_id: usize,
        created_revision: u64,
        retired_cluster_uid: u128,
    },
}

impl FixedTopic {
    const fn topic_id(self) -> usize {
        match self {
            Self::Shadow { topic_id, .. } | Self::Restored { topic_id, .. } => topic_id,
        }
    }

    const fn shadow(self) -> Option<ShadowTopic> {
        match self {
            Self::Shadow { shadow, .. } => Some(shadow),
            Self::Restored { .. } => None,
        }
    }

    const fn recovered_from(self) -> Option<u128> {
        match self {
            Self::Restored {
                retired_cluster_uid,
                ..
            } => Some(retired_cluster_uid),
            Self::Shadow { .. } => None,
        }
    }
}

/// Create the topic that `request` describes in the stream `stream_id`: at
/// the lowest free topic id, or where `fixed` says.
#[allow(clippy::cast_possible_truncation, clippy::too_many_lines)]
pub(crate) fn create_topic(
    state: &mut StreamsInner,
    stream_id: usize,
    fixed: Option<FixedTopic>,
    request: &CreateTopicWithAssignmentsRequest,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    if state.lifecycle_blocks_topic_creation(stream_id) {
        return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
    }
    let name_arc: Arc<str> = Arc::from(request.request.name.as_str());
    // Validate under a short immutable borrow that ends before the
    // revision bump below takes `&mut state`.
    let topic_id = {
        let Some(stream) = state.items.get(stream_id) else {
            return ApplyReply::err(CreateTopicResult::StreamNotFound);
        };
        if stream.topic_index.contains_key(&name_arc)
            || fixed.is_some_and(|fixed| stream.topics.contains(fixed.topic_id()))
        {
            return ApplyReply::err(CreateTopicResult::NameAlreadyExists);
        }
        // Revisions only rise, and the reconcilers read the partition changes
        // after the revision they last saw.
        if let Some(FixedTopic::Restored {
            created_revision, ..
        }) = fixed
            && created_revision <= state.revision
        {
            return ApplyReply::err(ShadowTopicResult::InvalidTopicId);
        }
        // Topic slabs are per stream, so this caps topics WITHIN one stream.
        let topic_id = fixed.map_or_else(|| stream.topics.vacant_key(), FixedTopic::topic_id);
        if !admits_slab_key(topic_id, MAX_TOPICS) {
            return ApplyReply::err(CreateTopicResult::TooManyTopics);
        }
        // Checked before any mutation, so a rejected batch leaves no
        // half-built topic.
        if let Some(fault) = absolute_partition_ids_fault(&request.partitions) {
            return ApplyReply::err(fault);
        }
        topic_id
    };

    // Both blocks were validated and resolved at admission, so apply reads
    // them leniently: a key this build does not know is skipped, not
    // refused. Refusing would make the verdict depend on the build, and a
    // replica that predates a key would then be missing a topic its peers
    // committed. Decoded before the revision bump and the stats-registry
    // insert below, so a block this build cannot read at all leaves no
    // orphaned registry entry and wakes no reconciler.
    let explicit = TopicCreateOptions::parse_committed(&request.request.options);
    let derived = TopicCreateOptions::parse_committed(&request.derived_options);
    let (Ok(explicit_map), Ok(derived_map)) = (
        resource_options_from_wire(&request.request.options, true),
        resource_options_from_wire(&request.derived_options, false),
    ) else {
        return ApplyReply::err(CreateTopicResult::InvalidOptionValue);
    };
    let mut resolved = explicit.resolved_over(&derived);
    // The durability fields have no unset state, so a block without the key
    // parses as replicated. The derived block holds what admission chose for
    // the topic, which the overwrite below must keep.
    if !explicit_map.contains_key(&HeaderKey::from(OptionKey::Durability)) {
        resolved.durability = derived.durability;
    }
    if !explicit_map.contains_key(&HeaderKey::from(OptionKey::ConsumerOffsetDurability)) {
        resolved.consumer_offset_durability = derived.consumer_offset_durability;
    }
    let Ok(resolved_map) = resolved.to_option_map() else {
        return ApplyReply::err(CreateTopicResult::InvalidOptionValue);
    };
    // A geo topic's primary uploads a send before its partition encrypts
    // it, so the topic would store an encrypted stream's messages in the
    // clear. A stream gets its key at creation only, so a topic create is
    // the one place to refuse the pair, and only here does the stream's
    // committed state decide it.
    if resolved.is_geo()
        && state
            .items
            .get(stream_id)
            .is_some_and(|stream| !matches!(stream_wrap_set(&stream.options), Ok(None)))
    {
        return ApplyReply::err(CreateTopicResult::FeatureUnavailable);
    }

    // Explicit wins on collision. `partitions_count` cannot appear here at
    // all: it is a fixed field of the command, not an option key.
    let mut options = derived_map;
    options.extend(explicit_map);
    // A client may send the literal server-default sentinel (0) for a typed
    // key. The typed fields normalize it to absent and resolve the node
    // default, so the map has to report the resolved value too: otherwise
    // the merge above drops the derived entry and one `GetTopic` response
    // carries the resolved value in the fixed field and 0 in the options
    // block. Provenance is left alone - the client did name the key.
    for (key, resolved_value) in resolved_map {
        if let Some(option) = options.get_mut(&key) {
            option.value = resolved_value.value;
        }
    }

    let Ok(members) = assignment_members(&request.partitions) else {
        return ApplyReply::err(CreateTopicResult::InvalidReplicationFactor);
    };

    // Past validation: this commit adds partitions, so bump the
    // monotonic revision and stamp every new partition with it.
    let new_revision = match fixed {
        Some(FixedTopic::Restored {
            created_revision, ..
        }) => created_revision,
        _ => state.revision.wrapping_add(1),
    };
    state.revision = new_revision;
    state.namespace_revision = state.revision;

    // Share one `Arc<TopicStats>` across both left-right buffers via the
    // registry, parented to the stream's shared `Arc<StreamStats>`. The id
    // the insert uses is deterministic across buffers. Fetched under an
    // immutable borrow that ends before the `&mut stream` below, so the
    // registry access (a sibling field) does not alias.
    let parent_stats = {
        let Some(stream) = state.items.get(stream_id) else {
            return ApplyReply::err(CreateTopicResult::StreamNotFound);
        };
        stream.stats.clone()
    };
    let topic_stats = state
        .stats_registry
        .topic(stream_id, topic_id, parent_stats);

    let Some(stream) = state.items.make_mut(stream_id) else {
        return ApplyReply::err(CreateTopicResult::StreamNotFound);
    };

    let shadow = fixed.and_then(FixedTopic::shadow);
    let resolved = store_fixed_durability(&mut options, shadow.map(|shadow| shadow.geo_mode));
    let topic = Topic {
        id: topic_id,
        name: name_arc.clone(),
        created_at: timestamp,
        resolved,
        options,
        stats: topic_stats,
        partitions: Vec::new(),
        round_robin_counter: Arc::new(AtomicUsize::new(0)),
        consumer_groups: BTreeMap::new(),
        consumer_group_index: AHashMap::default(),
        next_consumer_group_id: 0,
        consumer_group_catalog_op: 0,
        created_op: state.apply_context.metadata_op,
        shadow,
        recovered_from: fixed.and_then(FixedTopic::recovered_from),
    };

    let inserted = if fixed.is_some() {
        // Validation found the key free.
        stream.topics.insert_at(topic_id, topic);
        topic_id
    } else {
        stream.topics.insert(topic)
    };
    debug_assert_eq!(inserted, topic_id, "vacant_key must match the insert slot");
    state.catalog_counts.topics += 1;
    if let Some(topic) = stream.topics.get_mut(inserted) {
        let skips_object_deletes = topic.skips_object_deletes();
        for (partition, members) in request.partitions.iter().zip(members) {
            let partition = Partition {
                id: partition.partition_id as usize,
                consensus_group_id: partition.consensus_group_id,
                created_at: timestamp,
                created_revision: new_revision,
                created_view: partition.initial_view,
                deleted_up_to_offset: 0,
                members,
                retirement_debt_op: 0,
                created_op: state.apply_context.metadata_op,
            };
            state.placement_index.insert(&partition);
            state.recent_partition_changes.push(
                new_revision,
                PartitionChange {
                    namespace: IggyNamespace::new(stream_id, inserted, partition.id),
                    created_revision: new_revision,
                    kind: PartitionChangeKind::Created,
                    skips_object_deletes,
                },
            );
            topic.partitions.push(partition);
        }
        topic.debug_assert_partition_ids_ascend();
    }

    stream.topic_index.insert(name_arc, topic_id);
    stream
        .topics_by_creation
        .insert((timestamp.as_micros(), topic_id));

    let Some(topic) = stream.topics.get(topic_id) else {
        return ApplyReply::err(CreateTopicResult::StreamNotFound);
    };
    let changes = topic_body(stream, topic)
        .map(|body| {
            AppliedChange::new(
                &WireMetadataChange::TopicCreated(body),
                change_actor(&state.apply_context),
            )
        })
        .into_iter()
        .collect();
    ApplyReply {
        changes,
        ..ApplyReply::ok(encode_create_topic_reply(
            &request.request.name,
            topic_id,
            topic,
            state.apply_context.metadata_op,
        ))
    }
}

/// A create reply's option blocks: the public projection, or none for a
/// resource this build cannot serve. The resource is stored either way, so the
/// committed verdict never depends on the local catalog.
pub(crate) fn public_reply_options(
    scope: OptionsScope,
    stored: &ResourceOptions,
) -> (WireOptions, WireOptions) {
    public_options(scope, stored)
        .and_then(|public| resource_options_to_wire_split(&public))
        .unwrap_or_else(|_| (WireOptions::empty(), WireOptions::empty()))
}

/// Encode the `CreateTopic` reply as `[TopicResponse][PartitionResponse]*`,
/// the `GetTopicResponse` shape the SDK already decodes, so the create
/// reply deserializes without a schema break. Returns empty bytes on a
/// `u32` overflow (same contract as a validation rejection) rather than
/// saturating to `u32::MAX`.
fn encode_create_topic_reply(
    name: &WireName,
    topic_id: usize,
    topic: &Topic,
    metadata_op: u64,
) -> Bytes {
    let Ok(topic_id_u32) = u32::try_from(topic_id) else {
        return Bytes::new();
    };
    let Ok(partitions_count_u32) = u32::try_from(topic.partitions.len()) else {
        return Bytes::new();
    };
    let (options, derived_options) = public_reply_options(OptionsScope::Topic, &topic.options);
    let header = TopicResponse {
        id: topic_id_u32,
        created_at: topic.created_at.into(),
        partitions_count: partitions_count_u32,
        size_bytes: 0,
        messages_count: 0,
        name: name.clone(),
        options,
        derived_options,
    };
    let Ok(partitions_resp) = topic
        .partitions
        .iter()
        .map(|p| {
            u32::try_from(p.id).map(|id| PartitionResponse {
                id,
                created_at: p.created_at.into(),
                segments_count: 0,
                current_offset: 0,
                size_bytes: 0,
                messages_count: 0,
                context: PartitionContext {
                    incarnation: p.created_revision,
                    owner_generation: 0,
                    metadata_op,
                },
                // A new topic always lists its members. Nothing is in sync
                // before the partition's primary first reports.
                members: p.members.map_or_default(|members| members.nodes().to_vec()),
                in_sync_members: Vec::new(),
            })
        })
        .collect::<Result<Vec<PartitionResponse>, _>>()
    else {
        return Bytes::new();
    };

    let mut buf = BytesMut::with_capacity(
        header.encoded_size()
            + partitions_resp
                .iter()
                .map(WireEncode::encoded_size)
                .sum::<usize>(),
    );
    header.encode(&mut buf);
    for partition in &partitions_resp {
        partition.encode(&mut buf);
    }
    buf.freeze()
}

impl StateHandler for UpdateTopicResolvedRequest {
    type State = StreamsInner;
    #[allow(clippy::too_many_lines)]
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(UpdateTopicResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(UpdateTopicResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(UpdateTopicResult::TopicNotFound);
        };
        if state.lifecycle_blocks(stream_id, Some(topic_id)) {
            return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
        }
        let Some(stream) = state.items.get(stream_id) else {
            return ApplyReply::err(UpdateTopicResult::StreamNotFound);
        };
        let Some(topic) = stream.topics.get(topic_id) else {
            return ApplyReply::err(UpdateTopicResult::TopicNotFound);
        };
        // A geo topic keeps the name and the options it was created with, all
        // but its durations and its read cache settings, and only a geo topic
        // has durations. The edge refuses such a patch by key when it can read
        // the topic, and this refuses one that reached the primary without
        // that read.
        if topic.resolved.topic_type == TopicType::Geo {
            if self.name.is_some()
                || !self.derived_options.is_empty()
                || !sets_only_geo_updatable(&self.explicit_options)
            {
                return ApplyReply::err(UpdateTopicResult::OptionNotUpdatable);
            }
        } else if sets_a_geo_duration(&self.explicit_options) {
            return ApplyReply::err(UpdateTopicResult::InvalidOptionValue);
        }
        // Every check runs before any mutation, so a refused patch leaves the
        // topic exactly as it was: no half-applied rename or option change.
        // The blocks are read leniently, a key this build does not know is
        // stored rather than refused, so the verdict never depends on the
        // build applying it.
        let new_name: Option<Arc<str>> = self.name.as_ref().map(|name| Arc::from(name.as_str()));
        if let Some(name) = &new_name
            && let Some(&existing_id) = stream.topic_index.get(name)
            && existing_id != topic_id
        {
            return ApplyReply::err(UpdateTopicResult::NameAlreadyExists);
        }
        let options = match patched_options(
            &topic.options,
            &self.explicit_options,
            &self.derived_options,
        ) {
            Ok(options) => options,
            Err(PatchError::InvalidValue) => {
                return ApplyReply::err(UpdateTopicResult::InvalidOptionValue);
            }
            Err(PatchError::TooLarge) => {
                return ApplyReply::err(UpdateTopicResult::OptionsBlockTooLarge);
            }
        };
        // The edge floor ran on a view a delete and recreate can outrun, and
        // `segment_size` is create-only, so the committed topic's value decides.
        let segment_size = topic.resolved.runtime.effective_segment_size();
        if let Some(max_topic_size) =
            TopicCreateOptions::parse_committed(&self.explicit_options).max_topic_size
            && !matches!(max_topic_size, MaxTopicSize::ServerDefault)
            && max_topic_size.as_bytes_u64() < segment_size.as_bytes_u64()
        {
            return ApplyReply::err(UpdateTopicResult::InvalidTopicSize);
        }
        // Two patches admitted on the same stored pair can each meet the rule
        // and break it together, so the pair this commit leaves decides.
        if validate_read_cache(&options).is_err() {
            return ApplyReply::err(UpdateTopicResult::InvalidOptionValue);
        }
        // An equal patch stores nothing new, so it must not copy a stream
        // that a checkpoint capture shares.
        if options == topic.options && new_name.as_ref().is_none_or(|name| *name == topic.name) {
            return ApplyReply::ok(Bytes::new());
        }
        let before = topic_body(stream, topic);

        let Some(stream) = state.items.make_mut(stream_id) else {
            return ApplyReply::err(UpdateTopicResult::StreamNotFound);
        };
        let Some(topic) = stream.topics.get_mut(topic_id) else {
            return ApplyReply::err(UpdateTopicResult::TopicNotFound);
        };
        if let Some(name) = new_name {
            stream.topic_index.remove(&topic.name);
            topic.name = name.clone();
            stream.topic_index.insert(name, topic_id);
        }
        let was_tiered = topic.resolved.tiered_storage;
        topic.set_options(options);
        // Only a build that knows the option admits its enable, and only once
        // every member of the cluster runs one, so every replica that applies
        // this takes the same branch and bumps the same revision.
        let newly_tiered =
            !was_tiered && topic.resolved.tiered_storage && !topic.partitions.is_empty();
        // A patch of options that the body leaves out changes nothing public.
        let after = stream
            .topics
            .get(topic_id)
            .and_then(|topic| topic_body(stream, topic));
        let changes = after
            .filter(|after| before.as_ref() != Some(after))
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::TopicUpdated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();
        if newly_tiered {
            state.revision = state.revision.wrapping_add(1);
            state.record_topic_partition_changes(
                stream_id,
                topic_id,
                PartitionChangeKind::TieringEnabled,
            );
        }
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for RewrapStreamKeysRequest {
    type State = StreamsInner;
    /// Replace the wrap set of every stream incarnation an entry still names.
    /// An entry for a recreated stream, another key or a malformed set is
    /// skipped, so a late or repeated rewrap never touches the wrong stream.
    /// Reply body: the number of sets replaced, `u32` LE.
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let mut replaced = 0u32;
        // The record of each rewrapped stream compares its first and last
        // state in this op, ascending by stream id.
        let mut before: BTreeMap<usize, Option<WireStreamBody>> = BTreeMap::new();
        for entry in &self.entries {
            let stream_id = entry.stream_id as usize;
            let Some(stream) = state.items.get(stream_id) else {
                continue;
            };
            if stream.created_op != entry.created_op {
                continue;
            }
            let Ok(Some(stored)) = stream_wrap_set(&stream.options) else {
                continue;
            };
            let Ok(set) = WrapSet::try_from(entry.wrap_set.as_ref()) else {
                continue;
            };
            if stored.key_fingerprint_bytes() != entry.key_fingerprint
                || set.key_fingerprint_bytes() != entry.key_fingerprint
                || set.origin() != stored.origin()
            {
                continue;
            }
            let Ok(value) = HeaderValue::try_from(set.as_ref()) else {
                continue;
            };
            before
                .entry(stream_id)
                .or_insert_with(|| stream_body(stream));
            let Some(stream) = state.items.make_mut(stream_id) else {
                continue;
            };
            stream.options.insert(
                HeaderKey::from(OptionKey::EncryptionKeyWrapped),
                OptionValue::explicit(value),
            );
            replaced += 1;
        }
        let actor = change_actor(&state.apply_context);
        let changes = before
            .into_iter()
            .filter_map(|(stream_id, before)| {
                let after = state
                    .items
                    .get(stream_id)
                    .and_then(|stream| stream_body(stream))?;
                (before.as_ref() != Some(&after))
                    .then(|| AppliedChange::new(&WireMetadataChange::StreamUpdated(after), actor))
            })
            .collect();
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::copy_from_slice(&replaced.to_le_bytes()))
        }
    }
}

/// Why a committed patch could not be applied.
pub(crate) enum PatchError {
    /// A block held an entry of a known kind with the wrong payload.
    InvalidValue,
    /// The patched map would exceed the options block limits.
    TooLarge,
}

/// Whether every key that `explicit` sets names one that an update can change
/// on a geo topic. The names alone decide, so every build gives the same
/// verdict for them.
fn sets_only_geo_updatable(explicit: &WireOptions) -> bool {
    explicit
        .into_iter()
        .all(|entry| names_a(entry.key, OptionKey::is_geo_updatable))
}

/// Whether a key that `explicit` sets names a duration of a geo topic.
fn sets_a_geo_duration(explicit: &WireOptions) -> bool {
    explicit
        .into_iter()
        .any(|entry| names_a(entry.key, OptionKey::is_geo_duration))
}

fn names_a(key: &[u8], kind: fn(OptionKey) -> bool) -> bool {
    str::from_utf8(key)
        .ok()
        .and_then(|name| name.parse::<OptionKey>().ok())
        .is_some_and(kind)
}

/// `current` with the patch applied: derived resets first, then the explicit
/// set entries, each replacing the stored entry of the same key. The patch's
/// `critical_keys` names are added to the stored marker instead.
///
/// The size check runs on the result, against the same caps a response
/// encoder enforces, so a stored map can always be read back. It depends only
/// on the committed blocks and state, so every replica reaches the same
/// verdict.
pub(crate) fn patched_options(
    current: &ResourceOptions,
    explicit: &WireOptions,
    derived: &WireOptions,
) -> Result<ResourceOptions, PatchError> {
    let mut explicit =
        resource_options_from_wire(explicit, true).map_err(|_| PatchError::InvalidValue)?;
    let derived =
        resource_options_from_wire(derived, false).map_err(|_| PatchError::InvalidValue)?;
    let marker_key = HeaderKey::from(OptionKey::CriticalKeys);
    let mut options = current.clone();
    options.extend(derived);
    if let Some(added) = explicit.remove(&marker_key) {
        let merged = merged_critical_marker(current.get(&marker_key), &added)?;
        options.insert(marker_key, OptionValue::explicit(merged));
    }
    options.extend(explicit);
    resource_options_to_wire(&options, OptionsProvenance::All).map_err(|_| PatchError::TooLarge)?;
    Ok(options)
}

/// The stored marker's names joined with the patch's, sorted and unique.
///
/// Plain text work, never a catalog lookup, so a name this build does not know
/// survives and every replica stores the same marker.
fn merged_critical_marker(
    stored: Option<&OptionValue>,
    added: &OptionValue,
) -> Result<HeaderValue, PatchError> {
    let mut names = BTreeSet::new();
    for marker in stored.into_iter().chain([added]) {
        let text = str::from_utf8(marker.value.as_bytes()).map_err(|_| PatchError::InvalidValue)?;
        names.extend(text.split(','));
    }
    let merged = names.into_iter().collect::<Vec<_>>().join(",");
    HeaderValue::try_from(merged.as_str()).map_err(|_| PatchError::TooLarge)
}

impl StateHandler for DeleteTopicRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(DeleteTopicResult::StreamNotFound);
        };
        if state.refuses_shadow_delete(stream_id) {
            return ApplyReply::err(DeleteTopicResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(DeleteTopicResult::TopicNotFound);
        };
        if let Some(reply) =
            state.begin_lifecycle(stream_id, Some(topic_id), LifecycleAction::DeleteTopic)
        {
            return reply;
        }
        let (requested_op, actor) = state.deletion_origin();
        let Some(stream) = state.items.make_mut(stream_id) else {
            return ApplyReply::err(DeleteTopicResult::StreamNotFound);
        };

        let Some(topic) = stream.topics.get(topic_id) else {
            return ApplyReply::err(DeleteTopicResult::TopicNotFound);
        };
        let name = topic.name.clone();
        let deleted = WireName::new(name.as_ref())
            .ok()
            .map(|wire_name| WireTopicDeletedBody {
                key: stream.topic_key(topic),
                created_at: topic.created_at.as_micros(),
                name: wire_name,
                requested_op,
            });
        // Read the ids off the committed topic before it goes: they are what
        // names its registry entries.
        let partition_ids: Vec<usize> = topic
            .partitions
            .iter()
            .map(|partition| partition.id)
            .collect();
        let removed = stream.topics.remove(topic_id);
        stream.topic_index.remove(&name);
        stream
            .topics_by_creation
            .remove(&(removed.created_at.as_micros(), topic_id));
        // Roll the topic and its partitions out of the stream total and evict
        // their entries, so a reused slab id starts from zero.
        state
            .stats_registry
            .remove_topic(stream_id, topic_id, &partition_ids);
        state.revision = state.revision.wrapping_add(1);
        state.namespace_revision = state.revision;
        state.retire_partitions(
            stream_id,
            topic_id,
            &removed.partitions,
            removed.skips_object_deletes(),
        );
        state.catalog_counts.remove_topic(&removed);
        // The dropped topic may have held groups with pending revocations.
        state.recompute_consumer_group_metadata();
        ApplyReply {
            deleted_resource: Some(DeletedResource::Topic {
                stream_id,
                topic_id,
            }),
            changes: deleted
                .map(|body| AppliedChange::new(&WireMetadataChange::TopicDeleted(body), actor))
                .into_iter()
                .collect(),
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for CreatePartitionsWithAssignmentsRequest {
    type State = StreamsInner;
    #[allow(clippy::too_many_lines)]
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.request.stream_id) else {
            return ApplyReply::err(CreatePartitionsResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(CreatePartitionsResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.request.topic_id) else {
            return ApplyReply::err(CreatePartitionsResult::TopicNotFound);
        };
        if state.lifecycle_blocks(stream_id, Some(topic_id)) {
            return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
        }

        // Resolve absolute partition ids under a borrow that ends before
        // the revision bump. Validate every id transition before mutating
        // topic.partitions; mid-batch overflow + retry would otherwise
        // re-base over a partial set and mint duplicate ids.
        let (resolved, members) = {
            let Some(stream) = state.items.get(stream_id) else {
                return ApplyReply::err(CreatePartitionsResult::StreamNotFound);
            };
            let Some(topic) = stream.topics.get(topic_id) else {
                return ApplyReply::err(CreatePartitionsResult::TopicNotFound);
            };
            if topic.resolved.partition_resize_policy == PartitionResizePolicy::Fixed {
                return ApplyReply::err(CreatePartitionsResult::PartitionResizeDisabled);
            }
            // Not `TransientNotAccepted`: a committed refusal is cached against
            // the request id, so a retry would replay it instead of admitting.
            let Some(members) = members_for_topic(topic, &self.partitions) else {
                return ApplyReply::err(CreatePartitionsResult::InvalidReplicationFactor);
            };

            let base_partition_id = topic
                .partitions
                .iter()
                .map(|partition| partition.id)
                .max()
                .and_then(|partition_id| partition_id.checked_add(1))
                .unwrap_or(0);
            let Ok(base_partition_id) = u32::try_from(base_partition_id) else {
                return ApplyReply::err(CreatePartitionsResult::InvalidPartitionsCount);
            };

            let mut resolved: Vec<usize> = Vec::with_capacity(self.partitions.len());
            for partition in &self.partitions {
                let Some(resolved_id_u32) = partition.partition_id.checked_add(base_partition_id)
                else {
                    return ApplyReply::err(CreatePartitionsResult::InvalidPartitionsCount);
                };
                let Ok(resolved_id_usize) = usize::try_from(resolved_id_u32) else {
                    return ApplyReply::err(CreatePartitionsResult::InvalidPartitionsCount);
                };
                // The `u32` guards above only catch overflow.
                // `MAX_PARTITIONS_PER_REQUEST` bounds one call, not the running
                // total, so without this a topic accumulates past the packed
                // field across calls and its ids alias. Against `MAX_PARTITIONS`,
                // never `PARTITION_MASK`, which is the looser bound.
                if resolved_id_usize >= MAX_PARTITIONS {
                    return ApplyReply::err(CreatePartitionsResult::PartitionIdSpaceExhausted);
                }
                // Two offsets resolving to one id alias onto a single namespace,
                // and ids that do not ascend hide a partition from the lookups
                // that search `topic.partitions` by id. Existing partitions sit
                // below every new id: `base` is one past the max.
                if resolved
                    .last()
                    .is_some_and(|last| resolved_id_usize <= *last)
                {
                    return ApplyReply::err(CreatePartitionsResult::InvalidPartitionsCount);
                }
                resolved.push(resolved_id_usize);
            }
            (resolved, members)
        };

        let new_revision = state.revision.wrapping_add(1);
        state.revision = new_revision;
        state.namespace_revision = state.revision;

        let Some(stream) = state.items.make_mut(stream_id) else {
            return ApplyReply::err(CreatePartitionsResult::StreamNotFound);
        };
        let Some(topic) = stream.topics.get_mut(topic_id) else {
            return ApplyReply::err(CreatePartitionsResult::TopicNotFound);
        };
        let skips_object_deletes = topic.skips_object_deletes();
        for ((resolved_id_usize, partition), members) in resolved
            .into_iter()
            .zip(self.partitions.iter())
            .zip(members)
        {
            let partition = Partition {
                id: resolved_id_usize,
                consensus_group_id: partition.consensus_group_id,
                created_at: timestamp,
                created_revision: new_revision,
                created_view: partition.initial_view,
                deleted_up_to_offset: 0,
                members,
                retirement_debt_op: 0,
                created_op: state.apply_context.metadata_op,
            };
            state.placement_index.insert(&partition);
            state.recent_partition_changes.push(
                new_revision,
                PartitionChange {
                    namespace: IggyNamespace::new(stream_id, topic_id, partition.id),
                    created_revision: new_revision,
                    kind: PartitionChangeKind::Created,
                    skips_object_deletes,
                },
            );
            topic.partitions.push(partition);
        }
        topic.debug_assert_partition_ids_ascend();
        // Added partitions are unassigned until the groups rebalance.
        topic.rebalance_consumer_groups(state.apply_context.metadata_op, timestamp);
        state.recompute_consumer_group_metadata();
        let changes = if self.partitions.is_empty() {
            Vec::new()
        } else {
            state
                .partitions_changed(stream_id, topic_id, Vec::new(), None)
                .map(|body| {
                    AppliedChange::new(
                        &WireMetadataChange::PartitionsChanged(body),
                        change_actor(&state.apply_context),
                    )
                })
                .into_iter()
                .collect()
        };

        // Matches legacy CreatePartitions wire contract: empty-ok body on
        // success. SDK discards the reply payload (resolved ids are derivable
        // from the request's base + count).
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for DeletePartitionsRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
            return ApplyReply::err(DeletePartitionsResult::StreamNotFound);
        };
        if state.refuses_shadow_write(stream_id) {
            return ApplyReply::err(DeletePartitionsResult::ShadowStreamReadOnly);
        }
        let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
            return ApplyReply::err(DeletePartitionsResult::TopicNotFound);
        };

        let Some(stream) = state.items.get(stream_id) else {
            return ApplyReply::err(DeletePartitionsResult::StreamNotFound);
        };
        let Some(topic) = stream.topics.get(topic_id) else {
            return ApplyReply::err(DeletePartitionsResult::TopicNotFound);
        };

        let count_to_delete = self.partitions_count as usize;
        if topic.resolved.partition_resize_policy == PartitionResizePolicy::Fixed {
            return ApplyReply::err(DeletePartitionsResult::PartitionResizeDisabled);
        }
        if count_to_delete > topic.partitions.len() {
            return ApplyReply::err(DeletePartitionsResult::InvalidPartitionsCount);
        }
        if let Some(reply) = state.begin_lifecycle(
            stream_id,
            Some(topic_id),
            LifecycleAction::DeletePartitions {
                count: self.partitions_count,
            },
        ) {
            return reply;
        }
        let Some(topic) = state
            .items
            .make_mut(stream_id)
            .and_then(|stream| stream.topics.get_mut(topic_id))
        else {
            return ApplyReply::err(DeletePartitionsResult::TopicNotFound);
        };
        // Zero count is rejected pre-consensus; a replayed legacy entry still
        // applies as the historical ok no-op.
        let mut changes = Vec::new();
        if count_to_delete > 0 {
            let retained = topic.partitions.len() - count_to_delete;
            // Read the ids off the removed tail: `retained` is a count, and
            // only a primary that minted dense ids makes it double as an id
            // threshold.
            let removed = topic.partitions.split_off(retained);
            let skips_object_deletes = topic.skips_object_deletes();
            let removed_ids: Vec<usize> = removed.iter().map(|partition| partition.id).collect();
            // Members assigned the removed partitions must give them up.
            topic.rebalance_consumer_groups(state.apply_context.metadata_op, timestamp);
            state.recompute_consumer_group_metadata();
            // Roll the removed partitions out of the topic and stream totals
            // and evict their entries, so re-minted ids start from zero.
            state
                .stats_registry
                .remove_partitions(stream_id, topic_id, &removed_ids);
            state.revision = state.revision.wrapping_add(1);
            state.namespace_revision = state.revision;
            state.retire_partitions(stream_id, topic_id, &removed, skips_object_deletes);
            let (requested_op, actor) = state.deletion_origin();
            let mut removed_ids: Vec<u32> = removed_ids
                .iter()
                .filter_map(|&id| u32::try_from(id).ok())
                .collect();
            removed_ids.sort_unstable();
            changes.extend(
                state
                    .partitions_changed(stream_id, topic_id, removed_ids, requested_op)
                    .map(|body| {
                        AppliedChange::new(&WireMetadataChange::PartitionsChanged(body), actor)
                    }),
            );
        }
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

/// Snapshot representation for the Streams state machine.
///
/// Serialized-form invariant (see [`crate::stm::snapshot::MetadataSnapshot`]):
/// `items` and the nested `topics` / `consumer_groups` / `partitions` stay ordered
/// `Vec`s, so two replicas with the same state write the same bytes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StreamsSnapshot {
    pub items: Vec<(usize, StreamSnapshot)>,
    /// `#[serde(default)]` so older snapshots restore at revision 0.
    #[serde(default)]
    pub revision: u64,
    pub namespace_revision: u64,
    pub lifecycle_intents: BTreeMap<u64, LifecycleIntent>,
    /// `#[serde(default)]` so older snapshots restore with no retired origin.
    #[serde(default)]
    pub retired_origins: BTreeMap<String, RetiredOrigin>,
    /// `#[serde(default)]` so a version 21 snapshot restores with no admission.
    #[serde(default)]
    pub cluster: ClusterState,
}

/// The Streams section of one commit, holding each stream by pointer.
///
/// Taking it copies no stream, and a later apply copies only the stream it
/// changes, so the capture can be encoded while the live state moves on.
/// `StreamsEncoder` encodes it to the bytes of the [`StreamsSnapshot`] of the
/// same commit, except that the stream and topic totals are shared atomics, read
/// as each stream is encoded. No restore reads them, see
/// `StreamsInner::inner_from_snapshot`.
#[derive(Debug)]
pub struct StreamsCapture {
    items: Vec<(usize, Arc<Stream>)>,
    revision: u64,
    namespace_revision: u64,
    lifecycle_intents: BTreeMap<u64, LifecycleIntent>,
    retired_origins: BTreeMap<String, RetiredOrigin>,
    cluster: ClusterState,
}

impl StreamsInner {
    #[must_use]
    pub fn capture(&self) -> StreamsCapture {
        StreamsCapture {
            items: self
                .items
                .iter()
                .map(|(stream_id, stream)| (stream_id, Arc::clone(stream)))
                .collect(),
            revision: self.revision,
            namespace_revision: self.namespace_revision,
            lifecycle_intents: self.lifecycle_intents.clone(),
            retired_origins: self.retired_origins.clone(),
            cluster: self.cluster.clone(),
        }
    }
}

impl Streams {
    #[must_use]
    pub fn capture(&self) -> StreamsCapture {
        self.inner.read(StreamsInner::capture)
    }
}

/// The length of the msgpack array a [`StreamsSnapshot`] encodes as.
const STREAMS_SNAPSHOT_FIELDS: usize = 6;
/// The length of the msgpack array a [`StreamSnapshot`] encodes as.
const STREAM_SNAPSHOT_FIELDS: usize = 8;
/// The length of the msgpack array a [`TopicSnapshot`] encodes as.
const TOPIC_SNAPSHOT_FIELDS: usize = 12;
/// The length of the msgpack array a key with its value encodes as.
const KEYED_FIELDS: usize = 2;

/// Writes what the derived `Serialize` of [`StreamsSnapshot`] writes for a
/// [`StreamsCapture`], one step at a time: the array headers, the steps of
/// each stream (see [`StreamSteps`]), the revisions, the steps of
/// [`LifecycleIntentsEncoder`], then the retired origins and the cluster
/// membership.
///
/// The last step of a stream drops its pointer, so a later write to that
/// stream copies nothing. A write to it before that step copies the stream.
#[derive(Debug)]
pub(crate) struct StreamsEncoder {
    streams: std::vec::IntoIter<(usize, Arc<Stream>)>,
    /// The stream that the steps are inside.
    stream: Option<StreamSteps>,
    /// `revision` and `namespace_revision`, until a step wrote them.
    revisions: Option<(u64, u64)>,
    lifecycle_intents: LifecycleIntentsEncoder,
    /// One entry for each geo peer that never returns, so the last step
    /// writes them whole.
    retired_origins: BTreeMap<String, RetiredOrigin>,
    cluster: ClusterState,
    headers_written: bool,
}

impl From<StreamsCapture> for StreamsEncoder {
    fn from(capture: StreamsCapture) -> Self {
        Self {
            streams: capture.items.into_iter(),
            stream: None,
            revisions: Some((capture.revision, capture.namespace_revision)),
            lifecycle_intents: capture.lifecycle_intents.into(),
            retired_origins: capture.retired_origins,
            cluster: capture.cluster,
            headers_written: false,
        }
    }
}

impl StreamsEncoder {
    /// Append the next step to `out` and return whether steps remain.
    pub(crate) fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        if !self.headers_written {
            encode_array_len(out, STREAMS_SNAPSHOT_FIELDS)?;
            encode_array_len(out, self.streams.len())?;
            self.headers_written = true;
            return Ok(true);
        }
        if let Some(stream) = &mut self.stream {
            if !stream.encode_next(out)? {
                self.stream = None;
            }
            return Ok(true);
        }
        if let Some((stream_id, stream)) = self.streams.next() {
            encode_array_len(out, KEYED_FIELDS)?;
            encode_value(out, &stream_id)?;
            self.stream = Some(StreamSteps {
                stream,
                next: StreamStep::Head,
            });
            return Ok(true);
        }
        if let Some((revision, namespace_revision)) = self.revisions.take() {
            encode_value(out, &revision)?;
            encode_value(out, &namespace_revision)?;
        }
        if self.lifecycle_intents.encode_next(out)? {
            return Ok(true);
        }
        encode_value(out, &self.retired_origins)?;
        encode_value(out, &self.cluster)?;
        Ok(false)
    }
}

/// The place of the next step inside one stream. A partition, a group member
/// and a group assignment each take one step, because a topic can hold very
/// many of them.
#[derive(Debug, Clone, Copy)]
enum StreamStep {
    /// The fields of the stream ahead of its topics.
    Head,
    /// The head of the first topic from this id on. Without one, the fields
    /// of the stream after its topics.
    Topic(usize),
    /// The partition at `index`. Past the last one, the header of the groups.
    Partition { topic_id: usize, index: usize },
    /// The head of the first group after `after`. Without one, the fields of
    /// the topic after its groups.
    Group { topic_id: usize, after: Option<u64> },
    /// The first member from `key` on. Without one, the header of the
    /// assignments.
    Member {
        topic_id: usize,
        group_id: u64,
        key: usize,
    },
    /// The first assignment after partition `after`. Without one, the group
    /// ends.
    Assignment {
        topic_id: usize,
        group_id: u64,
        after: Option<usize>,
    },
}

/// Writes what the derived `Serialize` of [`StreamSnapshot`] writes for a
/// [`Stream`], one [`StreamStep`] at a time.
#[derive(Debug)]
struct StreamSteps {
    stream: Arc<Stream>,
    next: StreamStep,
}

impl StreamSteps {
    /// Append the next step to `out` and return whether steps remain.
    #[allow(clippy::too_many_lines)]
    fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        let stream = self.stream.as_ref();
        self.next = match self.next {
            StreamStep::Head => {
                encode_array_len(out, STREAM_SNAPSHOT_FIELDS)?;
                encode_value(out, &stream.id)?;
                encode_value(out, stream.name.as_ref())?;
                encode_value(out, &stream.created_at)?;
                encode_value(out, &StatsSnapshot::from(stream.stats.load_for_snapshot()))?;
                encode_array_len(out, stream.topics.len())?;
                StreamStep::Topic(0)
            }
            StreamStep::Topic(from) => {
                let Some((topic_id, topic)) = stream.topics.iter_from(from).next() else {
                    encode_value(out, &stream.options)?;
                    encode_value(out, &stream.created_op)?;
                    encode_value(out, &stream.shadow)?;
                    return Ok(false);
                };
                encode_topic_head(out, topic_id, topic)?;
                StreamStep::Partition { topic_id, index: 0 }
            }
            StreamStep::Partition { topic_id, index } => {
                let topic = captured_topic(stream, topic_id)?;
                if let Some(partition) = topic.partitions.get(index) {
                    encode_value(out, &PartitionSnapshot::from(partition))?;
                    StreamStep::Partition {
                        topic_id,
                        index: index + 1,
                    }
                } else {
                    encode_array_len(out, topic.consumer_groups.len())?;
                    StreamStep::Group {
                        topic_id,
                        after: None,
                    }
                }
            }
            StreamStep::Group { topic_id, after } => {
                let topic = captured_topic(stream, topic_id)?;
                if let Some((group_id, group)) = first_after(&topic.consumer_groups, after) {
                    encode_group_head(out, *group_id, group)?;
                    StreamStep::Member {
                        topic_id,
                        group_id: *group_id,
                        key: 0,
                    }
                } else {
                    encode_value(out, &topic.next_consumer_group_id)?;
                    encode_value(out, &topic.options)?;
                    encode_value(out, &topic.consumer_group_catalog_op)?;
                    encode_value(out, &topic.created_op)?;
                    encode_value(out, &topic.shadow)?;
                    encode_value(out, &topic.recovered_from)?;
                    StreamStep::Topic(topic_id + 1)
                }
            }
            StreamStep::Member {
                topic_id,
                group_id,
                key,
            } => {
                let group = captured_group(stream, topic_id, group_id)?;
                if let Some((member_key, member)) = group.members.iter_from(key).next() {
                    let member = ConsumerGroupMemberSnapshot::from(member);
                    encode_value(out, &(member_key, member))?;
                    StreamStep::Member {
                        topic_id,
                        group_id,
                        key: member_key + 1,
                    }
                } else {
                    encode_map_len(out, group.assignments.len())?;
                    StreamStep::Assignment {
                        topic_id,
                        group_id,
                        after: None,
                    }
                }
            }
            StreamStep::Assignment {
                topic_id,
                group_id,
                after,
            } => {
                let group = captured_group(stream, topic_id, group_id)?;
                if let Some((partition_id, assignment)) = first_after(&group.assignments, after) {
                    encode_value(out, partition_id)?;
                    encode_value(out, assignment)?;
                    StreamStep::Assignment {
                        topic_id,
                        group_id,
                        after: Some(*partition_id),
                    }
                } else {
                    StreamStep::Group {
                        topic_id,
                        after: Some(group_id),
                    }
                }
            }
        };
        Ok(true)
    }
}

/// The entry of a topic in its stream, up to the header of its partitions.
fn encode_topic_head(
    out: &mut Vec<u8>,
    topic_id: usize,
    topic: &Topic,
) -> Result<(), SnapshotError> {
    encode_array_len(out, KEYED_FIELDS)?;
    encode_value(out, &topic_id)?;
    encode_array_len(out, TOPIC_SNAPSHOT_FIELDS)?;
    encode_value(out, &topic.id)?;
    encode_value(out, topic.name.as_ref())?;
    encode_value(out, &topic.created_at)?;
    encode_value(out, &StatsSnapshot::from(topic.stats.load_for_snapshot()))?;
    encode_array_len(out, topic.partitions.len())
}

/// The entry of a group in its topic, up to the header of its members.
fn encode_group_head(
    out: &mut Vec<u8>,
    group_id: u64,
    group: &ConsumerGroup,
) -> Result<(), SnapshotError> {
    encode_array_len(out, KEYED_FIELDS)?;
    encode_value(out, &group_id)?;
    encode_array_len(out, CONSUMER_GROUP_SNAPSHOT_FIELDS)?;
    encode_value(out, &group.id)?;
    encode_value(out, &group.generation)?;
    encode_value(out, group.name.as_ref())?;
    encode_array_len(out, group.members.len())
}

/// The topic that an earlier step of the same capture found at `topic_id`.
fn captured_topic(stream: &Stream, topic_id: usize) -> Result<&Topic, SnapshotError> {
    stream
        .topics
        .get(topic_id)
        .ok_or(SnapshotError::InvalidState(
            "a captured stream lost a topic between two steps",
        ))
}

/// The group that an earlier step of the same capture found at `group_id`.
fn captured_group(
    stream: &Stream,
    topic_id: usize,
    group_id: u64,
) -> Result<&ConsumerGroup, SnapshotError> {
    captured_topic(stream, topic_id)?
        .consumer_groups
        .get(&group_id)
        .map(Box::as_ref)
        .ok_or(SnapshotError::InvalidState(
            "a captured topic lost a consumer group between two steps",
        ))
}

/// The first entry of `map` after key `after`, or its first entry.
fn first_after<K: Ord + Copy, V>(map: &BTreeMap<K, V>, after: Option<K>) -> Option<(&K, &V)> {
    map.range(range_after(after.as_ref(), false)).next()
}

impl From<(u64, u64, u32)> for StatsSnapshot {
    fn from((size_bytes, messages_count, segments_count): (u64, u64, u32)) -> Self {
        Self {
            size_bytes,
            messages_count,
            segments_count,
        }
    }
}

impl From<&Partition> for PartitionSnapshot {
    fn from(partition: &Partition) -> Self {
        Self {
            id: partition.id,
            consensus_group_id: partition.consensus_group_id,
            created_at: partition.created_at,
            created_revision: partition.created_revision,
            created_view: partition.created_view,
            deleted_up_to_offset: partition.deleted_up_to_offset,
            members: partition
                .members
                .map_or_default(|members| members.nodes().to_vec()),
            retirement_debt_op: partition.retirement_debt_op,
            created_op: partition.created_op,
        }
    }
}

impl From<StreamsCapture> for StreamsSnapshot {
    fn from(capture: StreamsCapture) -> Self {
        Self {
            items: capture
                .items
                .iter()
                .map(|(stream_id, stream)| (*stream_id, StreamSnapshot::from(stream.as_ref())))
                .collect(),
            revision: capture.revision,
            namespace_revision: capture.namespace_revision,
            lifecycle_intents: capture.lifecycle_intents,
            retired_origins: capture.retired_origins,
            cluster: capture.cluster,
        }
    }
}

impl From<&Stream> for StreamSnapshot {
    fn from(stream: &Stream) -> Self {
        let topics: Vec<(usize, TopicSnapshot)> = stream
            .topics
            .iter()
            .map(|(topic_id, topic)| {
                (
                    topic_id,
                    TopicSnapshot {
                        id: topic.id,
                        name: topic.name.to_string(),
                        created_at: topic.created_at,
                        options: topic.options.clone(),
                        stats: topic.stats.load_for_snapshot().into(),
                        partitions: topic.partitions.iter().map(Into::into).collect(),
                        consumer_groups: topic
                            .consumer_groups
                            .iter()
                            .map(|(&id, group)| (id, ConsumerGroupSnapshot::from_group(group)))
                            .collect(),
                        next_consumer_group_id: topic.next_consumer_group_id,
                        consumer_group_catalog_op: topic.consumer_group_catalog_op,
                        created_op: topic.created_op,
                        shadow: topic.shadow,
                        recovered_from: topic.recovered_from,
                    },
                )
            })
            .collect();
        Self {
            id: stream.id,
            name: stream.name.to_string(),
            created_at: stream.created_at,
            stats: stream.stats.load_for_snapshot().into(),
            topics,
            options: stream.options.clone(),
            created_op: stream.created_op,
            shadow: stream.shadow.clone(),
        }
    }
}

impl Snapshotable for Streams {
    type Snapshot = StreamsSnapshot;

    fn to_snapshot(&self) -> Self::Snapshot {
        self.capture().into()
    }

    fn from_snapshot(
        snapshot: Self::Snapshot,
    ) -> Result<Self, crate::stm::snapshot::SnapshotError> {
        snapshot.validate_ownership_history(u64::MAX)?;
        snapshot.validate_partition_members()?;
        snapshot.validate_partition_order()?;
        snapshot.cluster.validate()?;
        // Boot: no live registry exists yet, so mint one. Safe because
        // `new_from_empty` clones this single inner onto the other left-right
        // buffer rather than building a second one.
        //
        // The checkpoint's topic and stream aggregates are not adopted (see
        // `inner_from_snapshot`), so this starts every total at zero and boot
        // folds the real ones back in from disk.
        let inner = StreamsInner::inner_from_snapshot(snapshot, Arc::new(StatsRegistry::default()));
        Ok(inner.into())
    }
}

const PARTITION_IDS_DO_NOT_ASCEND: &str = "partition ids of a topic do not ascend";

impl StreamsSnapshot {
    pub(crate) fn validate_partition_members(&self) -> Result<(), SnapshotError> {
        let valid = self
            .items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .flat_map(|(_, topic)| topic.partitions.iter())
            .all(|partition| {
                partition.members.is_empty() || ReplicaSet::new(&partition.members).is_ok()
            });
        if valid {
            Ok(())
        } else {
            Err(SnapshotError::InvalidState(
                "partition member list is empty, oversized or repeats a node",
            ))
        }
    }

    /// A restore keeps the order of each topic's partitions, and
    /// [`partition_position`] and [`Topic::partitions_after`] search them by id.
    /// Ids that do not strictly ascend would hide a live partition from both.
    pub(crate) fn validate_partition_order(&self) -> Result<(), SnapshotError> {
        let ascending = self
            .items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .all(|(_, topic)| {
                topic
                    .partitions
                    .is_sorted_by(|left, right| left.id < right.id)
            });
        if ascending {
            Ok(())
        } else {
            Err(SnapshotError::InvalidState(PARTITION_IDS_DO_NOT_ASCEND))
        }
    }
}

impl StreamsInner {
    /// Rebuild from a snapshot section IN PLACE, keeping the live stats
    /// registry.
    ///
    /// The restore command is absorbed on BOTH left-right buffers, so minting
    /// a registry here would hand the two buffers different `Arc`s and split
    /// every direct partition-plane counter increment by publish parity --
    /// exactly what [`StatsRegistry`] exists to prevent. Carrying the registry
    /// across also preserves the `Arc<PartitionStats>` the data plane
    /// registered at bootstrap and reconcile, which nothing in a snapshot can
    /// reconstruct (partition counters are not snapshotted).
    pub(crate) fn restore_in_place(&mut self, snapshot: StreamsSnapshot) {
        let registry = Arc::clone(&self.stats_registry);
        // Slab keys are recycled, so an entry left over from a stream the
        // snapshot does not have would hand its counters to whatever lands in
        // that slot next.
        registry.retain_from_snapshot(&snapshot);
        *self = Self::inner_from_snapshot(snapshot, registry);
        // The donor's aggregates describe the donor's partitions; this node kept
        // its own the whole time, so the totals come from the surviving entries.
        self.stats_registry.rebuild_parent_totals(&self.items);
    }

    /// Build a complete `StreamsInner` from a snapshot section against
    /// `stats_registry`. Shared by wrapper construction
    /// ([`Snapshotable::from_snapshot`]) and the in-place restore command
    /// (state transfer), which absorbs it on both left-right buffers.
    ///
    /// [`StatsSnapshot`] is decoded but never stored. Both callers derive the
    /// topic and stream totals from this node's own partition entries instead:
    /// state transfer through [`StatsRegistry::rebuild_parent_totals`], boot by
    /// folding each shard's `load_partition` delta in as it materializes.
    /// Adopting them would be actively wrong at both ends. A checkpoint reads a
    /// stream's total and its topics' as separate loads while the partition
    /// plane keeps counting, so they can disagree in either direction, and a
    /// replayed `DeleteTopic` over that torn shape rolls a topic back against a
    /// stream that never held it, clamps, and raises the rollup-underflow alarm
    /// on every boot with no real divergence behind it. A snapshot's totals are
    /// the DONOR's, over children the receiver kept the whole time.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn inner_from_snapshot(
        snapshot: StreamsSnapshot,
        stats_registry: Arc<StatsRegistry>,
    ) -> Self {
        let mut index: AHashMap<Arc<str>, usize> = AHashMap::new();
        let mut stream_entries: Vec<(usize, Arc<Stream>)> = Vec::new();

        for (slab_key, stream_snap) in snapshot.items {
            let stream_stats = stats_registry.stream(slab_key);

            let mut topic_index: AHashMap<Arc<str>, usize> = AHashMap::new();
            let mut topic_entries: Vec<(usize, Topic)> = Vec::new();
            let mut topics_by_creation = BTreeSet::new();

            for (topic_slab_key, topic_snap) in stream_snap.topics {
                let topic_stats =
                    stats_registry.topic(slab_key, topic_slab_key, stream_stats.clone());
                let topic_name: Arc<str> = Arc::from(topic_snap.name.as_str());
                let mut options = topic_snap.options;
                let resolved = store_fixed_durability(
                    &mut options,
                    topic_snap.shadow.map(|shadow| shadow.geo_mode),
                );
                let topic = Topic {
                    id: topic_snap.id,
                    name: topic_name.clone(),
                    created_at: topic_snap.created_at,
                    resolved,
                    options,
                    stats: topic_stats,
                    partitions: topic_snap
                        .partitions
                        .into_iter()
                        .map(|partition| {
                            Partition::try_from(partition).expect(
                                "StreamsSnapshot::validate_partition_members runs before restore",
                            )
                        })
                        .collect(),
                    // Not snapshotted (see `TopicSnapshot`): start fresh.
                    round_robin_counter: Arc::new(AtomicUsize::new(0)),
                    consumer_group_index: topic_snap
                        .consumer_groups
                        .iter()
                        .map(|(_, group_snap)| (Arc::from(group_snap.name.as_str()), group_snap.id))
                        .collect(),
                    next_consumer_group_id: topic_snap.next_consumer_group_id.max(
                        topic_snap
                            .consumer_groups
                            .iter()
                            .map(|(id, _)| id + 1)
                            .max()
                            .unwrap_or(0),
                    ),
                    consumer_group_catalog_op: topic_snap.consumer_group_catalog_op,
                    created_op: topic_snap.created_op,
                    shadow: topic_snap.shadow,
                    recovered_from: topic_snap.recovered_from,
                    consumer_groups: topic_snap
                        .consumer_groups
                        .into_iter()
                        .map(|(id, group_snap)| (id, Box::new(group_snap.into_group())))
                        .collect(),
                };
                topic_index.insert(topic_name, topic_slab_key);
                topics_by_creation.insert((topic.created_at.as_micros(), topic_slab_key));
                topic_entries.push((topic_slab_key, topic));
            }

            let topics: IdSlab<Topic> = topic_entries.into_iter().collect();

            let stream_name: Arc<str> = Arc::from(stream_snap.name.as_str());
            let stream = Stream {
                id: stream_snap.id,
                name: stream_name.clone(),
                created_at: stream_snap.created_at,
                options: stream_snap.options,
                created_op: stream_snap.created_op,
                shadow: stream_snap.shadow,
                stats: stream_stats,
                topics,
                topic_index,
                topics_by_creation,
            };

            index.insert(stream_name, slab_key);
            stream_entries.push((slab_key, Arc::new(stream)));
        }

        let items: IdSlab<Arc<Stream>> = stream_entries.into_iter().collect();
        let mut lifecycle_intents = snapshot.lifecycle_intents;
        for intent in lifecycle_intents.values_mut() {
            intent.rebuild_partition_index();
        }
        let lifecycle_scopes = lifecycle_intents
            .values()
            .map(LifecycleIntent::scope)
            .collect();
        let placement_index = PlacementIndex::build(&items);
        let catalog_counts = CatalogCounts::build(&items);
        let retirement_debt_revision = items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .flat_map(|(_, topic)| topic.partitions.iter())
            .map(|partition| partition.retirement_debt_op)
            .max()
            .unwrap_or(0);
        let created_index = items
            .iter()
            .map(|(id, stream)| (stream.created_at.as_micros(), id))
            .collect();
        let mut inner = Self {
            index,
            items,
            created_index,
            revision: snapshot.revision,
            namespace_revision: snapshot.namespace_revision,
            retirement_debt_revision,
            recent_retirement_debts: RecentRetirementDebts::after(retirement_debt_revision),
            lifecycle_intents,
            lifecycle_scopes,
            finalizing_lifecycle: None,
            shadow_write: false,
            retired_origins: snapshot.retired_origins,
            cluster: snapshot.cluster,
            // Recomputed from the restored groups just below.
            pending_revocations: BTreeMap::new(),
            consumer_group_members: AHashMap::new(),
            placement_index,
            catalog_counts,
            recent_partition_changes: RecentPartitionChanges::after(snapshot.revision),
            installed_snapshot_op: 0,
            last_result: None,
            apply_context: ApplyContext::default(),
            stats_registry,
        };
        inner.recompute_consumer_group_metadata();
        inner
    }
}

impl_fill_restore!(Streams, streams);

impl FillSnapshot<MetadataCapture> for Streams {
    fn fill_snapshot(&self, capture: &mut MetadataCapture) -> Result<(), SnapshotError> {
        capture.streams = Some(self.capture());
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::stm::cluster::tests::bound_cluster;
    use crate::stm::consumer_group::tests::{complete_pending_revocations, join};
    use crate::stm::consumer_group::{ConsumerGroupAssignment, ConsumerGroupMember};
    use crate::stm::result::{
        CreateConsumerGroupResult, DeleteConsumerGroupResult, LeaveConsumerGroupResult,
    };
    use crate::stm::snapshot::MetadataSnapshot;
    use iggy_binary_protocol::WireName;
    use iggy_binary_protocol::codec::WireDecode;
    use iggy_binary_protocol::primitives::metadata_changes::WirePartitionHandedOverBody;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::partitions::{
        CreatePartitionsRequest as WireCreatePartitionsRequest,
        CreatePartitionsWithAssignmentsRequest, InstallConsumerGroupOwnerRequest,
    };
    use iggy_binary_protocol::requests::streams::RewrapStreamKeyEntry;
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest as WireCreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::responses::topics::get_topic::GetTopicResponse;
    use iggy_common::{
        CompressionAlgorithm, DEFAULT_SEGMENT_SIZE, Durability, GeoMode, HeaderKey, HeaderKind,
        IggyError, OptionKey, OptionValue, OptionValueCodec, ServerKeyContext, StreamEncryptionKey,
        StreamKeyOrigin, TopicRuntimeOptions, WrappedStreamKey, derived_defaults,
        project_shadow_topic, topic_option_keys,
    };
    use std::str::FromStr;
    use std::time::Duration;

    #[test]
    fn truncate_partition_request_round_trips() {
        let request = TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(7),
            topic_id: WireIdentifier::numeric(3),
            partition_id: 5,
            up_to_offset: 1234,
            expected_history: Some(42),
        };
        let bytes = request.to_bytes();
        let (decoded, consumed) = TruncatePartitionRequest::decode(&bytes).expect("decode");
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded.stream_id, request.stream_id);
        assert_eq!(decoded.topic_id, request.topic_id);
        assert_eq!(decoded.partition_id, request.partition_id);
        assert_eq!(decoded.up_to_offset, request.up_to_offset);
        assert_eq!(decoded.expected_history, request.expected_history);
        let unguarded = TruncatePartitionRequest {
            expected_history: None,
            ..request
        };
        let unguarded_bytes = unguarded.to_bytes();
        let (decoded, consumed) =
            TruncatePartitionRequest::decode(&unguarded_bytes).expect("unguarded decode");
        assert_eq!(consumed, unguarded_bytes.len());
        assert_eq!(decoded.expected_history, None);
        assert_eq!(bytes.len(), unguarded_bytes.len() + size_of::<u64>());
        for truncated_len in unguarded_bytes.len() + 1..bytes.len() {
            assert!(TruncatePartitionRequest::decode(&bytes[..truncated_len]).is_err());
        }
    }

    fn create_stream(inner: &mut StreamsInner, name: &str) {
        let request = CreateStreamRequest {
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        };
        let _ = StateHandler::apply(&request, inner, IggyTimestamp::now());
    }

    #[test]
    fn create_topic_stores_merged_options_and_typed_fields() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        // Client explicitly pins message_expiry; admission derives the rest.
        let explicit = TopicCreateOptions {
            message_expiry: Some(IggyExpiry::from(5_000_000u64)),
            partitions_count: Some(1),
            ..TopicCreateOptions::default()
        };
        let derived = TopicCreateOptions {
            max_topic_size: Some(MaxTopicSize::from(10_000_000_000u64)),
            compression_algorithm: Some(CompressionAlgorithm::None),
            ..TopicCreateOptions::default()
        };
        let request = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("t").unwrap(),
                options: explicit
                    .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
                    .unwrap(),
            },
            derived_options: derived.to_wire().unwrap(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::from(1));
        assert_eq!(reply.code, 0, "create must succeed");

        let stream = inner.items.get(0).unwrap();
        let (_, topic) = stream.topics.iter().next().unwrap();
        assert_eq!(
            topic.resolved.message_expiry,
            IggyExpiry::from(5_000_000u64)
        );
        assert_eq!(
            topic.resolved.max_topic_size,
            MaxTopicSize::from(10_000_000_000u64)
        );
        assert_eq!(
            topic.resolved.compression_algorithm,
            CompressionAlgorithm::None
        );

        // partitions_count is create-consumed, never persisted.
        assert_eq!(topic.options.len(), 5);
        let expiry_key = HeaderKey::from_str(topic_option_keys::MESSAGE_EXPIRY).unwrap();
        let expiry = topic.options.get(&expiry_key).unwrap();
        assert!(expiry.explicit, "client-sent key keeps its provenance");
        assert_eq!(expiry.value.kind(), HeaderKind::Uint64);
        for policy in [
            topic_option_keys::DURABILITY,
            topic_option_keys::CONSUMER_OFFSET_DURABILITY,
        ] {
            let key = HeaderKey::from_str(policy).unwrap();
            let option = topic.options.get(&key).unwrap();
            assert!(
                !option.explicit,
                "unsupplied durability comes from admission defaults"
            );
            assert_eq!(option.value.kind(), HeaderKind::String);
            assert_eq!(option.value.as_str().unwrap(), "replicated");
        }
        let size_key = HeaderKey::from_str(topic_option_keys::MAX_TOPIC_SIZE).unwrap();
        assert!(
            !topic.options.get(&size_key).unwrap().explicit,
            "derived key is marked derived"
        );
    }

    #[test]
    fn given_committed_assignments_when_replaying_should_preserve_each_initial_view_and_create_op()
    {
        const TOPIC_OP: u64 = 5;
        const PARTITIONS_OP: u64 = 6;
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let create_topic = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 2,
                name: WireName::new("t").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    partition_id: 0,
                    consensus_group_id: 1,
                    initial_view: 7,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    partition_id: 1,
                    consensus_group_id: 2,
                    initial_view: 8,
                    members: Vec::new(),
                },
            ],
        };
        let create_topic =
            CreateTopicWithAssignmentsRequest::decode_from(&create_topic.to_bytes()).unwrap();
        inner.apply_context.metadata_op = TOPIC_OP;
        let reply = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::from(1));
        assert_eq!(reply.code, 0, "create topic must succeed");

        let create_partitions = CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            partitions: vec![
                CreatedPartitionAssignment {
                    partition_id: 0,
                    consensus_group_id: 3,
                    initial_view: 9,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    partition_id: 1,
                    consensus_group_id: 4,
                    initial_view: 10,
                    members: Vec::new(),
                },
            ],
        };
        let committed_body = create_partitions.to_bytes();
        let streams: Streams = inner.into();
        let mut snapshot = MetadataSnapshot::new(1);
        snapshot.streams = Some(streams.to_snapshot());
        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let mut restored =
            StreamsInner::inner_from_snapshot(decoded.streams.unwrap(), Arc::default());

        let replayed =
            CreatePartitionsWithAssignmentsRequest::decode_from(&committed_body).unwrap();
        restored.apply_context.metadata_op = PARTITIONS_OP;
        let reply = StateHandler::apply(&replayed, &mut restored, IggyTimestamp::from(2));
        assert_eq!(reply.code, 0, "create partitions must succeed");

        let restored: Streams = restored.into();
        let restored = Streams::from_snapshot(restored.to_snapshot()).unwrap();
        let assignments = restored.read(|inner| {
            let topic = inner.items.get(0).unwrap().topics.get(0).unwrap();
            topic
                .partitions
                .iter()
                .map(|partition| {
                    (
                        partition.id,
                        partition.consensus_group_id,
                        partition.created_view,
                        partition.created_op,
                    )
                })
                .collect::<Vec<_>>()
        });
        assert_eq!(
            assignments,
            [
                (0, 1, 7, TOPIC_OP),
                (1, 2, 8, TOPIC_OP),
                (2, 3, 9, PARTITIONS_OP),
                (3, 4, 10, PARTITIONS_OP)
            ]
        );
    }

    /// A client may send the literal 0 that means "resolve the default". The
    /// merge lets that explicit entry win over the derived one, so the map has
    /// to be rewritten from the resolved value: otherwise the persisted map
    /// reports 0 while the typed field reports the resolved default, and the
    /// single `GetTopic` response contradicts itself.
    #[test]
    fn create_topic_replaces_a_client_sent_sentinel_with_the_resolved_default() {
        use iggy_common::{HeaderKey, TopicCreateOptions, topic_option_keys};
        use std::str::FromStr;

        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let explicit = TopicCreateOptions {
            max_topic_size: Some(MaxTopicSize::from(0u64)),
            ..TopicCreateOptions::default()
        };
        let derived = TopicCreateOptions {
            max_topic_size: Some(MaxTopicSize::from(10_000_000_000u64)),
            ..TopicCreateOptions::default()
        };
        // `to_wire` normalizes the sentinel away, so the block is hand-built to
        // carry the literal 0 the CLI's `--set max_topic_size=server_default`
        // puts on the wire through the raw map.
        let mut sentinel = bytes::BytesMut::new();
        iggy_binary_protocol::primitives::user_headers::encode_user_headers(
            &[(
                2,
                topic_option_keys::MAX_TOPIC_SIZE.as_bytes(),
                12,
                &0u64.to_le_bytes(),
            )],
            &mut sentinel,
        );
        let request = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("t").unwrap(),
                options: WireOptions::from_bytes(sentinel.freeze()).unwrap(),
            },
            derived_options: derived.to_wire().unwrap(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        assert!(explicit.max_topic_size.is_some(), "sentinel was sent");

        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::from(1));
        assert_eq!(reply.code, 0, "create must succeed");

        let stream = inner.items.get(0).unwrap();
        let (_, topic) = stream.topics.iter().next().unwrap();
        assert_eq!(
            topic.resolved.max_topic_size,
            MaxTopicSize::from(10_000_000_000u64)
        );
        let size_key = HeaderKey::from_str(topic_option_keys::MAX_TOPIC_SIZE).unwrap();
        let stored = topic.options.get(&size_key).unwrap();
        assert_eq!(
            stored.value.as_bytes(),
            &10_000_000_000u64.to_le_bytes(),
            "the map must carry the resolved value, not the sentinel"
        );
    }

    const OLD_CONFIG_KEY: &str = "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=";
    const NEW_CONFIG_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";
    const THIRD_CONFIG_KEY: &str = "ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8=";

    fn key_context(key: &str, previous: &[&str]) -> ServerKeyContext {
        let previous: Vec<String> = previous.iter().map(|key| (*key).to_owned()).collect();
        ServerKeyContext::from_config(key, &previous, true).unwrap()
    }

    fn envelope(context: &ServerKeyContext, seed: u8, origin: StreamKeyOrigin) -> WrappedStreamKey {
        context
            .wrap(
                &StreamEncryptionKey::try_from([seed; 32].as_slice()).unwrap(),
                origin,
            )
            .unwrap()
    }

    fn create_encrypted_stream(inner: &mut StreamsInner, name: &str, set: &WrapSet, op: u64) {
        let mut options = ResourceOptions::new();
        options.insert(
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::explicit(HeaderValue::try_from(set.as_ref()).unwrap()),
        );
        inner.apply_context.metadata_op = op;
        let request = CreateStreamRequest {
            name: WireName::new(name).unwrap(),
            options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
        };
        assert_eq!(
            StateHandler::apply(&request, inner, IggyTimestamp::now()).code,
            0
        );
    }

    fn rewrap_entry(
        stream_id: u32,
        created_op: u64,
        stored: &WrapSet,
        set: &[u8],
    ) -> RewrapStreamKeyEntry {
        RewrapStreamKeyEntry {
            stream_id,
            created_op,
            key_fingerprint: stored.key_fingerprint_bytes().try_into().unwrap(),
            wrap_set: Bytes::copy_from_slice(set),
        }
    }

    fn replaced_count(reply: &ApplyReply) -> u32 {
        u32::from_le_bytes(reply.body.as_ref().try_into().unwrap())
    }

    #[test]
    fn given_stale_rewrap_entry_for_recreated_stream_when_applying_should_skip_it() {
        let old = key_context(OLD_CONFIG_KEY, &[]);
        let rotated = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
        let mut inner = StreamsInner::new();
        let first = WrapSet::from(envelope(&old, 1, StreamKeyOrigin::Server));
        create_encrypted_stream(&mut inner, "orders", &first, 5);
        let delete = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        };
        assert_eq!(
            crate::stm::lifecycle::apply_with_lifecycle_completion(
                &delete,
                &mut inner,
                IggyTimestamp::now()
            )
            .code,
            0
        );
        let second = WrapSet::from(envelope(&old, 2, StreamKeyOrigin::Server));
        create_encrypted_stream(&mut inner, "orders", &second, 9);
        let stale = rotated.target_set(&first).unwrap().unwrap();
        let fresh = rotated.target_set(&second).unwrap().unwrap();

        for skipped in [
            rewrap_entry(0, 5, &first, stale.as_ref()),
            rewrap_entry(0, 9, &first, fresh.as_ref()),
            rewrap_entry(7, 9, &second, fresh.as_ref()),
        ] {
            let reply = StateHandler::apply(
                &RewrapStreamKeysRequest {
                    entries: vec![skipped],
                },
                &mut inner,
                IggyTimestamp::now(),
            );
            assert_eq!(replaced_count(&reply), 0);
            assert_eq!(
                stream_wrap_set(&inner.items[0].options).unwrap(),
                Some(second.clone())
            );
        }

        let reply = StateHandler::apply(
            &RewrapStreamKeysRequest {
                entries: vec![rewrap_entry(0, 9, &second, fresh.as_ref())],
            },
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(replaced_count(&reply), 1);
        assert_eq!(
            stream_wrap_set(&inner.items[0].options).unwrap(),
            Some(fresh)
        );
    }

    #[test]
    fn given_rewrap_entry_of_earlier_incarnation_with_same_key_when_applying_should_skip_it() {
        let old = key_context(OLD_CONFIG_KEY, &[]);
        let rotated = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
        let mut inner = StreamsInner::new();
        let first = WrapSet::from(envelope(&old, 1, StreamKeyOrigin::Client));
        create_encrypted_stream(&mut inner, "orders", &first, 5);
        let delete = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        };
        assert_eq!(
            crate::stm::lifecycle::apply_with_lifecycle_completion(
                &delete,
                &mut inner,
                IggyTimestamp::now()
            )
            .code,
            0
        );
        let second = WrapSet::from(envelope(&old, 1, StreamKeyOrigin::Client));
        create_encrypted_stream(&mut inner, "orders", &second, 9);
        let stale = rotated
            .target_set(&first)
            .expect("rewrap target builds")
            .expect("first set lacks the new KEK");

        let reply = StateHandler::apply(
            &RewrapStreamKeysRequest {
                entries: vec![rewrap_entry(0, 5, &first, stale.as_ref())],
            },
            &mut inner,
            IggyTimestamp::now(),
        );

        assert_eq!(replaced_count(&reply), 0);
        assert_eq!(
            stream_wrap_set(&inner.items[0].options).expect("stored set decodes"),
            Some(second)
        );
    }

    #[test]
    fn given_rewrap_entry_of_another_key_when_applying_should_skip_it() {
        let old = key_context(OLD_CONFIG_KEY, &[]);
        let rotated = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
        let mut inner = StreamsInner::new();
        let stored = WrapSet::from(envelope(&old, 3, StreamKeyOrigin::Server));
        create_encrypted_stream(&mut inner, "payments", &stored, 4);
        let before = inner.items[0].options.clone();
        let other = WrapSet::from(envelope(&old, 9, StreamKeyOrigin::Server));
        let other_rewrapped = rotated
            .target_set(&other)
            .expect("rewrap target builds")
            .expect("other set lacks the new KEK");

        let reply = StateHandler::apply(
            &RewrapStreamKeysRequest {
                entries: vec![rewrap_entry(0, 4, &other, other_rewrapped.as_ref())],
            },
            &mut inner,
            IggyTimestamp::now(),
        );

        assert_eq!(replaced_count(&reply), 0);
        assert_eq!(inner.items[0].options, before);
    }

    #[test]
    fn given_malformed_rewrap_set_when_applying_should_skip_without_mutation() {
        let old = key_context(OLD_CONFIG_KEY, &[]);
        let new = key_context(NEW_CONFIG_KEY, &[]);
        let third = key_context(THIRD_CONFIG_KEY, &[]);
        let mut inner = StreamsInner::new();
        let stored = WrapSet::from(envelope(&old, 3, StreamKeyOrigin::Client));
        create_encrypted_stream(&mut inner, "payments", &stored, 4);
        let before = inner.items[0].options.clone();
        let same_key = |context: &ServerKeyContext| envelope(context, 3, StreamKeyOrigin::Client);
        let mut sorted = vec![same_key(&old), same_key(&new), same_key(&third)];
        sorted.sort_by_key(WrappedStreamKey::kek_fingerprint);
        let concat = |envelopes: &[WrappedStreamKey]| -> Vec<u8> {
            envelopes
                .iter()
                .flat_map(|envelope| envelope.as_ref().to_vec())
                .collect()
        };
        let mut reversed = sorted[..2].to_vec();
        reversed.reverse();
        let malformed = [
            Vec::new(),
            concat(&reversed),
            concat(&[same_key(&old), same_key(&old)]),
            concat(&[same_key(&old), envelope(&new, 9, StreamKeyOrigin::Client)]),
            concat(&[same_key(&old), envelope(&new, 3, StreamKeyOrigin::Server)]),
            concat(
                &[
                    sorted.clone(),
                    vec![envelope(&new, 3, StreamKeyOrigin::Client)],
                ]
                .concat(),
            ),
        ];
        for set in malformed {
            let reply = StateHandler::apply(
                &RewrapStreamKeysRequest {
                    entries: vec![rewrap_entry(0, 4, &stored, &set)],
                },
                &mut inner,
                IggyTimestamp::now(),
            );
            assert_eq!(replaced_count(&reply), 0, "{} bytes", set.len());
            assert_eq!(inner.items[0].options, before);
        }
    }

    #[test]
    fn given_well_formed_set_of_other_key_or_origin_when_rewrapping_should_skip_it() {
        let old = key_context(OLD_CONFIG_KEY, &[]);
        let new = key_context(NEW_CONFIG_KEY, &[]);
        let mut inner = StreamsInner::new();
        let stored = WrapSet::from(envelope(&old, 3, StreamKeyOrigin::Client));
        create_encrypted_stream(&mut inner, "payments", &stored, 4);
        let before = inner.items[0].options.clone();
        let other_key = WrapSet::from(envelope(&new, 9, StreamKeyOrigin::Client));
        let relabeled = WrapSet::from(envelope(&new, 3, StreamKeyOrigin::Server));
        let rewrapped = WrapSet::from(envelope(&new, 3, StreamKeyOrigin::Client));

        let mut replaced = Vec::new();
        for set in [&other_key, &relabeled] {
            let reply = StateHandler::apply(
                &RewrapStreamKeysRequest {
                    entries: vec![rewrap_entry(0, 4, &stored, set.as_ref())],
                },
                &mut inner,
                IggyTimestamp::now(),
            );
            replaced.push(replaced_count(&reply));
            assert_eq!(inner.items[0].options, before);
        }
        let reply = StateHandler::apply(
            &RewrapStreamKeysRequest {
                entries: vec![rewrap_entry(0, 4, &stored, rewrapped.as_ref())],
            },
            &mut inner,
            IggyTimestamp::now(),
        );
        replaced.push(replaced_count(&reply));
        assert_eq!(replaced, [0, 0, 1]);
        assert_eq!(
            stream_wrap_set(&inner.items[0].options).unwrap(),
            Some(rewrapped)
        );
    }

    #[test]
    fn given_plaintext_stream_key_when_applying_create_should_refuse_without_storing() {
        let mut options = ResourceOptions::new();
        options.insert(
            HeaderKey::from(OptionKey::EncryptionKey),
            OptionValue::explicit(HeaderValue::try_from([7u8; 32].as_slice()).unwrap()),
        );
        let request = CreateStreamRequest {
            name: WireName::new("secrets").unwrap(),
            options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
        };
        let mut inner = StreamsInner::new();

        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());

        assert_eq!(
            reply.code,
            u32::from(CreateStreamResult::InvalidOptionValue)
        );
        assert!(inner.items.is_empty());
        assert!(inner.index.is_empty());
    }

    #[test]
    fn given_topic_with_retention_when_restoring_snapshot_should_rebuild_resolved_view() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let message_expiry = IggyExpiry::from(5_000_000u64);
        let max_topic_size = MaxTopicSize::from(10_000_000_000u64);
        let segment_size = IggyByteSize::from(64 * 1024 * 1024);
        let create = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("topic").unwrap(),
                options: TopicCreateOptions {
                    message_expiry: Some(message_expiry),
                    ..TopicCreateOptions::default()
                }
                .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
                .unwrap(),
            },
            derived_options: TopicCreateOptions {
                max_topic_size: Some(max_topic_size),
                segment_size: Some(segment_size),
                ..TopicCreateOptions::default()
            }
            .to_wire()
            .unwrap(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&create, &mut inner, IggyTimestamp::from(1)).code,
            0
        );
        let streams: Streams = inner.into();
        let mut snapshot = MetadataSnapshot::new(1);
        snapshot.streams = Some(streams.to_snapshot());
        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();

        let restored = Streams::from_snapshot(decoded.streams.unwrap()).unwrap();

        assert_eq!(
            restored.topic_retention_config(0, 0).unwrap(),
            (message_expiry, max_topic_size, 1, Some(segment_size))
        );
        assert_eq!(
            restored.topic_segment_size(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0)),
            Some(segment_size)
        );
    }

    #[test]
    fn given_stored_critical_marker_when_patch_declares_more_keys_should_store_the_bounded_union() {
        let marker_key = HeaderKey::from(OptionKey::CriticalKeys);
        let marker = |text: &str| OptionValue::explicit(HeaderValue::try_from(text).unwrap());
        let update = |names: &str| {
            let mut explicit = ResourceOptions::new();
            explicit.insert(marker_key.clone(), marker(names));
            UpdateStreamResolvedRequest {
                stream_id: WireIdentifier::numeric(0),
                name: None,
                explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
                    .unwrap(),
                derived_options: WireOptions::empty(),
            }
        };
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        inner
            .items
            .make_mut(0)
            .unwrap()
            .options
            .insert(marker_key.clone(), marker("encryption_key_wrapped"));

        let reply = StateHandler::apply(&update("a_future_key"), &mut inner, IggyTimestamp::now());
        assert_eq!(reply.code, 0);
        let merged = marker("a_future_key,encryption_key_wrapped");
        assert_eq!(inner.items[0].options.get(&marker_key), Some(&merged));

        let reply =
            StateHandler::apply(&update(&"z".repeat(230)), &mut inner, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(UpdateStreamResult::OptionsBlockTooLarge)
        );
        assert_eq!(inner.items[0].options.get(&marker_key), Some(&merged));
    }

    #[test]
    fn given_internal_or_unservable_topic_options_when_creating_should_not_echo_them() {
        let marker_key = HeaderKey::from(OptionKey::CriticalKeys);
        let wrapped_key = HeaderKey::from(OptionKey::EncryptionKeyWrapped);
        let future_key = HeaderKey::try_from("a_future_key").unwrap();
        let marker = |text: &str| OptionValue::explicit(HeaderValue::try_from(text).unwrap());
        let set = WrapSet::from(envelope(
            &key_context(OLD_CONFIG_KEY, &[]),
            1,
            StreamKeyOrigin::Server,
        ));
        let mut servable = ResourceOptions::new();
        servable.insert(marker_key.clone(), marker("encryption_key_wrapped"));
        servable.insert(
            wrapped_key.clone(),
            OptionValue::explicit(HeaderValue::try_from(set.as_ref()).unwrap()),
        );
        let mut unservable = ResourceOptions::new();
        unservable.insert(marker_key.clone(), marker("a_future_key"));
        unservable.insert(
            future_key.clone(),
            OptionValue::explicit(HeaderValue::from(7u64)),
        );

        for stored in [servable, unservable] {
            let mut inner = StreamsInner::new();
            create_stream(&mut inner, "stream");
            let create = CreateTopicWithAssignmentsRequest {
                request: make_topic_request(0, 1, "topic"),
                derived_options: resource_options_to_wire(&stored, OptionsProvenance::All).unwrap(),
                partitions: vec![CreatedPartitionAssignment {
                    partition_id: 0,
                    consensus_group_id: 1,
                    initial_view: 0,
                    members: Vec::new(),
                }],
            };

            let apply = StateHandler::apply(&create, &mut inner, IggyTimestamp::now());

            assert_eq!(apply.code, 0);
            assert!(inner.items[0].topics[0].options.contains_key(&marker_key));
            let (reply, _) = GetTopicResponse::decode(&apply.body).unwrap();
            let echoed: Vec<HeaderKey> = resource_options_from_wire(&reply.topic.options, true)
                .unwrap()
                .into_keys()
                .chain(
                    resource_options_from_wire(&reply.topic.derived_options, false)
                        .unwrap()
                        .into_keys(),
                )
                .collect();
            for hidden in [&marker_key, &wrapped_key, &future_key] {
                assert!(!echoed.contains(hidden), "{echoed:?}");
            }
        }
    }

    #[test]
    fn given_unknown_critical_key_when_applying_create_stream_should_store_it_without_echoing_options()
     {
        let mut options = ResourceOptions::new();
        options.insert(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(HeaderValue::try_from("a_future_key").unwrap()),
        );
        options.insert(
            HeaderKey::try_from("a_future_key").unwrap(),
            OptionValue::explicit(HeaderValue::from(7u64)),
        );
        let request = CreateStreamRequest {
            name: WireName::new("future").unwrap(),
            options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
        };
        let mut inner = StreamsInner::new();

        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());

        assert_eq!(reply.code, 0);
        assert_eq!(inner.items[0].options, options);
        let (response, _) = GetStreamResponse::decode(&reply.body).unwrap();
        assert_eq!(
            (response.stream.options, response.stream.derived_options),
            (WireOptions::empty(), WireOptions::empty())
        );
    }

    #[test]
    fn given_reused_stream_id_when_creating_should_have_distinct_created_op() {
        let mut inner = StreamsInner::new();
        let timestamp = IggyTimestamp::from(1);
        let create = CreateStreamRequest {
            name: WireName::new("orders").unwrap(),
            options: WireOptions::empty(),
        };
        inner.apply_context.metadata_op = 5;
        assert_eq!(StateHandler::apply(&create, &mut inner, timestamp).code, 0);
        let first = inner.items[0].created_op;

        inner.apply_context.metadata_op = 6;
        let delete = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        };
        assert_eq!(
            crate::stm::lifecycle::apply_with_lifecycle_completion(&delete, &mut inner, timestamp)
                .code,
            0
        );
        assert!(inner.items.get(0).is_none());

        inner.apply_context.metadata_op = 7;
        assert_eq!(StateHandler::apply(&create, &mut inner, timestamp).code, 0);
        let recreated = &inner.items[0];
        assert_eq!(recreated.created_at, timestamp);
        assert_eq!((first, recreated.created_op), (5, 7));
    }

    #[test]
    fn given_partitions_of_two_creates_when_listing_those_of_one_op_should_keep_what_the_node_stores()
     {
        const TOPIC_OP: u64 = 5;
        const UNUSED_OP: u64 = 7;
        const GROW_OP: u64 = 9;
        let streams = Streams::default();
        let timestamp = IggyTimestamp::from(1);
        let stream = WireIdentifier::String(WireName::new("orders").unwrap());
        let topic = WireIdentifier::String(WireName::new("events").unwrap());
        let at = |metadata_op| ApplyContext {
            metadata_op,
            ..ApplyContext::default()
        };
        let assignment =
            |partition_id, consensus_group_id, members: [u8; 2]| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id,
                members: members.to_vec(),
            };
        let commands = [
            StreamsCommand::CreateStream(
                CreateStreamRequest {
                    name: WireName::new("orders").unwrap(),
                    options: WireOptions::empty(),
                },
                timestamp,
                at(1),
            ),
            StreamsCommand::CreateTopicWithAssignments(
                CreateTopicWithAssignmentsRequest {
                    request: CreateTopicRequest {
                        stream_id: stream.clone(),
                        partitions_count: 2,
                        name: WireName::new("events").unwrap(),
                        options: TopicCreateOptions {
                            replication_factor: Some(2),
                            ..Default::default()
                        }
                        .to_wire()
                        .unwrap(),
                    },
                    derived_options: WireOptions::empty(),
                    partitions: vec![assignment(0, 1, [0, 1]), assignment(1, 2, [1, 2])],
                },
                timestamp,
                at(TOPIC_OP),
            ),
            // Partition ids of this command count from the highest id of the topic.
            StreamsCommand::CreatePartitionsWithAssignments(
                CreatePartitionsWithAssignmentsRequest {
                    request: CreatePartitionsRequest {
                        stream_id: stream.clone(),
                        topic_id: topic.clone(),
                        partitions_count: 1,
                    },
                    partitions: vec![assignment(0, 3, [0, 2])],
                },
                timestamp,
                at(GROW_OP),
            ),
        ];
        for command in commands {
            streams.inner.try_apply(command).unwrap();
        }
        let created = |op, node| streams.partitions_created_at(&stream, &topic, op, node);
        let partition = |id| IggyNamespace::new(0, 0, id);

        assert_eq!(created(TOPIC_OP, 0), [partition(0)]);
        assert_eq!(created(TOPIC_OP, 2), [partition(1)]);
        assert_eq!(created(GROW_OP, 0), [partition(2)]);
        assert_eq!(created(GROW_OP, 1), []);
        assert_eq!(created(UNUSED_OP, 0), []);
        let missing = WireIdentifier::String(WireName::new("missing").unwrap());
        assert_eq!(
            streams.partitions_created_at(&stream, &missing, TOPIC_OP, 0),
            []
        );
    }

    /// The SDK partitions keyed sends with the same `XxHash32` (seed 0) modulo
    /// the partition count, so these key mappings must never change.
    #[test]
    fn given_three_partitions_when_routing_sends_should_rotate_balanced_and_hash_keyed_ones() {
        let streams = Streams::default();
        let timestamp = IggyTimestamp::from(1);
        let stream = WireIdentifier::String(WireName::new("orders").unwrap());
        let topic = WireIdentifier::String(WireName::new("events").unwrap());
        let assignment = |partition_id| CreatedPartitionAssignment {
            initial_view: 0,
            partition_id,
            consensus_group_id: u64::from(partition_id) + 1,
            members: vec![0, 1],
        };
        let commands = [
            StreamsCommand::CreateStream(
                CreateStreamRequest {
                    name: WireName::new("orders").unwrap(),
                    options: WireOptions::empty(),
                },
                timestamp,
                ApplyContext::default(),
            ),
            StreamsCommand::CreateTopicWithAssignments(
                CreateTopicWithAssignmentsRequest {
                    request: CreateTopicRequest {
                        stream_id: stream.clone(),
                        partitions_count: 3,
                        name: WireName::new("events").unwrap(),
                        options: TopicCreateOptions {
                            replication_factor: Some(2),
                            ..Default::default()
                        }
                        .to_wire()
                        .unwrap(),
                    },
                    derived_options: WireOptions::empty(),
                    partitions: (0..3).map(assignment).collect(),
                },
                timestamp,
                ApplyContext::default(),
            ),
        ];
        for command in commands {
            streams.inner.try_apply(command).unwrap();
        }

        let balanced: Vec<_> = (0..4)
            .map(|_| streams.next_balanced_partition(&stream, &topic))
            .collect();
        assert_eq!(balanced, [Some(0), Some(1), Some(2), Some(0)]);
        for (key, partition) in [(&b"order-1"[..], 2), (b"order-2", 0), (b"order-4", 1)] {
            assert_eq!(
                streams.partition_by_messages_key(&stream, &topic, key),
                Some(partition),
                "key {key:?}"
            );
        }
    }

    #[test]
    fn given_rename_only_patch_when_applying_should_preserve_options_and_provenance() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let message_expiry = IggyExpiry::from(5_000_000u64);
        let max_topic_size = MaxTopicSize::from(10_000_000_000u64);
        let create = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("topic").unwrap(),
                options: TopicCreateOptions {
                    message_expiry: Some(message_expiry),
                    ..TopicCreateOptions::default()
                }
                .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
                .unwrap(),
            },
            derived_options: TopicCreateOptions {
                max_topic_size: Some(max_topic_size),
                ..TopicCreateOptions::default()
            }
            .to_wire()
            .unwrap(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: 0,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&create, &mut inner, IggyTimestamp::from(1)).code,
            0
        );
        let original_options = inner.items[0].topics[0].options.clone();

        let update = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: Some(WireName::new("renamed").unwrap()),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        };
        assert_eq!(
            StateHandler::apply(&update, &mut inner, IggyTimestamp::from(2)).code,
            0
        );
        let topic = &inner.items[0].topics[0];
        assert_eq!(topic.name.as_ref(), "renamed");
        assert_eq!(topic.resolved.message_expiry, message_expiry);
        assert_eq!(topic.resolved.max_topic_size, max_topic_size);
        assert_eq!(topic.options, original_options);
    }

    #[test]
    fn given_topic_patch_without_name_when_applying_should_preserve_name_and_other_keys() {
        let mut inner = streams_with_resize_policy(Some(PartitionResizePolicy::Mutable));
        let before = inner.items[0].topics[0].options.clone();
        let expiry = IggyExpiry::from(9_000_000u64);
        let mut explicit = ResourceOptions::new();
        explicit.insert(
            HeaderKey::from(OptionKey::MessageExpiry),
            OptionValue::explicit(expiry.encode().unwrap()),
        );
        let update = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        };
        assert_eq!(
            StateHandler::apply(&update, &mut inner, IggyTimestamp::now()).code,
            0
        );
        let topic = &inner.items[0].topics[0];
        assert_eq!(topic.name.as_ref(), "topic");
        assert_eq!(topic.resolved.message_expiry, expiry);
        let mut expected = before;
        expected.extend(explicit);
        assert_eq!(topic.options, expected);
    }

    /// Apply the create of a one-partition topic in `stream_id` with the
    /// `explicit` options, and the defaults the primary derives from them.
    fn apply_create_topic(
        inner: &mut StreamsInner,
        stream_id: u32,
        name: &str,
        explicit: &TopicCreateOptions,
        consensus_group_id: u64,
    ) -> ApplyReply {
        apply_create_topic_block(
            inner,
            stream_id,
            name,
            &explicit.to_option_map().unwrap(),
            consensus_group_id,
        )
    }

    /// [`apply_create_topic`] with the explicit block as a client sent it,
    /// which can leave out keys that `TopicCreateOptions` always sends.
    fn apply_create_topic_block(
        inner: &mut StreamsInner,
        stream_id: u32,
        name: &str,
        explicit: &ResourceOptions,
        consensus_group_id: u64,
    ) -> ApplyReply {
        let derived = derived_defaults(OptionsScope::Topic, explicit).unwrap();
        let request = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                partitions_count: 1,
                name: WireName::new(name).unwrap(),
                options: resource_options_to_wire(explicit, OptionsProvenance::All).unwrap(),
            },
            derived_options: resource_options_to_wire(&derived, OptionsProvenance::All).unwrap(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id,
                members: Vec::new(),
            }],
        };
        StateHandler::apply(&request, inner, IggyTimestamp::now())
    }

    fn geo_topic() -> TopicCreateOptions {
        TopicCreateOptions {
            topic_type: Some(TopicType::Geo),
            ..TopicCreateOptions::default()
        }
    }

    /// The explicit block of `options` without the durability keys, as a
    /// client that names neither sends it.
    fn without_durability(options: &TopicCreateOptions) -> ResourceOptions {
        let mut block = options.to_option_map().unwrap();
        block.remove(&HeaderKey::from(OptionKey::Durability));
        block.remove(&HeaderKey::from(OptionKey::ConsumerOffsetDurability));
        block
    }

    /// The durability `topic_id` in stream 0 runs with and its stored entry,
    /// for its messages and for its consumer offsets.
    fn stored_durability(inner: &StreamsInner, topic_id: usize) -> [(Durability, OptionValue); 2] {
        let topic = &inner.items[0].topics[topic_id];
        let runtime = topic.resolved.runtime;
        let stored = |key: OptionKey| {
            topic
                .options
                .get(&HeaderKey::from(key))
                .expect("a create stores both durabilities")
                .clone()
        };
        [
            (runtime.durability, stored(OptionKey::Durability)),
            (
                runtime.consumer_offset_durability,
                stored(OptionKey::ConsumerOffsetDurability),
            ),
        ]
    }

    /// What [`stored_durability`] returns for a topic that runs with
    /// `durability` for its messages and its consumer offsets.
    fn stored_entries(durability: Durability) -> [(Durability, OptionValue); 2] {
        let entry = OptionValue::derived(durability.encode().unwrap());
        [(durability, entry.clone()), (durability, entry)]
    }

    /// The durability that the partitions of `topic` run with, and the one
    /// that a read of it reports, for its messages and its consumer offsets.
    pub fn running_and_reported_durability(topic: &Topic) -> ([Durability; 2], [Durability; 2]) {
        let running = TopicRuntimeOptions::from_resource_options(&topic.options);
        let mut public = public_options(OptionsScope::Topic, &topic.options).unwrap();
        if let Some(shadow) = topic.shadow {
            project_shadow_topic(&mut public, shadow.geo_mode).unwrap();
        }
        let reported = TopicCreateOptions::from_resource_options(&public);
        (
            [running.durability, running.consumer_offset_durability],
            [reported.durability, reported.consumer_offset_durability],
        )
    }

    /// The options that a build which let a geo topic name its durability
    /// stored for the topic: `replicated`, explicit, for both keys.
    pub fn store_replicated_durability(options: &mut ResourceOptions) {
        for key in Durability::KEYS {
            options.insert(
                HeaderKey::from(key),
                OptionValue::explicit(Durability::Replicated.encode().unwrap()),
            );
        }
    }

    #[test]
    fn given_no_durability_when_applying_a_topic_create_should_store_the_derived_value() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let geo = without_durability(&geo_topic());
        let normal = without_durability(&TopicCreateOptions::default());

        assert_eq!(
            apply_create_topic_block(&mut inner, 0, "geo", &geo, 1).code,
            0
        );
        assert_eq!(
            apply_create_topic_block(&mut inner, 0, "normal", &normal, 2).code,
            0
        );

        assert_eq!(
            stored_durability(&inner, 0),
            stored_entries(Durability::Persisted)
        );
        assert_eq!(
            stored_durability(&inner, 1),
            stored_entries(Durability::Replicated)
        );
    }

    /// A create that a primary committed before the topic's mode fixed the
    /// durability names it explicitly, and a snapshot taken then stores it.
    #[test]
    fn given_a_geo_topic_stored_with_replicated_offsets_when_replayed_or_restored_should_run_and_report_persisted()
     {
        let persisted = [Durability::Persisted; 2];
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        for (topic_id, consensus_group_id, durability) in [
            (0, 1, Durability::Replicated),
            (1, 2, Durability::Persisted),
        ] {
            let explicit = TopicCreateOptions {
                durability,
                consumer_offset_durability: durability,
                ..geo_topic()
            };
            let name = format!("geo-{durability}");
            assert_eq!(
                apply_create_topic(&mut inner, 0, &name, &explicit, consensus_group_id).code,
                0
            );
            assert_eq!(
                stored_durability(&inner, topic_id),
                stored_entries(Durability::Persisted),
                "replayed {durability}"
            );
            assert_eq!(
                running_and_reported_durability(&inner.items[0].topics[topic_id]),
                (persisted, persisted),
                "replayed {durability}"
            );
        }

        let mut snapshot = Streams::from(inner).to_snapshot();
        for (_, topic) in &mut snapshot.items[0].1.topics {
            store_replicated_durability(&mut topic.options);
        }
        let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());

        for topic_id in [0, 1] {
            assert_eq!(
                stored_durability(&restored, topic_id),
                stored_entries(Durability::Persisted),
                "restored topic {topic_id}"
            );
            assert_eq!(
                running_and_reported_durability(&restored.items[0].topics[topic_id]),
                (persisted, persisted),
                "restored topic {topic_id}"
            );
        }
    }

    #[test]
    fn given_a_geo_topic_without_durability_when_updating_it_should_keep_persisted() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        assert_eq!(
            apply_create_topic_block(&mut inner, 0, "geo", &without_durability(&geo_topic()), 1)
                .code,
            0
        );
        let explicit = |key: OptionKey, value: HeaderValue| {
            ResourceOptions::from([(HeaderKey::from(key), OptionValue::explicit(value))])
        };
        let apply = |inner: &mut StreamsInner, options: &ResourceOptions| {
            let update = UpdateTopicResolvedRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: None,
                explicit_options: resource_options_to_wire(options, OptionsProvenance::All)
                    .unwrap(),
                derived_options: WireOptions::empty(),
            };
            StateHandler::apply(&update, inner, IggyTimestamp::now()).code
        };
        let not_updatable = IggyError::OptionNotUpdatable(String::new()).as_code();
        let expiry = explicit(
            OptionKey::MessageExpiry,
            IggyExpiry::from(9_000_000u64).encode().unwrap(),
        );
        // A geo topic's durations are the only options an update can change.
        let grace = explicit(
            OptionKey::TombstoneGrace,
            HeaderValue::from(3_600_000_000u64),
        );

        assert_eq!(apply(&mut inner, &expiry), not_updatable);
        for key in Durability::KEYS {
            let replicated = explicit(key, Durability::Replicated.encode().unwrap());
            assert_eq!(apply(&mut inner, &replicated), not_updatable, "{key}");
        }
        assert_eq!(apply(&mut inner, &grace), 0);
        assert!(
            inner.items[0].topics[0]
                .resolved
                .geo_durations
                .tombstone_grace
                .is_some()
        );
        assert_eq!(
            stored_durability(&inner, 0),
            stored_entries(Durability::Persisted)
        );
    }

    #[test]
    fn given_an_encrypted_stream_when_applying_a_geo_topic_create_should_refuse_it_as_unavailable()
    {
        let context = key_context(OLD_CONFIG_KEY, &[]);
        let mut inner = StreamsInner::new();
        let set = WrapSet::from(envelope(&context, 1, StreamKeyOrigin::Server));
        create_encrypted_stream(&mut inner, "sealed", &set, 5);
        create_stream(&mut inner, "plain");
        let revision = inner.revision;

        assert_eq!(
            apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
            IggyError::FeatureUnavailable.as_code()
        );
        assert!(inner.items[0].topics.is_empty());
        assert_eq!(inner.revision, revision);

        let normal = TopicCreateOptions::default();
        assert_eq!(
            apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
            0
        );
        assert_eq!(
            apply_create_topic(&mut inner, 1, "geo", &geo_topic(), 3).code,
            0
        );
        let topic = &inner.items[1].topics[0];
        assert_eq!(topic.resolved.topic_type, TopicType::Geo);
        assert_eq!(
            topic.resolved.partition_resize_policy,
            PartitionResizePolicy::Fixed
        );
        assert!(topic.resolved.runtime.places_batches);
    }

    #[test]
    fn given_a_geo_topic_when_applying_a_patch_or_a_resize_should_refuse_it_and_keep_the_topic() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        assert_eq!(
            apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
            0
        );
        let normal = TopicCreateOptions::default();
        assert_eq!(
            apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
            0
        );
        let before = inner.items[0].topics[0].options.clone();
        let revision = inner.revision;
        let mut expiry = ResourceOptions::new();
        expiry.insert(
            HeaderKey::from(OptionKey::MessageExpiry),
            OptionValue::explicit(IggyExpiry::from(9_000_000u64).encode().unwrap()),
        );
        let patch = |topic_id: u32, name: Option<&str>, explicit: &ResourceOptions| {
            UpdateTopicResolvedRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(topic_id),
                name: name.map(|name| WireName::new(name).unwrap()),
                explicit_options: resource_options_to_wire(explicit, OptionsProvenance::All)
                    .unwrap(),
                derived_options: WireOptions::empty(),
            }
        };

        for refused in [
            patch(0, None, &expiry),
            patch(0, Some("renamed"), &ResourceOptions::new()),
        ] {
            assert_eq!(
                StateHandler::apply(&refused, &mut inner, IggyTimestamp::now()).code,
                IggyError::OptionNotUpdatable(String::new()).as_code()
            );
        }
        let resize = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 3,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            crate::stm::lifecycle::apply_with_lifecycle_completion(
                &resize,
                &mut inner,
                IggyTimestamp::now()
            )
            .code,
            IggyError::PartitionResizeDisabled.as_code()
        );
        let topic = &inner.items[0].topics[0];
        assert_eq!(topic.name.as_ref(), "geo");
        assert_eq!(topic.options, before);
        assert_eq!(topic.partitions.len(), 1);
        assert_eq!(inner.revision, revision);

        assert_eq!(
            StateHandler::apply(&patch(1, None, &expiry), &mut inner, IggyTimestamp::now()).code,
            0,
            "a normal topic takes the same patch"
        );
    }

    #[test]
    fn given_a_geo_topic_when_applying_a_patch_of_its_durations_alone_should_take_it() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        assert_eq!(
            apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
            0
        );
        let normal = TopicCreateOptions::default();
        assert_eq!(
            apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
            0
        );
        let options = |entries: &[(OptionKey, u64)], explicit: bool| -> WireOptions {
            let options: ResourceOptions = entries
                .iter()
                .map(|(key, value)| {
                    let value = HeaderValue::from(*value);
                    let option = if explicit {
                        OptionValue::explicit(value)
                    } else {
                        OptionValue::derived(value)
                    };
                    (HeaderKey::from(*key), option)
                })
                .collect();
            resource_options_to_wire(&options, OptionsProvenance::All).unwrap()
        };
        let patch = |topic_id: u32, explicit: WireOptions, derived: WireOptions| {
            UpdateTopicResolvedRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(topic_id),
                name: None,
                explicit_options: explicit,
                derived_options: derived,
            }
        };
        let durations = [
            (OptionKey::TombstoneGrace, 3_600_000_000),
            (OptionKey::FreshUploadInterval, 0),
        ];
        let apply = |inner: &mut StreamsInner, request: &UpdateTopicResolvedRequest| {
            StateHandler::apply(request, inner, IggyTimestamp::now()).code
        };

        let taken = patch(0, options(&durations, true), WireOptions::empty());
        assert_eq!(apply(&mut inner, &taken), 0);
        let resolved = inner.items[0].topics[0].resolved.geo_durations;
        assert_eq!(
            resolved.tombstone_grace,
            Some(iggy_common::IggyDuration::from(3_600_000_000u64))
        );
        assert_eq!(
            resolved.fresh_upload_interval,
            Some(iggy_common::IggyDuration::from(0u64))
        );

        let not_updatable = IggyError::OptionNotUpdatable(String::new()).as_code();
        let beside_another_key = patch(
            0,
            options(
                &[
                    (OptionKey::TombstoneGrace, 60_000_000),
                    (OptionKey::MessageExpiry, 9_000_000),
                ],
                true,
            ),
            WireOptions::empty(),
        );
        let with_a_reset = patch(
            0,
            options(&durations, true),
            options(&[(OptionKey::MessageExpiry, u64::MAX)], false),
        );
        for refused in [beside_another_key, with_a_reset] {
            assert_eq!(apply(&mut inner, &refused), not_updatable);
        }
        assert_eq!(inner.items[0].topics[0].resolved.geo_durations, resolved);
        assert_eq!(
            apply(
                &mut inner,
                &patch(1, options(&durations, true), WireOptions::empty())
            ),
            IggyError::InvalidOptionValue(String::new()).as_code(),
            "a normal topic has no durations"
        );
    }

    #[test]
    fn given_a_patch_of_the_read_cache_when_applying_it_should_take_it_on_a_normal_and_a_geo_topic()
    {
        const MIB: u64 = 1 << 20;
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        assert_eq!(
            apply_create_topic(&mut inner, 0, "geo", &geo_topic(), 1).code,
            0
        );
        let normal = TopicCreateOptions::default();
        assert_eq!(
            apply_create_topic(&mut inner, 0, "normal", &normal, 2).code,
            0
        );
        let explicit = |entries: &[(OptionKey, u64)]| -> WireOptions {
            let options: ResourceOptions = entries
                .iter()
                .map(|(key, value)| {
                    (
                        HeaderKey::from(*key),
                        OptionValue::explicit(HeaderValue::from(*value)),
                    )
                })
                .collect();
            resource_options_to_wire(&options, OptionsProvenance::All).unwrap()
        };
        let patch = |topic_id: u32, entries: &[(OptionKey, u64)]| UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            name: None,
            explicit_options: explicit(entries),
            derived_options: WireOptions::empty(),
        };
        let apply = |inner: &mut StreamsInner, request: &UpdateTopicResolvedRequest| {
            StateHandler::apply(request, inner, IggyTimestamp::now()).code
        };
        let read_cache = [(OptionKey::ReadCacheSize, 0), (OptionKey::ReadAhead, MIB)];
        let expected = iggy_common::TopicReadCache {
            size: Some(iggy_common::IggyByteSize::from(0u64)),
            read_ahead: Some(iggy_common::IggyByteSize::from(MIB)),
        };

        for topic_id in [0, 1] {
            assert_eq!(apply(&mut inner, &patch(topic_id, &read_cache)), 0);
            assert_eq!(
                inner.items[0].topics[topic_id as usize].resolved.read_cache, expected,
                "topic {topic_id}"
            );
        }
        assert_eq!(
            apply(
                &mut inner,
                &patch(
                    0,
                    &[
                        (OptionKey::ReadCacheSize, 8 * MIB),
                        (OptionKey::TombstoneGrace, 60_000_000),
                    ]
                )
            ),
            0,
            "a geo topic takes its read cache beside its durations"
        );
        assert_eq!(
            inner.items[0].topics[0].resolved.read_cache.size,
            Some(iggy_common::IggyByteSize::from(8 * MIB))
        );
        assert_eq!(
            apply(
                &mut inner,
                &patch(
                    0,
                    &[
                        (OptionKey::ReadAhead, 0),
                        (OptionKey::MessageExpiry, 9_000_000),
                    ]
                )
            ),
            IggyError::OptionNotUpdatable(String::new()).as_code(),
            "nor beside any other key"
        );
        assert_eq!(
            inner.items[0].topics[0].resolved.read_cache.read_ahead,
            Some(iggy_common::IggyByteSize::from(MIB))
        );
    }

    /// Two patches that each meet the readahead rule against the stored pair
    /// break it together, in either order, so the one applied second is
    /// refused and the topic keeps what the first left.
    #[test]
    fn given_two_patches_that_each_fit_the_stored_read_cache_when_applying_both_should_refuse_the_second()
     {
        const MIB: u64 = 1 << 20;
        let bytes = |value: u64| Some(iggy_common::IggyByteSize::from(value));
        let read_cache = |size: u64, read_ahead: u64| iggy_common::TopicReadCache {
            size: bytes(size),
            read_ahead: bytes(read_ahead),
        };
        let patch = |topic_id: u32, (key, value): (OptionKey, u64)| UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            name: None,
            explicit_options: resource_options_to_wire(
                &[(
                    HeaderKey::from(key),
                    OptionValue::explicit(HeaderValue::from(value)),
                )]
                .into(),
                OptionsProvenance::All,
            )
            .unwrap(),
            derived_options: WireOptions::empty(),
        };
        let smaller_cache = (OptionKey::ReadCacheSize, 8 * MIB);
        let larger_read_ahead = (OptionKey::ReadAhead, 4 * MIB);
        let refused = u32::from(UpdateTopicResult::InvalidOptionValue);

        for (first, second, kept) in [
            (smaller_cache, larger_read_ahead, read_cache(8 * MIB, MIB)),
            (
                larger_read_ahead,
                smaller_cache,
                read_cache(64 * MIB, 4 * MIB),
            ),
        ] {
            let mut inner = StreamsInner::new();
            create_stream(&mut inner, "stream");
            let created = TopicCreateOptions {
                read_cache: read_cache(64 * MIB, MIB),
                ..TopicCreateOptions::default()
            };
            for (group, name) in [(1, "both"), (2, "second alone")] {
                assert_eq!(
                    apply_create_topic(&mut inner, 0, name, &created, group).code,
                    0
                );
            }
            let mut apply = |topic_id: u32, entry: (OptionKey, u64)| {
                StateHandler::apply(&patch(topic_id, entry), &mut inner, IggyTimestamp::now()).code
            };

            assert_eq!(apply(1, second), 0, "{} alone fits", second.0);
            assert_eq!(apply(0, first), 0);
            assert_eq!(apply(0, second), refused, "{} after {}", second.0, first.0);
            assert_eq!(inner.items[0].topics[0].resolved.read_cache, kept);
        }
    }

    #[test]
    fn given_explicit_topic_key_when_resetting_should_store_primary_default_as_derived() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create = CreateTopicWithAssignmentsRequest {
            request: WireCreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("topic").unwrap(),
                options: TopicCreateOptions {
                    max_topic_size: Some(MaxTopicSize::from(10_000_000_000u64)),
                    ..TopicCreateOptions::default()
                }
                .to_explicit_wire(|key| key == topic_option_keys::MAX_TOPIC_SIZE)
                .unwrap(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: 0,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&create, &mut inner, IggyTimestamp::from(1)).code,
            0
        );
        let default = OptionKey::MaxTopicSize
            .descriptor()
            .default_value()
            .unwrap()
            .unwrap();
        let mut derived = ResourceOptions::new();
        derived.insert(
            HeaderKey::from(OptionKey::MaxTopicSize),
            OptionValue::derived(default.clone()),
        );
        let update = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: WireOptions::empty(),
            derived_options: resource_options_to_wire(&derived, OptionsProvenance::All).unwrap(),
        };
        assert_eq!(
            StateHandler::apply(&update, &mut inner, IggyTimestamp::from(2)).code,
            0
        );
        let topic = &inner.items[0].topics[0];
        let stored = &topic.options[&HeaderKey::from(OptionKey::MaxTopicSize)];
        assert_eq!(stored, &OptionValue::derived(default));
        assert_eq!(
            topic.resolved.max_topic_size,
            MaxTopicSize::from(iggy_common::DEFAULT_MAX_TOPIC_SIZE)
        );
    }

    #[test]
    fn given_conflicting_rename_with_patch_when_applying_should_leave_state_unchanged() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        for name in ["first", "second"] {
            let create = CreateTopicWithAssignmentsRequest {
                request: make_topic_request(0, 1, name),
                derived_options: WireOptions::empty(),
                partitions: vec![CreatedPartitionAssignment {
                    partition_id: 0,
                    consensus_group_id: 1,
                    initial_view: 0,
                    members: Vec::new(),
                }],
            };
            assert_eq!(
                StateHandler::apply(&create, &mut inner, IggyTimestamp::now()).code,
                0
            );
        }
        let before = inner.items[0].topics[0].options.clone();
        let index_before = inner.items[0].topic_index.clone();
        let mut explicit = ResourceOptions::new();
        explicit.insert(
            HeaderKey::from(OptionKey::MessageExpiry),
            OptionValue::explicit(IggyExpiry::from(1_000_000u64).encode().unwrap()),
        );
        let update = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: Some(WireName::new("second").unwrap()),
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        };
        assert_eq!(
            StateHandler::apply(&update, &mut inner, IggyTimestamp::now()).code,
            u32::from(UpdateTopicResult::NameAlreadyExists)
        );
        let topic = &inner.items[0].topics[0];
        assert_eq!(topic.name.as_ref(), "first");
        assert_eq!(topic.options, before);
        assert_eq!(inner.items[0].topic_index, index_before);

        let rename_stream = UpdateStreamResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            name: Some(WireName::new("renamed-stream").unwrap()),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        };
        assert_eq!(
            StateHandler::apply(&rename_stream, &mut inner, IggyTimestamp::now()).code,
            0
        );
        assert_eq!(inner.items[0].name.as_ref(), "renamed-stream");
        assert_eq!(
            inner.resolve_stream_id(&WireIdentifier::named("renamed-stream").unwrap()),
            Some(0)
        );
        assert_eq!(
            inner.resolve_stream_id(&WireIdentifier::named("stream").unwrap()),
            None
        );
    }

    #[test]
    fn given_cap_below_topic_segment_size_when_applying_update_should_refuse_it_unchanged() {
        let segment_size = 64 * 1024 * 1024;
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let mut request = make_topic_request(0, 1, "topic");
        request.options = TopicCreateOptions {
            segment_size: Some(IggyByteSize::from(segment_size)),
            ..TopicCreateOptions::default()
        }
        .to_explicit_wire(|key| key == topic_option_keys::SEGMENT_SIZE)
        .unwrap();
        let create = CreateTopicWithAssignmentsRequest {
            request,
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: 0,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&create, &mut inner, IggyTimestamp::from(1)).code,
            0
        );
        let before = inner.items[0].topics[0].options.clone();

        let below = topic_cap_update(segment_size - 1, Some("renamed"));
        assert_eq!(
            StateHandler::apply(&below, &mut inner, IggyTimestamp::from(2)).code,
            u32::from(UpdateTopicResult::InvalidTopicSize)
        );
        let topic = &inner.items[0].topics[0];
        assert_eq!(topic.name.as_ref(), "topic");
        assert_eq!(topic.options, before);

        let at_floor = topic_cap_update(segment_size, Some("renamed"));
        assert_eq!(
            StateHandler::apply(&at_floor, &mut inner, IggyTimestamp::from(3)).code,
            0
        );
        let topic = &inner.items[0].topics[0];
        assert_eq!(topic.name.as_ref(), "renamed");
        assert_eq!(
            topic.resolved.max_topic_size,
            MaxTopicSize::from(segment_size)
        );
    }

    #[test]
    fn given_topic_without_segment_size_when_applying_cap_below_default_should_refuse_it() {
        let mut inner = streams_with_resize_policy(None);
        let before = inner.items[0].topics[0].options.clone();
        let update = topic_cap_update(DEFAULT_SEGMENT_SIZE - 1, None);
        assert_eq!(
            StateHandler::apply(&update, &mut inner, IggyTimestamp::now()).code,
            u32::from(UpdateTopicResult::InvalidTopicSize)
        );
        assert_eq!(inner.items[0].topics[0].options, before);
    }

    #[test]
    fn create_stream_options_survive_snapshot_roundtrip() {
        use crate::stm::snapshot::FillSnapshot;
        use iggy_binary_protocol::primitives::user_headers::encode_user_headers;

        let mut headers = bytes::BytesMut::new();
        encode_user_headers(&[(2, b"future_key", 2, b"future_value")], &mut headers);
        let request = CreateStreamRequest {
            name: WireName::new("stream-with-options").unwrap(),
            options: WireOptions::from_bytes(headers.freeze()).unwrap(),
        };

        let streams = Streams::default();
        streams
            .inner
            .try_apply(StreamsCommand::CreateStream(
                request,
                IggyTimestamp::from(1),
                ApplyContext::default(),
            ))
            .expect("create stream applies");

        let mut snapshot = MetadataSnapshot::new(1);
        streams.fill_snapshot(&mut snapshot).unwrap();
        let encoded = snapshot.encode().unwrap();
        let decoded = MetadataSnapshot::decode(&encoded).unwrap();
        let restored: Streams = crate::stm::snapshot::RestoreSnapshot::restore_snapshot(&decoded)
            .expect("streams section restores");

        let restored_options = restored.read(|inner| {
            let (_, stream) = inner.items.iter().next().expect("stream restored");
            stream.options.clone()
        });
        assert_eq!(restored_options.len(), 1);
        let (key, option) = restored_options.iter().next().unwrap();
        assert_eq!(key.as_bytes(), b"future_key");
        assert_eq!(option.value.as_bytes(), b"future_value");
        assert!(option.explicit);
    }

    fn make_topic_request(
        stream_id: u32,
        partitions_count: u32,
        name: &str,
    ) -> WireCreateTopicRequest {
        WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count,
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        }
    }

    fn streams_with_resize_policy(policy: Option<PartitionResizePolicy>) -> StreamsInner {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let mut request = make_topic_request(0, 2, "topic");
        request.options = TopicCreateOptions {
            partition_resize_policy: policy,
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap();
        let created = CreateTopicWithAssignmentsRequest {
            request,
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 1,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 2,
                    members: Vec::new(),
                },
            ],
        };
        assert_eq!(
            StateHandler::apply(&created, &mut inner, IggyTimestamp::now()).code,
            0
        );
        inner
    }

    fn topic_cap_update(max_topic_size: u64, name: Option<&str>) -> UpdateTopicResolvedRequest {
        UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: name.map(|name| WireName::new(name).unwrap()),
            explicit_options: TopicCreateOptions {
                max_topic_size: Some(MaxTopicSize::from(max_topic_size)),
                ..TopicCreateOptions::default()
            }
            .to_explicit_wire(|key| key == topic_option_keys::MAX_TOPIC_SIZE)
            .unwrap(),
            derived_options: WireOptions::empty(),
        }
    }

    #[test]
    fn given_resize_policy_when_resizing_after_snapshot_restore_should_preserve_the_contract() {
        for policy in [
            None,
            Some(PartitionResizePolicy::Mutable),
            Some(PartitionResizePolicy::Fixed),
        ] {
            let inner = streams_with_resize_policy(policy);
            let streams: Streams = inner.into();
            let mut snapshot = MetadataSnapshot::new(1);
            snapshot.streams = Some(streams.to_snapshot());
            let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
            let mut restored =
                StreamsInner::inner_from_snapshot(decoded.streams.unwrap(), Arc::default());
            let revision = restored.revision;
            let create = CreatePartitionsWithAssignmentsRequest {
                request: WireCreatePartitionsRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partitions_count: 1,
                },
                partitions: vec![CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 3,
                    members: Vec::new(),
                }],
            };
            let delete = DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            };
            let fixed = policy == Some(PartitionResizePolicy::Fixed);
            let expected = if fixed {
                iggy_common::IggyError::PartitionResizeDisabled.as_code()
            } else {
                0
            };
            assert_eq!(
                crate::stm::lifecycle::apply_with_lifecycle_completion(
                    &create,
                    &mut restored,
                    IggyTimestamp::now()
                )
                .code,
                expected,
                "{policy:?}"
            );
            assert_eq!(
                restored.items[0].topics[0].partitions.len(),
                if fixed { 2 } else { 3 }
            );
            assert_eq!(
                crate::stm::lifecycle::apply_with_lifecycle_completion(
                    &delete,
                    &mut restored,
                    IggyTimestamp::now()
                )
                .code,
                expected,
                "{policy:?}"
            );
            assert_eq!(restored.items[0].topics[0].partitions.len(), 2);
            assert_eq!(restored.revision, revision + if fixed { 0 } else { 3 });
            if fixed {
                let streams: Streams = restored.into();
                let mut after = MetadataSnapshot::new(1);
                after.streams = Some(streams.to_snapshot());
                assert_eq!(
                    after.encode().unwrap(),
                    snapshot.encode().unwrap(),
                    "rejected resize must preserve all metadata"
                );
            }
        }
    }

    /// Regression guard for the [`StreamsSnapshot`] serialized-form invariant: a
    /// populated snapshot must re-encode byte-identically after a decode, or the
    /// checkpoint checksum cross-check (`recovery::verify_checkpoint_pairing`) would
    /// diverge and refuse boot on a healthy node. Populates the three map-derived
    /// `Vec`s (`items`, `topics`, `consumer_groups`) with two entries each, since one
    /// entry cannot reorder and only >= 2 makes a regression observable.
    #[test]
    fn populated_streams_snapshot_reencode_is_byte_stable() {
        let mut inner = StreamsInner::new();
        for name in ["alpha", "beta"] {
            create_stream(&mut inner, name);
        }
        // Streams are assigned ids 0, 1 in creation order; two topics per stream,
        // two consumer groups per topic.
        for stream_id in 0..2u32 {
            for topic_name in ["logs", "events"] {
                let create_topic = CreateTopicWithAssignmentsRequest {
                    request: make_topic_request(stream_id, 2, topic_name),
                    derived_options: WireOptions::empty(),
                    partitions: vec![
                        CreatedPartitionAssignment {
                            initial_view: 0,
                            partition_id: 0,
                            consensus_group_id: 1,
                            members: Vec::new(),
                        },
                        CreatedPartitionAssignment {
                            initial_view: 0,
                            partition_id: 1,
                            consensus_group_id: 2,
                            members: Vec::new(),
                        },
                    ],
                };
                let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
            }
        }
        for stream_id in 0..2u32 {
            for topic_id in 0..2u32 {
                for group_name in ["cg-a", "cg-b"] {
                    let request = CreateConsumerGroupRequest {
                        stream_id: WireIdentifier::numeric(stream_id),
                        topic_id: WireIdentifier::numeric(topic_id),
                        name: WireName::new(group_name).unwrap(),
                    };
                    let _ = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
                }
            }
        }
        let streams: Streams = inner.into();

        let mut snapshot = MetadataSnapshot::new(7);
        snapshot.streams = Some(streams.to_snapshot());

        // The tree really is populated, else a byte-stable empty snapshot would pass
        // vacuously.
        let streams_snapshot = snapshot.streams.as_ref().unwrap();
        assert_eq!(streams_snapshot.items.len(), 2, "two streams");
        let (_, first_stream) = &streams_snapshot.items[0];
        assert_eq!(
            first_stream.topics.len(),
            2,
            "two topics in the first stream"
        );
        let (_, first_topic) = &first_stream.topics[0];
        assert_eq!(
            first_topic.consumer_groups.len(),
            2,
            "two consumer groups in the first topic"
        );

        let encoded = snapshot.encode().unwrap();
        let reencoded = MetadataSnapshot::decode(&encoded)
            .unwrap()
            .encode()
            .unwrap();
        assert_eq!(
            encoded, reencoded,
            "a populated snapshot must re-encode byte-identically after a decode; an \
             unordered collection would reorder and break the checkpoint checksum \
             cross-check, refusing boot on a healthy node"
        );
    }

    #[test]
    fn current_partition_count_scans_existing_topic_state() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "topic"),
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 1,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 2,
                    members: Vec::new(),
                },
            ],
        };
        let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
        let streams: Streams = inner.into();

        assert_eq!(
            streams
                .current_partition_count(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0)),
            Some(2)
        );
    }

    #[test]
    fn applying_enriched_create_commands_stores_consensus_group_ids() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "topic"),
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 10,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 11,
                    members: Vec::new(),
                },
            ],
        };
        let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());

        let create_partitions = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 12,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 13,
                    members: Vec::new(),
                },
            ],
        };
        let _ = StateHandler::apply(&create_partitions, &mut inner, IggyTimestamp::now());

        assert_eq!(inner.items[0].topics[0].partitions.len(), 4);
        assert_eq!(inner.items[0].topics[0].partitions[2].id, 2);
        assert_eq!(inner.items[0].topics[0].partitions[3].id, 3);
        assert_eq!(
            inner.items[0].topics[0].partitions[0].consensus_group_id,
            10
        );
        assert_eq!(
            inner.items[0].topics[0].partitions[3].consensus_group_id,
            13
        );
    }

    #[test]
    fn create_topic_apply_returns_get_topic_response_compatible_bytes() {
        // STM apply must emit `[TopicResponse][PartitionResponse]*` so existing
        // SDK decoders (`decode_response::<GetTopicResponse>`) parse the reply
        // without a wire-schema break.
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "topic"),
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 100,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 101,
                    members: Vec::new(),
                },
            ],
        };

        let apply = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
        assert_eq!(apply.code, 0);
        let (reply, consumed) = GetTopicResponse::decode(&apply.body).expect("reply decodes");
        assert_eq!(consumed, apply.body.len());
        assert_eq!(reply.topic.id, 0);
        assert_eq!(reply.topic.partitions_count, 2);
        assert_eq!(reply.topic.name.as_str(), "topic");
        assert_eq!(reply.partitions.len(), 2);
        assert_eq!(reply.partitions[0].id, 0);
        assert_eq!(reply.partitions[1].id, 1);
    }

    #[test]
    fn create_partitions_apply_resolves_ids_and_returns_empty_reply() {
        // STM resolves request-relative ids against the topic's current
        // partition count; the wire reply is empty (matches legacy
        // empty-ok response; SDK ignores the body).
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "topic"),
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 50,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 51,
                    members: Vec::new(),
                },
            ],
        };
        let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());

        let create_partitions = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            // request-relative offsets 0..=1; base is 2 (next after the
            // two topic-creation partitions), so resolved ids are 2 and 3.
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 60,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 61,
                    members: Vec::new(),
                },
            ],
        };

        let apply = StateHandler::apply(&create_partitions, &mut inner, IggyTimestamp::now());
        assert_eq!(apply.code, 0);
        assert!(apply.body.is_empty());

        let partitions = &inner.items[0].topics[0].partitions;
        assert_eq!(partitions.len(), 4);
        assert_eq!(partitions[2].id, 2);
        assert_eq!(partitions[2].consensus_group_id, 60);
        assert_eq!(partitions[3].id, 3);
        assert_eq!(partitions[3].consensus_group_id, 61);
    }

    #[test]
    fn given_missing_topic_when_apply_create_partitions_should_return_topic_not_found() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        // Topic missing => validation failure path
        let create_partitions = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(99),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        let apply = StateHandler::apply(&create_partitions, &mut inner, IggyTimestamp::now());
        assert_eq!(apply.code, u32::from(CreatePartitionsResult::TopicNotFound));
        assert!(apply.body.is_empty());
    }

    /// Over-count deletes were acked ok as a silent no-op; they must commit the
    /// legacy `InvalidPartitionsCount` rejection. Zero stays an ok no-op at the
    /// apply (rejected pre-consensus; a replayed entry keeps its historical ack).
    #[test]
    fn given_delete_partitions_counts_when_applied_should_reject_over_count() {
        let cases: &[(u32, u32, u32, usize)] = &[
            // (partitions in topic, count to delete, expected code, remaining)
            (
                3,
                4,
                u32::from(DeletePartitionsResult::InvalidPartitionsCount),
                3,
            ),
            (
                0,
                1,
                u32::from(DeletePartitionsResult::InvalidPartitionsCount),
                0,
            ),
            (3, 0, 0, 3),
            (3, 3, 0, 0),
            (3, 2, 0, 1),
        ];
        for &(partitions_count, count_to_delete, expected_code, expected_remaining) in cases {
            let mut inner = StreamsInner::new();
            create_stream(&mut inner, "stream");
            let create_topic = CreateTopicWithAssignmentsRequest {
                request: make_topic_request(0, partitions_count, "topic"),
                derived_options: WireOptions::empty(),
                partitions: (0..partitions_count)
                    .map(|partition_id| CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id,
                        consensus_group_id: 1,
                        members: Vec::new(),
                    })
                    .collect(),
            };
            let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
                &create_topic,
                &mut inner,
                IggyTimestamp::now(),
            );

            let delete = DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: count_to_delete,
            };
            let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
                &delete,
                &mut inner,
                IggyTimestamp::now(),
            );

            assert_eq!(
                apply.code, expected_code,
                "deleting {count_to_delete} of {partitions_count} partitions"
            );
            assert!(apply.body.is_empty());
            assert_eq!(
                inner.items[0].topics[0].partitions.len(),
                expected_remaining,
                "deleting {count_to_delete} of {partitions_count} partitions"
            );
        }
    }

    /// The owner resolves `up_to_offset` against one partition incarnation. A
    /// truncate that commits after a delete and re-create of that partition
    /// carries an offset from the old offset space, so it must not move the
    /// new watermark.
    #[test]
    fn given_mismatched_created_revision_when_apply_truncate_should_return_history_changed() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "topic"),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create_topic,
            &mut inner,
            IggyTimestamp::now(),
        );
        let created_revision = inner.items[0].topics[0].partitions[0].created_revision;

        let mut truncate = TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: 500,
            expected_history: Some(created_revision.wrapping_sub(1)),
        };
        let revision_before = inner.revision;
        let stale = StateHandler::apply(&truncate, &mut inner, IggyTimestamp::now());
        assert_eq!(
            stale.code,
            u32::from(TruncatePartitionResult::HistoryChanged)
        );
        assert_eq!(inner.revision, revision_before);
        assert_eq!(
            inner.items[0].topics[0].partitions[0].deleted_up_to_offset,
            0
        );

        truncate.expected_history = Some(created_revision);
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &truncate,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);
        assert_eq!(
            inner.items[0].topics[0].partitions[0].deleted_up_to_offset,
            500
        );
    }

    fn changes_since(inner: &StreamsInner, revision: u64) -> Vec<(u64, PartitionChange)> {
        inner
            .recent_partition_changes
            .since(revision)
            .expect("the feed holds every change after the cursor")
            .copied()
            .collect()
    }

    fn create_topic_with_partitions(inner: &mut StreamsInner, partitions_count: u32) {
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, partitions_count, "topic"),
            derived_options: WireOptions::empty(),
            partitions: (0..partitions_count)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: u64::from(partition_id) + 1,
                    members: Vec::new(),
                })
                .collect(),
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create_topic,
            inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);
    }

    #[test]
    fn given_topic_that_places_batches_when_checking_should_report_store_data() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        create_topic_with_partitions(&mut inner, 1);
        assert!(!Streams::from(inner.clone()).has_topic_with_store_data());

        let topic = &mut inner.items.make_mut(0).unwrap().topics[0];
        topic.resolved.runtime.places_batches = true;

        assert!(!inner.items[0].topics[0].resolved.tiered_storage);
        assert!(Streams::from(inner).has_topic_with_store_data());
    }

    #[test]
    fn given_topic_turned_tiered_when_checking_should_report_store_data() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        create_topic_with_partitions(&mut inner, 1);
        assert!(!Streams::from(inner.clone()).has_topic_with_store_data());
        let mut explicit = ResourceOptions::new();
        explicit.insert(
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(true.encode().unwrap()),
        );
        let enable = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        };

        assert_eq!(
            StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
            0
        );
        assert!(Streams::from(inner).has_topic_with_store_data());
    }

    /// Every replica of every partition starts its chain file when the topic
    /// turns tiered storage on, so the enable records one change per
    /// partition. A patch that leaves the topic tiered records nothing.
    #[test]
    fn given_a_topic_when_tiered_storage_is_enabled_should_record_each_partition_once() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        create_topic_with_partitions(&mut inner, 2);
        let created = inner.revision;
        let mut explicit = ResourceOptions::new();
        explicit.insert(
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(true.encode().unwrap()),
        );
        let enable = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        };

        assert_eq!(
            StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
            0
        );
        assert!(inner.items[0].topics[0].resolved.tiered_storage);
        let enabled = inner.revision;
        assert_eq!(enabled, created + 1);
        let change = |partition_id| {
            (
                enabled,
                PartitionChange {
                    namespace: IggyNamespace::new(0, 0, partition_id),
                    created_revision: created,
                    kind: PartitionChangeKind::TieringEnabled,
                    skips_object_deletes: false,
                },
            )
        };
        assert_eq!(changes_since(&inner, created), [change(0), change(1)]);

        assert_eq!(
            StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
            0
        );
        assert_eq!(inner.revision, enabled);
        assert_eq!(changes_since(&inner, enabled), []);
    }

    #[test]
    fn given_a_topic_without_partitions_when_tiered_storage_is_enabled_should_keep_the_revision() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        create_topic_with_partitions(&mut inner, 0);
        let created = inner.revision;
        let mut explicit = ResourceOptions::new();
        explicit.insert(
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(true.encode().unwrap()),
        );
        let enable = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All).unwrap(),
            derived_options: WireOptions::empty(),
        };

        assert_eq!(
            StateHandler::apply(&enable, &mut inner, IggyTimestamp::now()).code,
            0
        );

        assert!(inner.items[0].topics[0].resolved.tiered_storage);
        assert_eq!(inner.revision, created);
    }

    /// Readers act on every partition a commit touched, so each applied
    /// create, truncate and removal records one change per partition at the
    /// revision its commit bumped to.
    #[test]
    fn given_partition_commits_when_reading_changes_should_list_each_partition_at_its_revision() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let start = inner.revision;
        create_topic_with_partitions(&mut inner, 2);
        let created = inner.revision;
        let first = IggyNamespace::new(0, 0, 0);
        let second = IggyNamespace::new(0, 0, 1);
        let change = |revision, namespace, kind| {
            (
                revision,
                PartitionChange {
                    namespace,
                    created_revision: created,
                    kind,
                    skips_object_deletes: false,
                },
            )
        };
        assert_eq!(
            changes_since(&inner, start),
            [
                change(created, first, PartitionChangeKind::Created),
                change(created, second, PartitionChangeKind::Created),
            ]
        );

        let truncate = TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: 10,
            expected_history: Some(created),
        };
        // The second truncate leaves the watermark where it is and records too.
        for _ in 0..2 {
            let apply = StateHandler::apply(&truncate, &mut inner, IggyTimestamp::now());
            assert_eq!(apply.code, 0);
        }
        let truncated = inner.revision;
        assert_eq!(
            changes_since(&inner, created),
            [
                change(truncated - 1, first, PartitionChangeKind::Truncated),
                change(truncated, first, PartitionChangeKind::Truncated),
            ]
        );

        let delete_topic = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete_topic,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);
        let removed = inner.revision;
        assert_eq!(
            changes_since(&inner, truncated),
            [
                change(removed, first, PartitionChangeKind::Removed),
                change(removed, second, PartitionChangeKind::Removed),
            ]
        );
    }

    /// The deletes of removed incarnations leave the objects of a geo topic to
    /// the sweep of its tombstone, so every change names the topic's type.
    #[test]
    fn given_a_geo_and_a_normal_topic_when_their_partitions_change_should_mark_only_the_geo_ones() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        let start = inner.revision;
        let geo = TopicCreateOptions {
            topic_type: Some(TopicType::Geo),
            geo_mode: Some(GeoMode::Geo),
            ..TopicCreateOptions::default()
        };
        for (topic_id, name, options) in [
            (0, "geo", geo.to_wire().unwrap()),
            (1, "normal", WireOptions::empty()),
        ] {
            let create_topic = CreateTopicWithAssignmentsRequest {
                request: WireCreateTopicRequest {
                    options,
                    ..make_topic_request(0, 2, name)
                },
                derived_options: WireOptions::empty(),
                partitions: (0..2)
                    .map(|partition_id| CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id,
                        consensus_group_id: 10 * topic_id + u64::from(partition_id) + 1,
                        members: Vec::new(),
                    })
                    .collect(),
            };
            let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
                &create_topic,
                &mut inner,
                IggyTimestamp::now(),
            );
            assert_eq!(apply.code, 0);
        }
        assert!(inner.items[0].topics[0].is_geo());
        assert!(!inner.items[0].topics[1].is_geo());
        for topic_id in 0..2 {
            let truncate = TruncatePartitionRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(topic_id),
                partition_id: 0,
                up_to_offset: 10,
                expected_history: None,
            };
            let apply = StateHandler::apply(&truncate, &mut inner, IggyTimestamp::now());
            assert_eq!(apply.code, 0);
        }
        let delete_stream = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete_stream,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        let changes = changes_since(&inner, start);
        for kind in [
            PartitionChangeKind::Created,
            PartitionChangeKind::Truncated,
            PartitionChangeKind::Removed,
        ] {
            for skips_object_deletes in [true, false] {
                assert!(
                    changes.iter().any(|(_, change)| change.kind == kind
                        && change.skips_object_deletes == skips_object_deletes),
                    "{kind:?} of a {} topic: {changes:?}",
                    if skips_object_deletes {
                        "geo"
                    } else {
                        "normal"
                    }
                );
            }
        }
        for (_, change) in changes {
            assert_eq!(
                change.skips_object_deletes,
                change.namespace.topic_id() == 0,
                "{change:?}"
            );
        }
    }

    /// A reader the feed cannot serve must rebuild from the tree: after an
    /// eviction, after a restore, and with a cursor from a newer state.
    #[test]
    fn given_cursor_the_feed_cannot_serve_when_reading_changes_should_return_none() {
        let change = PartitionChange {
            namespace: IggyNamespace::new(0, 0, 0),
            created_revision: 1,
            kind: PartitionChangeKind::Truncated,
            skips_object_deletes: false,
        };
        let mut changes = RecentPartitionChanges::default();
        let mut revision = 0;
        for _ in 0..=RECENT_PARTITION_CHANGES_RETAINED {
            revision += 1;
            changes.push(revision, change);
        }
        assert!(changes.since(0).is_none(), "the oldest change was evicted");
        assert_eq!(
            changes.since(1).map(Iterator::count),
            Some(RECENT_PARTITION_CHANGES_RETAINED)
        );

        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        create_topic_with_partitions(&mut inner, 1);
        let revision = inner.revision;
        assert!(
            inner.partition_changes_since(revision + 1).is_none(),
            "a cursor from a newer state"
        );
        let restored =
            Streams::from_snapshot(Streams::from(inner).to_snapshot()).expect("restore snapshot");
        let (served, forgotten) = restored.read(|inner| {
            (
                inner.partition_changes_since(revision).map(Iterator::count),
                inner.partition_changes_since(revision - 1).is_none(),
            )
        });
        assert_eq!(served, Some(0));
        assert!(forgotten, "a restore forgets the changes before it");
    }

    /// Deleting a partition has to roll its bytes out of the topic and stream
    /// totals, not merely drop its registry entry: the aggregates are counters
    /// the partition increments through its parent `Arc`, so an evicted entry
    /// leaves what it contributed behind and `get_topic` / `get_stream` /
    /// `/metrics` keep reporting deleted data until a restart rebuilds them.
    #[test]
    fn given_counted_partition_when_apply_delete_partitions_should_roll_it_out_of_the_parents() {
        let mut inner = inner_with_registered_partition();
        let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
        stats.increment_segments_count(1);
        stats.increment_messages_count(7);
        stats.increment_size_bytes(512);
        assert_eq!(
            inner.items[0].stats.size_bytes_inconsistent(),
            512,
            "partition counters must roll up before the delete, or the test proves nothing"
        );

        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        let topic_stats = &inner.items[0].topics[0].stats;
        assert_eq!(topic_stats.size_bytes_inconsistent(), 0);
        assert_eq!(topic_stats.messages_count_inconsistent(), 0);
        assert_eq!(topic_stats.segments_count_inconsistent(), 0);
        let stream_stats = &inner.items[0].stats;
        assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
        assert_eq!(stream_stats.messages_count_inconsistent(), 0);
        assert_eq!(stream_stats.segments_count_inconsistent(), 0);
        assert!(
            inner.stats_registry.partition_get(0, 0, 0).is_none(),
            "the entry has to go with the rollback: partition ids are re-minted \
             from max + 1, so the next create lands on this key"
        );
    }

    /// The apply runs on BOTH left-right buffers off one shared registry, so the
    /// rollback must land exactly once. A second pass that decremented again
    /// would wrap the unsigned totals rather than settle at zero.
    #[test]
    fn given_replayed_delete_partitions_when_applied_twice_should_not_double_roll_back() {
        let mut first = inner_with_registered_partition();
        let stats = first.stats_registry.partition_get(0, 0, 0).expect("stats");
        stats.increment_messages_count(7);
        stats.increment_size_bytes(512);
        let mut second = first.clone();

        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut first,
            IggyTimestamp::now(),
        );
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut second,
            IggyTimestamp::now(),
        );

        assert!(
            first.stats_registry.partition_get(0, 0, 0).is_none(),
            "the first apply evicts; the second has to find nothing to roll back"
        );
        let topic_stats = &second.items[0].topics[0].stats;
        assert_eq!(topic_stats.size_bytes_inconsistent(), 0);
        assert_eq!(topic_stats.messages_count_inconsistent(), 0);
        let stream_stats = &second.items[0].stats;
        assert_eq!(
            stream_stats.size_bytes_inconsistent(),
            0,
            "the second buffer's apply must not subtract the bytes again"
        );
        assert_eq!(stream_stats.messages_count_inconsistent(), 0);
    }

    /// `delete_topic` has the same duty one level up: dropping the topic entry
    /// and its partitions leaves the stream total carrying the deleted topic.
    #[test]
    fn given_counted_topic_when_apply_delete_topic_should_roll_it_out_of_the_stream() {
        let mut inner = inner_with_registered_partition();
        let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
        stats.increment_segments_count(1);
        stats.increment_messages_count(7);
        stats.increment_size_bytes(512);
        assert_eq!(
            inner.items[0].stats.size_bytes_inconsistent(),
            512,
            "partition counters must roll up before the delete, or the test proves nothing"
        );

        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        let stream_stats = &inner.items[0].stats;
        assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
        assert_eq!(stream_stats.messages_count_inconsistent(), 0);
        assert_eq!(stream_stats.segments_count_inconsistent(), 0);
        assert!(
            inner.stats_registry.partition_get(0, 0, 0).is_none(),
            "a recycled topic slab key would otherwise inherit these counters"
        );
    }

    /// A partition keeps its `Arc` until the reconciler tears it down, which
    /// happens after the commit that acked the delete, so writes in that window
    /// land in a topic whose registry entry for them is already gone. Deleting
    /// the topic has to settle that residue on the stream: the partition sweep
    /// finds nothing to roll back, and only the topic's own swap can reach it.
    #[test]
    fn given_topic_residue_no_partition_entry_covers_when_apply_delete_topic_should_settle_it() {
        let mut inner = inner_with_registered_partition();
        let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");

        let delete_partitions = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete_partitions,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert!(inner.stats_registry.partition_get(0, 0, 0).is_none());

        // The still-mounted partition, writing through the handle it cached
        // before the delete.
        stats.increment_size_bytes(100);
        stats.increment_messages_count(2);
        assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 100);

        let delete_topic = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete_topic,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        let stream_stats = &inner.items[0].stats;
        assert_eq!(
            stream_stats.size_bytes_inconsistent(),
            0,
            "bytes no surviving partition entry accounts for still owe the stream a rollback"
        );
        assert_eq!(stream_stats.messages_count_inconsistent(), 0);
    }

    /// A restore replaces the whole tree while the receiver's partition
    /// counters keep running, and it adopts no aggregate of its own: without
    /// the rebuild every topic and stream would come back at zero over live
    /// children. Rolling a partition out of a parent that never counted it
    /// subtracts past zero, and the totals are unsigned: `get_stream` /
    /// `get_topic` / `/stats` would serve ~1.8e19 until the process restarted.
    #[test]
    fn given_a_restore_over_live_partition_counters_when_deleting_should_not_wrap() {
        let mut inner = inner_with_registered_partition();
        let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
        stats.increment_segments_count(3);
        stats.increment_messages_count(7);
        stats.increment_size_bytes(512);

        // The donor captured this tree before any of that landed.
        let snapshot = Streams::from(inner.clone()).to_snapshot();
        inner.restore_in_place(snapshot);

        // The rebuild has to put the receiver's own children back into the
        // parents, or the delete below has nothing to subtract from.
        assert_eq!(
            inner.items[0].topics[0].stats.size_bytes_inconsistent(),
            512
        );
        assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 512);

        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        let topic_stats = &inner.items[0].topics[0].stats;
        assert_eq!(topic_stats.size_bytes_inconsistent(), 0);
        assert_eq!(topic_stats.messages_count_inconsistent(), 0);
        assert_eq!(topic_stats.segments_count_inconsistent(), 0);
        let stream_stats = &inner.items[0].stats;
        assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
        assert_eq!(stream_stats.messages_count_inconsistent(), 0);
        // Its own `clamped_sub!` expansion and its own `UnderflowSite`, so the
        // u32 wiring needs an assertion of its own.
        assert_eq!(stream_stats.segments_count_inconsistent(), 0);
    }

    /// `DeletePartitions` truncates the tail while the registry selects by id,
    /// and only a primary that minted dense ids makes those the same set. With
    /// ids `[3, 4]` a count-based predicate selects both, which strips the
    /// SURVIVOR's bytes from its parents and resets the offset its clients
    /// store against -- `IggyPartition` reads an empty offset space and denies
    /// every `store_consumer_offset` after that.
    #[test]
    fn given_non_zero_base_partition_ids_when_apply_delete_partitions_should_keep_the_survivor() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "alpha");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "logs"),
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 3,
                    consensus_group_id: 1,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 4,
                    consensus_group_id: 2,
                    members: Vec::new(),
                },
            ],
        };
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create_topic,
            &mut inner,
            IggyTimestamp::now(),
        );
        let topic_stats = inner.items[0].topics[0].stats.clone();
        let survivor = inner.stats_registry.partition(
            0,
            0,
            &committed_partition(&inner, 0, 0, 3),
            topic_stats.clone(),
        );
        let removed = inner.stats_registry.partition(
            0,
            0,
            &committed_partition(&inner, 0, 0, 4),
            topic_stats,
        );
        survivor.increment_size_bytes(512);
        survivor.set_current_offset(42);
        removed.increment_size_bytes(64);

        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        assert!(
            inner.stats_registry.partition_get(0, 0, 4).is_none(),
            "the truncated partition's entry must go"
        );
        let survivor = inner
            .stats_registry
            .partition_get(0, 0, 3)
            .expect("the retained partition keeps its entry");
        assert_eq!(survivor.size_bytes_inconsistent(), 512);
        assert_eq!(
            survivor.current_offset(),
            42,
            "zeroing a live partition's offset denies every store_consumer_offset above it"
        );
        assert_eq!(
            inner.items[0].topics[0].stats.size_bytes_inconsistent(),
            512
        );
        assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 512);
    }

    /// The sweep has to reach every partition of the topic, not the first one.
    #[test]
    fn given_many_counted_partitions_when_apply_delete_topic_should_roll_all_of_them_out() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "alpha");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 4, "logs"),
            derived_options: WireOptions::empty(),
            partitions: (0..4)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: u64::from(partition_id) + 1,
                    members: Vec::new(),
                })
                .collect(),
        };
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create_topic,
            &mut inner,
            IggyTimestamp::now(),
        );
        let topic_stats = inner.items[0].topics[0].stats.clone();
        for partition_id in 0..4 {
            let stats = inner.stats_registry.partition(
                0,
                0,
                &committed_partition(&inner, 0, 0, partition_id),
                topic_stats.clone(),
            );
            stats.increment_size_bytes(512);
            stats.increment_messages_count(7);
            stats.increment_segments_count(1);
        }
        assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 512 * 4);

        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        let stream_stats = &inner.items[0].stats;
        assert_eq!(stream_stats.size_bytes_inconsistent(), 0);
        assert_eq!(stream_stats.messages_count_inconsistent(), 0);
        assert_eq!(stream_stats.segments_count_inconsistent(), 0);
        for partition_id in 0..4 {
            assert!(
                inner
                    .stats_registry
                    .partition_get(0, 0, partition_id)
                    .is_none(),
                "partition {partition_id} kept its entry"
            );
        }
    }

    /// `remove_stream` is evict-only on purpose: `StreamStats` is the rollup
    /// root, so nothing above it is owed the counters back. What it still has
    /// to do is take the whole subtree's entries with it, or a recycled stream
    /// slab key hands its topics' partitions the predecessor's counters.
    #[test]
    fn given_a_counted_stream_when_apply_delete_stream_should_evict_its_whole_subtree() {
        let mut inner = inner_with_registered_partition();
        let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
        stats.increment_size_bytes(512);
        stats.increment_messages_count(7);

        let delete = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        };
        let apply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(apply.code, 0);

        assert!(
            inner.stats_registry.partition_get(0, 0, 0).is_none(),
            "the partition entry must not outlive its stream"
        );
        // Re-creating over the freed slab key must start from zero rather than
        // inherit what the probe above counted.
        create_stream(&mut inner, "beta");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "logs"),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create_topic,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 0);
        assert_eq!(inner.items[0].topics[0].stats.size_bytes_inconsistent(), 0);
    }

    // Drives the real `State::apply` path (parse -> dispatch -> left/right ->
    // read-back) so both `absorb_first` and `absorb_second` run, and pins that
    // they agree: a duplicate create returns the conflict code AND leaves
    // exactly one stream.
    #[test]
    fn given_duplicate_create_when_applied_through_state_should_converge_both_buffers() {
        use crate::stm::State;
        use iggy_common::Either;

        let streams = Streams::default();
        let Either::Left(first) = streams
            .apply(make_create_stream_prepare("dup", 1))
            .expect("first apply ok")
        else {
            panic!("CreateStream must be handled by the Streams state");
        };
        assert_eq!(first.code, 0);

        let Either::Left(second) = streams
            .apply(make_create_stream_prepare("dup", 2))
            .expect("second apply ok")
        else {
            panic!("CreateStream must be handled by the Streams state");
        };
        assert_eq!(
            second.code,
            u32::from(CreateStreamResult::NameAlreadyExists)
        );

        let count = streams.read(|inner| inner.items.len());
        assert_eq!(count, 1, "duplicate must not insert a second stream");
    }

    fn make_create_stream_prepare(
        name: &str,
        op: u64,
    ) -> server_common::Message<iggy_binary_protocol::PrepareHeader> {
        use iggy_binary_protocol::{Command, Operation, PrepareHeader};
        use server_common::Message;
        use server_common::iobuf::Owned;
        use std::mem::size_of;

        let body = CreateStreamRequest {
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes();
        let header_size = size_of::<PrepareHeader>();
        let total = header_size + body.len();
        let mut buffer = Owned::<4096>::zeroed(total);
        {
            let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut buffer.as_mut_slice()[..header_size],
            );
            header.command = Command::Prepare;
            header.operation = Operation::CreateStream;
            header.op = op;
            header.size = u32::try_from(total).unwrap();
        }
        buffer.as_mut_slice()[header_size..].copy_from_slice(&body);
        Message::try_from(buffer).unwrap()
    }

    /// One stream, one topic, one partition, materialized in the registry the
    /// way the data plane does at bootstrap.
    fn inner_with_registered_partition() -> StreamsInner {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "alpha");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "logs"),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
        let topic_stats = inner.items[0].topics[0].stats.clone();
        inner
            .stats_registry
            .partition(0, 0, &committed_partition(&inner, 0, 0, 0), topic_stats);
        inner
    }

    /// The committed record for one partition, which is what the registry keys
    /// its entry's identity off.
    fn committed_partition(
        inner: &StreamsInner,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> Partition {
        inner.items[stream_id].topics[topic_id]
            .partitions
            .iter()
            .find(|partition| partition.id == partition_id)
            .expect("committed partition")
            .clone()
    }

    /// In a vector with a gap an index no longer names its id, so the direct
    /// hit has to fall through to the search by id, or a partition resolves
    /// to nothing and its namespace stops routing. The search must also find
    /// nothing for an id below, between and above the ids the vector holds.
    #[test]
    fn given_sparse_partition_ids_when_resolving_should_fall_back_to_the_search() {
        let inner = inner_with_registered_partition();
        let template = committed_partition(&inner, 0, 0, 0);
        let partition = |id| Partition {
            id,
            ..template.clone()
        };
        let dense = vec![partition(0), partition(1)];
        let mut sparse = vec![partition(3), partition(7)];

        assert_eq!(
            find_partition(&dense, 1).map(|partition| partition.id),
            1.into()
        );
        assert_eq!(
            find_partition(&sparse, 3).map(|partition| partition.id),
            3.into()
        );
        assert_eq!(
            find_partition(&sparse, 7).map(|partition| partition.id),
            7.into()
        );
        for absent in [0, 1, 5, 8] {
            assert!(find_partition(&sparse, absent).is_none(), "id {absent}");
        }
        assert!(find_partition(&dense, 2).is_none());
        assert_eq!(
            find_partition_mut(&mut sparse, 7).map(|partition| partition.id),
            7.into()
        );
        assert!(find_partition_mut(&mut sparse, 5).is_none());
    }

    /// A fetch resolves its stream, topic and group once, so each of its
    /// partitions must still get the answer of the three calls that a poll of
    /// that partition alone runs: the group fence, the namespace and the poll
    /// metadata.
    #[test]
    fn given_a_group_poll_of_many_partitions_when_resolving_once_should_match_one_poll_each() {
        const CLIENT: u128 = 7;
        const OTHER_CLIENT: u128 = 8;
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "alpha");
        let create_topic = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 4, "logs"),
            derived_options: WireOptions::empty(),
            partitions: (0..4)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: u64::from(partition_id) + 1,
                    members: Vec::new(),
                })
                .collect(),
        };
        let _ = StateHandler::apply(&create_topic, &mut inner, IggyTimestamp::now());
        let topic = &mut inner.items.make_mut(0).unwrap().topics[0];
        let incarnation = topic.partitions[0].created_revision;
        let owner = |client_id, incarnation| ConsumerGroupAssignment {
            incarnation,
            owner: Some(ConsumerGroupOwner {
                client_id,
                session: 1,
                generation: 5,
            }),
            pending: None,
        };
        let mut group = ConsumerGroup::new(3, Arc::from("readers"));
        group.members.insert(ConsumerGroupMember {
            partitions: vec![0, 1, 2, 3],
            pending_revocations: vec![1],
            ..ConsumerGroupMember::new(0, CLIENT)
        });
        // Partition 0 serves the client, 1 drains a handoff, 2 is owned by
        // another client, 3 belongs to an older incarnation and 4 is missing.
        group.assignments.insert(0, owner(CLIENT, incarnation));
        group.assignments.insert(1, owner(CLIENT, incarnation));
        group
            .assignments
            .insert(2, owner(OTHER_CLIENT, incarnation));
        group.assignments.insert(3, owner(CLIENT, incarnation + 1));
        topic.consumer_groups.insert(group.id, Box::new(group));
        topic.consumer_group_index.insert(Arc::from("readers"), 3);
        let streams = Streams::from(inner);
        let stream_id = WireIdentifier::numeric(0);
        let topic_id = WireIdentifier::numeric(0);
        let partitions = [0, 1, 2, 3, 4];

        for (group_id, client_id) in [
            (WireIdentifier::named("readers").unwrap(), CLIENT),
            (WireIdentifier::named("readers").unwrap(), OTHER_CLIENT),
            (WireIdentifier::numeric(9), CLIENT),
        ] {
            let (resolved_group, targets) = streams.poll_targets(
                &stream_id,
                &topic_id,
                Some(&group_id),
                client_id,
                &partitions,
            );
            for (&partition_id, target) in partitions.iter().zip(targets) {
                let one_poll = streams
                    .consumer_group_fence(
                        &stream_id,
                        &topic_id,
                        &group_id,
                        client_id,
                        partition_id,
                        true,
                    )
                    .map_or(PollTarget::NotOwned, |group| {
                        assert_eq!(resolved_group, Some(group));
                        streams
                            .namespace_from_partition(&stream_id, &topic_id, partition_id)
                            .map_or(PollTarget::NotFound, |namespace| {
                                streams
                                    .poll_metadata(namespace, Some(group), client_id)
                                    .map_or(PollTarget::Unavailable, |metadata| {
                                        PollTarget::Pollable {
                                            namespace,
                                            metadata,
                                        }
                                    })
                            })
                    });
                assert_eq!(target, one_poll, "partition {partition_id} of {group_id}");
            }
        }
        let (group, targets) =
            streams.poll_targets(&stream_id, &topic_id, None, CLIENT, &partitions);
        assert_eq!(group, None);
        assert!(matches!(targets[0], PollTarget::Pollable { .. }));
        assert_eq!(targets[4], PollTarget::NotFound);
        let (_, targets) = streams.poll_targets(
            &WireIdentifier::numeric(5),
            &topic_id,
            None,
            CLIENT,
            &partitions,
        );
        assert_eq!(targets, vec![PollTarget::NotFound; partitions.len()]);
    }

    /// A checkpoint reads a stream's total and each of its topics' as separate
    /// loads while the partition plane keeps counting, so the two can disagree
    /// in either direction. The boot restore adopts neither level, and journal
    /// replay runs over what it produces: a replayed `DeleteTopic` over an
    /// adopted torn shape would roll a topic back against a stream that never
    /// held it, clamp, and raise the underflow alarm on every boot after.
    #[test]
    fn given_a_torn_checkpoint_when_restoring_at_boot_should_adopt_neither_level() {
        let mut snapshot = Streams::from(inner_with_registered_partition()).to_snapshot();
        // Topics summing above their stream is the torn shape: the stream was
        // read first, and the topic kept counting before its own read.
        snapshot.items[0].1.stats = StatsSnapshot {
            size_bytes: 100,
            messages_count: 1,
            segments_count: 1,
        };
        snapshot.items[0].1.topics[0].1.stats = StatsSnapshot {
            size_bytes: 200,
            messages_count: 2,
            segments_count: 2,
        };

        let restored = Streams::from_snapshot(snapshot).expect("snapshot restore");

        let (stream_size, stream_messages, stream_segments, topic_size) = restored.read(|inner| {
            let stream = inner.items.get(0).expect("restored stream");
            let topic = stream.topics.get(0).expect("restored topic");
            (
                stream.stats.size_bytes_inconsistent(),
                stream.stats.messages_count_inconsistent(),
                stream.stats.segments_count_inconsistent(),
                topic.stats.size_bytes_inconsistent(),
            )
        });
        assert_eq!(topic_size, 0);
        assert_eq!(
            stream_size, 0,
            "the stream total is snapshotted independently of its topics, so it has to go too"
        );
        assert_eq!(stream_messages, 0);
        assert_eq!(stream_segments, 0);
    }

    // The restore command is absorbed on BOTH left-right buffers. Minting a
    // registry per call would hand the two buffers different `Arc`s, so a
    // direct partition-plane increment would land on one buffer and vanish on
    // the next publish -- the `messages_count_inconsistent` failure the
    // registry exists to prevent.
    #[test]
    fn in_place_restore_keeps_one_registry_across_both_buffers() {
        let mut first = inner_with_registered_partition();
        let snapshot = Streams::from(first.clone()).to_snapshot();
        let mut second = first.clone();

        first.restore_in_place(snapshot.clone());
        second.restore_in_place(snapshot);

        assert!(
            Arc::ptr_eq(&first.stats_registry, &second.stats_registry),
            "both buffers must keep the one shared registry"
        );
        let from_first = first
            .stats_registry
            .partition_get(0, 0, 0)
            .expect("survivor keeps its partition stats");
        let from_second = second
            .stats_registry
            .partition_get(0, 0, 0)
            .expect("survivor keeps its partition stats");
        assert!(Arc::ptr_eq(&from_first, &from_second));
    }

    // Partition counters live only in the registry (never snapshotted), so an
    // install that dropped them would leave every already-materialized
    // partition reading zeroes with no way to recover them.
    #[test]
    fn in_place_restore_keeps_survivor_partition_stats() {
        let mut inner = inner_with_registered_partition();
        let stats = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
        stats.increment_messages_count(42);
        let snapshot = Streams::from(inner.clone()).to_snapshot();

        inner.restore_in_place(snapshot);

        let after = inner
            .stats_registry
            .partition_get(0, 0, 0)
            .expect("partition survived the restore, so its stats must too");
        assert!(Arc::ptr_eq(&stats, &after));
        assert_eq!(after.messages_count_inconsistent(), 42);
    }

    // Slab keys are recycled: an entry left behind by a stream the snapshot
    // does not carry would hand its counters to whatever lands in that slot.
    #[test]
    fn in_place_restore_prunes_entries_the_snapshot_dropped() {
        let mut inner = inner_with_registered_partition();
        // A second stream that the snapshot below will not contain.
        let empty = Streams::from(StreamsInner::new()).to_snapshot();
        assert!(inner.stats_registry.partition_get(0, 0, 0).is_some());

        inner.restore_in_place(empty);

        assert!(
            inner.stats_registry.partition_get(0, 0, 0).is_none(),
            "a partition the snapshot dropped must not keep its registry entry"
        );
    }

    /// The eviction has to empty what it drops. A partition the snapshot does
    /// not carry stays mounted until the reconciler reaches it, holding the
    /// same `Arc`, and its `ConfirmRemove` rolls those counters back through it.
    /// The rebuild counts survivors only, so an entry dropped full leaves that
    /// rollback to come out of a live sibling's totals.
    #[test]
    fn given_a_pruned_entry_when_its_partition_is_torn_down_later_should_leave_survivors_alone() {
        let mut inner = inner_with_registered_partition();
        let doomed = inner.stats_registry.partition_get(0, 0, 0).expect("stats");
        doomed.increment_size_bytes(512);

        // A donor tree with the same shape but a partition this node's entry
        // cannot be, so the retain drops it and the restore registers nothing
        // in its place.
        let mut snapshot = Streams::from(inner.clone()).to_snapshot();
        snapshot.items[0].1.topics[0].1.partitions[0].created_revision += 1;
        inner.restore_in_place(snapshot);
        assert!(inner.stats_registry.partition_get(0, 0, 0).is_none());

        let survivor = inner.stats_registry.partition(
            0,
            0,
            &committed_partition(&inner, 0, 0, 0),
            inner.items[0].topics[0].stats.clone(),
        );
        survivor.increment_size_bytes(900);

        // The mounted stale incarnation, reaching its drop point.
        doomed.zero_out_all();

        assert_eq!(
            inner.items[0].topics[0].stats.size_bytes_inconsistent(),
            900,
            "the survivor's bytes must not pay for the pruned entry's rollback"
        );
        assert_eq!(inner.items[0].stats.size_bytes_inconsistent(), 900);
    }

    /// Admission is all that stands between a client and a namespace collision.
    /// `IggyNamespace::new` used to mask, so slab key `MAX_TOPICS` packed
    /// byte-identically to key 0: same shard, consensus group, directory and
    /// authorization scope, no error.
    ///
    /// Topics are the affordable ceiling to drive end to end. Streams and
    /// partitions use the same guard but sit at `1 << 20` and 1,000,000, so
    /// materialising either costs hundreds of megabytes for no extra coverage.
    #[test]
    fn given_the_topic_slab_ceiling_when_creating_one_more_should_reject() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        for index in 0..MAX_TOPICS {
            let request = CreateTopicWithAssignmentsRequest {
                request: make_topic_request(0, 0, &format!("t{index}")),
                derived_options: WireOptions::empty(),
                partitions: Vec::new(),
            };
            let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
            assert_eq!(reply.code, 0, "topic {index} must be admitted");
        }

        let overflow = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 0, "one-too-many"),
            derived_options: WireOptions::empty(),
            partitions: Vec::new(),
        };
        let reply = StateHandler::apply(&overflow, &mut inner, IggyTimestamp::now());
        assert_eq!(reply.code, u32::from(CreateTopicResult::TooManyTopics));

        let stream = inner.items.get(0).expect("stream survives the rejection");
        assert_eq!(
            stream.topics.len(),
            MAX_TOPICS,
            "a rejected create must not mutate the slab"
        );
        assert!(
            !stream.topic_index.contains_key("one-too-many"),
            "a rejected create must not leave a name-index entry"
        );
    }

    /// `MAX_PARTITIONS_PER_REQUEST` bounds one call, not the running total, so
    /// the additive path is where a topic walks past the packed field. Seeded at
    /// the boundary rather than driven there, since the guard is on the resolved
    /// absolute id.
    #[test]
    fn given_partition_ids_at_the_ceiling_when_adding_more_should_reject() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let seed = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: u32::try_from(MAX_PARTITIONS - 2).unwrap(),
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&seed, &mut inner, IggyTimestamp::now()).code,
            0
        );

        // Resolves to MAX_PARTITIONS - 1: the last legal id.
        let last = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 2,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&last, &mut inner, IggyTimestamp::now()).code,
            0,
            "the final in-range id must still be admitted"
        );

        let overflow = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 3,
                members: Vec::new(),
            }],
        };
        let reply = StateHandler::apply(&overflow, &mut inner, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(CreatePartitionsResult::PartitionIdSpaceExhausted)
        );
        let topic = inner.items.get(0).unwrap().topics.get(0).unwrap();
        assert_eq!(
            topic.partitions.len(),
            2,
            "a rejected batch must not append"
        );
    }

    /// Topic create carries ABSOLUTE partition ids, so it needs its own bound.
    /// The additive guard above never sees them.
    #[test]
    fn given_an_out_of_range_partition_id_on_topic_create_should_reject() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let request = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: u32::try_from(MAX_PARTITIONS).unwrap(),
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(CreateTopicResult::PartitionIdSpaceExhausted),
            "a partition-id violation must not report a topic-count verdict"
        );
        assert_eq!(
            inner.items.get(0).unwrap().topics.len(),
            0,
            "a rejected create must not leave a half-built topic"
        );
    }

    /// What [`StreamsInner::resource_counts`] must equal: the committed tree,
    /// walked.
    fn walked_counts(inner: &StreamsInner) -> ResourceCounts {
        let topics = || {
            inner
                .items
                .iter()
                .flat_map(|(_, stream)| stream.topics.iter())
        };
        ResourceCounts {
            streams: inner.items.len(),
            topics: topics().count(),
            partitions: topics().map(|(_, topic)| topic.partitions.len()).sum(),
            consumer_groups: topics().map(|(_, topic)| topic.consumer_groups.len()).sum(),
        }
    }

    /// Commits `request`, its lifecycle included, and checks the counts
    /// against a walk.
    fn commit_counted<R: StateHandler<State = StreamsInner>>(
        inner: &mut StreamsInner,
        request: &R,
    ) {
        let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            request,
            inner,
            IggyTimestamp::now(),
        );
        assert_eq!(reply.code, 0);
        assert_eq!(inner.resource_counts(), walked_counts(inner));
    }

    fn partition_assignments(first_group: u64, count: u32) -> Vec<CreatedPartitionAssignment> {
        (0..count)
            .map(|partition_id| CreatedPartitionAssignment {
                initial_view: 0,
                partition_id,
                consensus_group_id: first_group + u64::from(partition_id),
                members: Vec::new(),
            })
            .collect()
    }

    fn create_counted_topic(
        inner: &mut StreamsInner,
        stream_id: u32,
        name: &str,
        first_group: u64,
        partitions: u32,
    ) {
        commit_counted(
            inner,
            &CreateTopicWithAssignmentsRequest {
                request: make_topic_request(stream_id, partitions, name),
                derived_options: WireOptions::empty(),
                partitions: partition_assignments(first_group, partitions),
            },
        );
    }

    fn create_counted_group(inner: &mut StreamsInner, stream_id: u32, topic_id: u32, name: &str) {
        commit_counted(
            inner,
            &CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                topic_id: WireIdentifier::numeric(topic_id),
                name: WireName::new(name).unwrap(),
            },
        );
    }

    /// A stats read takes the counts instead of walking every partition, so
    /// each apply that adds or drops a resource has to move them.
    #[test]
    fn given_creates_and_deletes_when_counting_resources_should_match_a_walk() {
        let mut inner = StreamsInner::new();
        for name in ["alpha", "beta", "gamma"] {
            commit_counted(
                &mut inner,
                &CreateStreamRequest {
                    name: WireName::new(name).unwrap(),
                    options: WireOptions::empty(),
                },
            );
        }
        create_counted_topic(&mut inner, 0, "orders", 1, 2);
        create_counted_topic(&mut inner, 0, "users", 3, 1);
        create_counted_topic(&mut inner, 1, "events", 4, 3);
        create_counted_group(&mut inner, 0, 0, "billing");
        create_counted_group(&mut inner, 0, 0, "audit");
        create_counted_group(&mut inner, 1, 0, "readers");
        let streams = Streams::from(inner.clone());
        assert_eq!(
            (streams.consumer_group_count(), streams.partition_count()),
            (3, 6)
        );
        commit_counted(
            &mut inner,
            &CreatePartitionsWithAssignmentsRequest {
                request: WireCreatePartitionsRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partitions_count: 2,
                },
                partitions: partition_assignments(7, 2),
            },
        );
        commit_counted(
            &mut inner,
            &DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
        );
        commit_counted(
            &mut inner,
            &DeleteConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
            },
        );
        commit_counted(
            &mut inner,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(1),
            },
        );
        commit_counted(
            &mut inner,
            &DeleteStreamRequest {
                stream_id: WireIdentifier::numeric(1),
            },
        );
        let expected = ResourceCounts {
            streams: 2,
            topics: 1,
            partitions: 3,
            consumer_groups: 1,
        };
        assert_eq!(inner.resource_counts(), expected);

        let snapshot = Streams::from(inner.clone()).to_snapshot();
        let restored =
            StreamsInner::inner_from_snapshot(snapshot, Arc::new(StatsRegistry::default()));
        assert_eq!(restored.resource_counts(), expected);
    }

    fn node_totals(inner: &StreamsInner) -> (u64, u64, u64, u64) {
        let node = inner.stats_registry.node();
        (
            node.size_bytes_inconsistent(),
            node.messages_count_inconsistent(),
            node.segments_count_inconsistent(),
            node.partitions_with_segments_inconsistent(),
        )
    }

    /// The node totals are the root of the rollup: a deleted stream has to take
    /// what its partitions counted off them, and a restore has to rebuild them
    /// from the partition entries that survive.
    #[test]
    fn given_counted_partitions_when_a_stream_goes_should_take_its_totals_off_the_node() {
        let mut inner = StreamsInner::new();
        for (stream_id, name) in ["kept", "dropped"].into_iter().enumerate() {
            commit_counted(
                &mut inner,
                &CreateStreamRequest {
                    name: WireName::new(name).unwrap(),
                    options: WireOptions::empty(),
                },
            );
            let stream_id = u32::try_from(stream_id).unwrap();
            let first_group = u64::from(stream_id) * 2 + 1;
            create_counted_topic(&mut inner, stream_id, "topic", first_group, 2);
        }
        let register = |inner: &StreamsInner, stream_id: usize, partition_id: usize| {
            inner.stats_registry.partition(
                stream_id,
                0,
                &committed_partition(inner, stream_id, 0, partition_id),
                inner.items[stream_id].topics[0].stats.clone(),
            )
        };
        let kept = register(&inner, 0, 0);
        // Materialised but empty, so no rebuild may count it as holding segments.
        let _idle = register(&inner, 0, 1);
        let dropped = register(&inner, 1, 0);
        kept.increment_size_bytes(100);
        kept.increment_messages_count(10);
        kept.increment_segments_count(2);
        dropped.increment_size_bytes(50);
        dropped.increment_messages_count(5);
        dropped.increment_segments_count(1);
        // A restore can leave a stream total that none of its topics counts.
        inner.items[1].stats.increment_size_bytes(7);
        assert_eq!(node_totals(&inner), (157, 15, 3, 2));

        commit_counted(
            &mut inner,
            &DeleteStreamRequest {
                stream_id: WireIdentifier::numeric(1),
            },
        );
        assert_eq!(node_totals(&inner), (100, 10, 2, 1));

        // Totals that drifted from the partitions both ways: a rollback taken
        // from the stream alone, and a handle that outlived its entry and still
        // adds to its parents.
        inner.items[0].stats.decrement_size_bytes(40);
        inner.items[0].stats.decrement_messages_count(4);
        PartitionStats::new(inner.items[0].topics[0].stats.clone()).increment_segments_count(3);
        assert_eq!(node_totals(&inner), (60, 6, 5, 2));
        let snapshot = Streams::from(inner.clone()).to_snapshot();
        inner.restore_in_place(snapshot);
        assert_eq!(node_totals(&inner), (100, 10, 2, 1));
    }

    /// The rebuild runs on the metadata shard while the owning shard keeps
    /// rotating, so a segment that lands after the sample is already on the
    /// node and has to stay there.
    #[test]
    fn given_a_rotation_after_the_sample_when_rebuilding_totals_should_keep_it_on_the_node() {
        let mut inner = StreamsInner::new();
        commit_counted(
            &mut inner,
            &CreateStreamRequest {
                name: WireName::new("stream").unwrap(),
                options: WireOptions::empty(),
            },
        );
        create_counted_topic(&mut inner, 0, "topic", 1, 1);
        let partition = inner.stats_registry.partition(
            0,
            0,
            &committed_partition(&inner, 0, 0, 0),
            inner.items[0].topics[0].stats.clone(),
        );
        partition.increment_segments_count(2);

        let sample = inner.stats_registry.sample_counters();
        partition.increment_segments_count(1);
        inner
            .stats_registry
            .rebuild_from_sample(&inner.items, &sample);

        assert_eq!(node_totals(&inner), (0, 0, 3, 1));
    }

    fn delete_stream(inner: &mut StreamsInner, id: usize) {
        let request = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(u32::try_from(id).unwrap()),
        };
        let reply = StateHandler::apply(&request, inner, IggyTimestamp::now());
        assert_eq!(reply.code, 0, "stream {id} must delete");
    }

    /// `vacant_key()` is both the id handed to the next `CreateStream` and the
    /// input to the `MAX_STREAMS` guard, so it must depend only on committed
    /// state. `StreamsSnapshot` carries `items` and `revision` and nothing else,
    /// which is why [`IdSlab`] derives the key from the occupied set instead of
    /// from a free list: a divergence here forks the state machine, since a
    /// restored replica would assign a different stream id for the same log
    /// entry, hence a different packed namespace, shard owner, consensus group,
    /// on-disk directory and authorization scope.
    ///
    /// Descending deletes are the case that catches it. `slab::Slab` recycled
    /// keys LIFO and rebuilt that head by ascending scan, so this asserted
    /// `1 == 0` before the swap.
    #[test]
    fn given_descending_deletes_when_round_tripping_a_snapshot_should_keep_vacant_key() {
        let mut inner = StreamsInner::new();
        for name in ["a", "b", "c"] {
            create_stream(&mut inner, name);
        }
        delete_stream(&mut inner, 1);
        delete_stream(&mut inner, 0);
        let before = inner.items.vacant_key();

        let snapshot = Streams::from(inner.clone()).to_snapshot();
        let restored =
            StreamsInner::inner_from_snapshot(snapshot, Arc::new(StatsRegistry::default()));

        assert_eq!(
            restored.items.vacant_key(),
            before,
            "the id the next CreateStream is assigned must not depend on whether \
             a snapshot was restored in between"
        );
    }

    /// Topic ids come from the per-stream `topics` arena by the same
    /// `vacant_key()` route, so they forked identically. Held separate from the
    /// stream case because the two arenas are restored by different code paths.
    #[test]
    fn given_descending_topic_deletes_when_round_tripping_a_snapshot_should_keep_vacant_key() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");
        for name in ["a", "b", "c"] {
            let request = CreateTopicWithAssignmentsRequest {
                request: make_topic_request(0, 0, name),
                derived_options: WireOptions::empty(),
                partitions: Vec::new(),
            };
            assert_eq!(
                StateHandler::apply(&request, &mut inner, IggyTimestamp::now()).code,
                0
            );
        }
        for topic_id in [1, 0] {
            let request = DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(topic_id),
            };
            assert_eq!(
                StateHandler::apply(&request, &mut inner, IggyTimestamp::now()).code,
                0,
                "topic {topic_id} must delete"
            );
        }
        let before = inner.items.get(0).unwrap().topics.vacant_key();

        let snapshot = Streams::from(inner.clone()).to_snapshot();
        let restored =
            StreamsInner::inner_from_snapshot(snapshot, Arc::new(StatsRegistry::default()));

        assert_eq!(
            restored.items.get(0).unwrap().topics.vacant_key(),
            before,
            "the id the next CreateTopic is assigned must not depend on whether \
             a snapshot was restored in between"
        );
    }

    /// The `CreateStream` ceiling cannot be driven end to end: `MAX_STREAMS`
    /// live slab entries would cost hundreds of megabytes, and `slab` offers no
    /// way to seed a high key (no `insert_at`, no key setter, and `FromIterator`
    /// leaves `vacant_key()` on a hole rather than past the end). Testing the
    /// comparison directly is what is available, so it is factored out.
    #[test]
    fn given_a_slab_key_at_the_ceiling_when_admitting_should_refuse() {
        assert!(admits_slab_key(0, MAX_STREAMS));
        assert!(admits_slab_key(MAX_STREAMS - 1, MAX_STREAMS));
        assert!(!admits_slab_key(MAX_STREAMS, MAX_STREAMS));
        assert!(!admits_slab_key(MAX_STREAMS + 1, MAX_STREAMS));

        assert!(admits_slab_key(MAX_TOPICS - 1, MAX_TOPICS));
        assert!(!admits_slab_key(MAX_TOPICS, MAX_TOPICS));
    }

    /// Two in-range entries sharing an id pack to ONE namespace, so the range
    /// guard alone still admits the aliasing this module exists to prevent.
    #[test]
    fn given_duplicate_partition_ids_on_topic_create_should_reject() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let request = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 7,
                    consensus_group_id: 1,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 7,
                    consensus_group_id: 2,
                    members: Vec::new(),
                },
            ],
        };
        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(CreateTopicResult::InvalidPartitionsCount),
            "a duplicate id is a malformed batch, not a capacity verdict"
        );
        assert_eq!(
            inner.items.get(0).unwrap().topics.len(),
            0,
            "a rejected create must not leave a half-built topic"
        );
    }

    /// Same hole on the additive path: distinct offsets are what keep resolved
    /// ids distinct, and nothing upstream guarantees it.
    #[test]
    fn given_duplicate_partition_offsets_when_adding_should_reject() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let seed = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&seed, &mut inner, IggyTimestamp::now()).code,
            0
        );

        let duplicate = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 2,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 3,
                    members: Vec::new(),
                },
            ],
        };
        let reply = StateHandler::apply(&duplicate, &mut inner, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(CreatePartitionsResult::InvalidPartitionsCount)
        );

        let topic = inner.items.get(0).unwrap().topics.get(0).unwrap();
        assert_eq!(
            topic.partitions.len(),
            1,
            "a rejected batch must not append"
        );
    }

    /// Distinct offsets in the same batch must still be admitted, so the
    /// uniqueness guard above cannot be passing for the wrong reason.
    #[test]
    fn given_distinct_partition_offsets_when_adding_should_admit() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let seed = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
        };
        assert_eq!(
            StateHandler::apply(&seed, &mut inner, IggyTimestamp::now()).code,
            0
        );

        let distinct = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            partitions: vec![
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 2,
                    members: Vec::new(),
                },
                CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 1,
                    consensus_group_id: 3,
                    members: Vec::new(),
                },
            ],
        };
        assert_eq!(
            StateHandler::apply(&distinct, &mut inner, IggyTimestamp::now()).code,
            0
        );

        let topic = inner.items.get(0).unwrap().topics.get(0).unwrap();
        let ids: Vec<usize> = topic
            .partitions
            .iter()
            .map(|partition| partition.id)
            .collect();
        assert_eq!(
            ids,
            vec![0, 1, 2],
            "resolved ids must stay dense and distinct"
        );
    }

    fn ordered_assignment(partition_id: u32) -> CreatedPartitionAssignment {
        CreatedPartitionAssignment {
            initial_view: 0,
            partition_id,
            consensus_group_id: u64::from(partition_id) + 1,
            members: Vec::new(),
        }
    }

    /// Distinct ids that descend pass the range and the alias check. The
    /// lookups search a topic's partitions by id, so a create must refuse
    /// them: nothing else keeps the order in a release build.
    #[test]
    fn given_descending_partition_ids_on_topic_create_should_reject() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let request = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![ordered_assignment(1), ordered_assignment(0)],
        };
        let reply = StateHandler::apply(&request, &mut inner, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(CreateTopicResult::InvalidPartitionsCount)
        );
        assert_eq!(
            inner.items.get(0).unwrap().topics.len(),
            0,
            "a rejected create must not leave a half-built topic"
        );
    }

    /// Same on the additive path: offsets that descend resolve to ids that
    /// descend.
    #[test]
    fn given_descending_partition_offsets_when_adding_should_reject() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");

        let seed = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 1, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![ordered_assignment(0)],
        };
        assert_eq!(
            StateHandler::apply(&seed, &mut inner, IggyTimestamp::now()).code,
            0
        );

        let descending = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            partitions: vec![ordered_assignment(1), ordered_assignment(0)],
        };
        let reply = StateHandler::apply(&descending, &mut inner, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(CreatePartitionsResult::InvalidPartitionsCount)
        );

        let topic = inner.items.get(0).unwrap().topics.get(0).unwrap();
        assert_eq!(
            topic.partitions.len(),
            1,
            "a rejected batch must not append"
        );
    }

    /// A restore keeps the order of a topic's partitions, and the lookups
    /// search them by id. A snapshot whose ids repeat or descend would hide a
    /// live partition from them, so neither restore path may take it.
    #[test]
    fn given_partition_ids_that_do_not_ascend_when_restoring_a_snapshot_should_refuse() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "s");
        let request = CreateTopicWithAssignmentsRequest {
            request: make_topic_request(0, 2, "t"),
            derived_options: WireOptions::empty(),
            partitions: vec![ordered_assignment(0), ordered_assignment(1)],
        };
        assert_eq!(
            StateHandler::apply(&request, &mut inner, IggyTimestamp::now()).code,
            0
        );
        let streams: Streams = inner.into();
        let ascending = streams.to_snapshot();
        assert!(Streams::from_snapshot(ascending.clone()).is_ok());

        let mut descending = ascending.clone();
        descending.items[0].1.topics[0].1.partitions.swap(0, 1);
        let mut repeated = ascending;
        repeated.items[0].1.topics[0].1.partitions[1].id = 0;

        for section in [descending, repeated] {
            assert!(matches!(
                Streams::from_snapshot(section.clone()),
                Err(SnapshotError::InvalidState(PARTITION_IDS_DO_NOT_ASCEND))
            ));
            let mut snapshot = MetadataSnapshot::new(1);
            snapshot.streams = Some(section);
            assert!(matches!(
                MetadataSnapshot::decode(&snapshot.encode().unwrap()),
                Err(SnapshotError::InvalidState(PARTITION_IDS_DO_NOT_ASCEND))
            ));
        }
    }

    /// Pins the asymmetry that hid the fork: ascending deletes leave a free-list
    /// head the ascending rebuild happens to reproduce, so only the descending
    /// order diverges. Without this, a fix that accidentally broke the agreeing
    /// case would still look correct.
    #[test]
    fn given_ascending_deletes_when_round_tripping_a_snapshot_should_keep_vacant_key() {
        let mut inner = StreamsInner::new();
        for name in ["a", "b", "c"] {
            create_stream(&mut inner, name);
        }
        delete_stream(&mut inner, 0);
        delete_stream(&mut inner, 1);
        let before = inner.items.vacant_key();

        let snapshot = Streams::from(inner.clone()).to_snapshot();
        let restored =
            StreamsInner::inner_from_snapshot(snapshot, Arc::new(StatsRegistry::default()));

        assert_eq!(restored.items.vacant_key(), before);
    }

    #[test]
    fn given_directory_reports_when_batching_for_a_peer_should_relay_committed_ones_narrowed_and_retain_in_chunks()
     {
        let streams = Streams::default();
        let stored_by_peer = IggyNamespace::new(0, 0, 0);
        let elsewhere = IggyNamespace::new(1, 0, 0);
        streams.seed_namespace_on(
            stored_by_peer,
            1,
            0,
            iggy_common::Durability::Persisted,
            &[1],
        );
        streams.seed_namespace_on(elsewhere, 2, 0, iggy_common::Durability::Persisted, &[2]);
        let status = |namespace: IggyNamespace| PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
            view: 0,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0,
        };
        streams.record_partition_statuses(
            &[status(stored_by_peer), status(elsewhere)],
            0,
            3,
            Instant::now(),
        );
        let (batch, cursor) = streams.partition_status_batch(None, 4, 4);
        assert_eq!(
            batch,
            [status(stored_by_peer), status(elsewhere)],
            "a peer storing a partition still takes its report, for the in-sync nodes"
        );
        assert_eq!(cursor, Some(elsewhere.inner()));
        streams.record_partition_statuses(
            &[PartitionStatusEntry {
                commit: 1,
                in_sync_nodes: 0b111,
                ..status(elsewhere)
            }],
            0,
            3,
            Instant::now(),
        );
        streams.set_partition_directory_ready_nodes(0b011);
        assert_eq!(
            streams.partition_status(elsewhere).unwrap().in_sync_nodes,
            0b011,
            "a node the metadata primary cannot hear is not in sync"
        );
        streams.set_partition_directory_ready_nodes(u32::MAX);

        streams.record_partition_statuses(
            &[PartitionStatusEntry {
                created_revision: 99,
                ..status(elsewhere)
            }],
            0,
            3,
            Instant::now(),
        );
        assert_eq!(
            streams.retain_partition_directory(None, 1),
            Some(stored_by_peer.inner())
        );
        assert_eq!(
            streams.retain_partition_directory(Some(stored_by_peer.inner()), 1),
            Some(elsewhere.inner())
        );
        assert_eq!(
            streams.retain_partition_directory(Some(elsewhere.inner()), 1),
            None
        );
        assert_eq!(
            streams.partition_status_batch(None, 4, 4).0,
            [status(stored_by_peer)],
            "the stale incarnation's report is gone once the sweep reached it"
        );
    }

    /// More calls than any pass over a test tree takes, so a pass that never
    /// ends fails instead of hanging.
    const PASS_CALLS_MAX: usize = 64;

    /// Runs `pass` to its end, `limit` partitions per call, and returns its
    /// counts with the number of calls it took.
    fn full_pass(
        streams: &Streams,
        live: &[bool],
        now: Instant,
        stale_before: Option<Instant>,
        pass: &mut PartitionReplicationPass,
        limit: usize,
    ) -> (PartitionReplication, usize) {
        (1..=PASS_CALLS_MAX)
            .find_map(|calls| {
                streams
                    .partition_replication(live, now, stale_before, pass, limit)
                    .map(|counts| (counts, calls))
            })
            .expect("a pass over a test tree ends")
    }

    #[test]
    fn given_members_down_when_counting_partitions_without_a_ready_quorum_should_leave_those_with_a_ready_primary()
     {
        let streams = Streams::default();
        let seed = |stream: usize, view: u32, members: &[u8]| {
            let namespace = IggyNamespace::new(stream, 0, 0);
            streams.seed_namespace_on(
                namespace,
                u64::try_from(stream + 1).unwrap(),
                view,
                iggy_common::Durability::Persisted,
                members,
            );
            namespace
        };
        seed(0, 0, &[0, 1]);
        seed(1, 1, &[0, 1]);
        seed(2, 0, &[0, 1, 2]);
        seed(3, 0, &[0]);
        let moved = seed(4, 0, &[0, 1]);
        seed(5, 0, &[]);
        streams.record_partition_statuses(
            &[PartitionStatusEntry {
                namespace: moved.inner(),
                created_revision: streams.created_revision_for_namespace(moved).unwrap(),
                view: 1,
                commit: 0,
                current_offset: 0,
                messages_count: 0,
                size_bytes: 0,
                segments_count: 1,
                in_sync_nodes: 0b011,
            }],
            2,
            3,
            Instant::now(),
        );
        let counts = |live: &[bool]| {
            full_pass(
                &streams,
                live,
                Instant::now(),
                None,
                &mut PartitionReplicationPass::default(),
                1,
            )
            .0
        };
        assert_eq!(
            counts(&[false, true, true]).below_write_quorum,
            2,
            "only the pair led by the down node and the single copy on it"
        );
        assert_eq!(counts(&[true; 3]).below_write_quorum, 0);
    }

    /// A primary reports only while it leads, so a pair whose members are
    /// both up but neither leads, as after both came back on empty storage,
    /// keeps the last healthy report until it goes stale.
    #[test]
    fn given_reports_no_primary_refreshed_when_counting_should_count_no_member_in_sync() {
        let streams = Streams::default();
        let reported = IggyNamespace::new(0, 0, 0);
        let silent = IggyNamespace::new(1, 0, 0);
        streams.seed_namespace_on(reported, 1, 0, iggy_common::Durability::Persisted, &[0, 1]);
        streams.seed_namespace_on(silent, 2, 0, iggy_common::Durability::Persisted, &[1, 2]);
        let healthy = PartitionStatusEntry {
            namespace: reported.inner(),
            created_revision: streams.created_revision_for_namespace(reported).unwrap(),
            view: 0,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0b011,
        };
        let received = Instant::now();
        let cutoff = received + Duration::from_secs(1);
        let later = received + Duration::from_secs(10);
        streams.record_partition_statuses(&[healthy], 2, 3, received);
        let mut pass = PartitionReplicationPass::default();
        let mut counts = |now: Instant, stale_before: Option<Instant>| {
            full_pass(&streams, &[true; 3], now, stale_before, &mut pass, 1).0
        };
        assert_eq!(
            counts(received, None),
            PartitionReplication::default(),
            "a partition yet to report is left out"
        );
        assert_eq!(
            counts(later, Some(received)),
            PartitionReplication::default(),
            "both were seen at the cutoff"
        );
        assert_eq!(
            counts(later, Some(cutoff)),
            PartitionReplication {
                under_replicated: 2,
                below_write_quorum: 2,
            }
        );
        assert_eq!(
            streams.partition_status(reported).unwrap().in_sync_nodes,
            0,
            "GetTopic lists no member in sync either"
        );

        streams.record_partition_statuses(&[healthy], 2, 3, later);
        assert_eq!(
            counts(later, Some(cutoff)),
            PartitionReplication {
                under_replicated: 1,
                below_write_quorum: 1,
            },
            "a primary that reports again holds its members"
        );
        assert_eq!(
            streams.partition_status(reported).unwrap().in_sync_nodes,
            0b011
        );
    }

    /// A partition without its primary needs a view-change quorum to elect,
    /// three of four, while a replication quorum is only two.
    #[test]
    fn given_four_members_without_their_primary_when_two_remain_should_count_them_as_unable_to_elect()
     {
        let streams: Streams = StreamsInner::new().into();
        streams.seed_namespace_on(
            IggyNamespace::new(0, 0, 0),
            1,
            0,
            iggy_common::Durability::Persisted,
            &[0, 1, 2, 3],
        );
        let counts = |live: &[bool]| {
            full_pass(
                &streams,
                live,
                Instant::now(),
                None,
                &mut PartitionReplicationPass::default(),
                1,
            )
            .0
        };
        assert_eq!(
            counts(&[false, false, true, true]),
            PartitionReplication {
                under_replicated: 1,
                below_write_quorum: 1,
            }
        );
        assert_eq!(
            counts(&[false, true, true, true]).below_write_quorum,
            0,
            "three members elect a new primary"
        );
        assert_eq!(
            counts(&[true, false, false, true]),
            PartitionReplication::default(),
            "a live primary that has not reported yet is not counted"
        );
    }

    /// Each call resumes where the last one stopped, past empty streams and
    /// topics, so a pass in chunks counts what a pass in one chunk counts. A
    /// chunk as large as the tree ends the pass in one call.
    #[test]
    fn given_a_pass_in_chunks_when_counting_should_match_a_pass_in_one_chunk() {
        const PARTITIONS: usize = 6;
        let streams = Streams::default();
        let persisted = iggy_common::Durability::Persisted;
        let reported = IggyNamespace::new(0, 0, 0);
        let every_node = IggyNamespace::new(2, 0, 0);
        // Topic 0/1 and stream 1 are empty fillers. Node 2 leads topic 0/2.
        streams.seed_namespace_on(IggyNamespace::new(0, 0, 2), 1, 0, persisted, &[0, 1, 2]);
        streams.seed_namespace_on(IggyNamespace::new(0, 2, 1), 2, 1, persisted, &[1, 2]);
        streams.seed_namespace_on(every_node, 3, 0, persisted, &[]);
        let seen = Instant::now();
        let later = seen + Duration::from_secs(10);
        let report = |namespace: IggyNamespace, in_sync_nodes| PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
            view: 0,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes,
        };
        streams.record_partition_statuses(
            &[report(reported, 0b011), report(every_node, 0b111)],
            0,
            3,
            later,
        );
        let live = [true, true, false];
        for limit in [1, 2, 4, 5, PARTITIONS, usize::MAX] {
            let mut pass = PartitionReplicationPass::default();
            assert_eq!(
                full_pass(&streams, &live, seen, None, &mut pass, limit),
                (
                    PartitionReplication {
                        under_replicated: 3,
                        below_write_quorum: 2,
                    },
                    PARTITIONS.div_ceil(limit)
                ),
                "limit {limit}: the short report and topic 0/2, whose primary is down"
            );
            assert_eq!(
                full_pass(
                    &streams,
                    &live,
                    later,
                    Some(seen + Duration::from_secs(1)),
                    &mut pass,
                    limit
                )
                .0,
                PartitionReplication {
                    under_replicated: 5,
                    below_write_quorum: 4,
                },
                "limit {limit}: and the two the first pass found without a report"
            );
        }
    }

    /// A partition keeps the time it was first found without a report while
    /// every pass finds it so, and counts once that time is before the stale
    /// cutoff. The end of a pass forgets one that reported meanwhile.
    #[test]
    fn given_partitions_without_reports_when_passes_run_in_chunks_should_keep_each_first_sighting_until_a_report()
     {
        let streams = Streams::default();
        let reporting = IggyNamespace::new(0, 0, 0);
        let silent = IggyNamespace::new(0, 0, 1);
        streams.seed_namespace_on(silent, 1, 0, iggy_common::Durability::Persisted, &[0, 1]);
        let incarnation = |namespace: IggyNamespace| {
            (
                namespace.inner(),
                streams.created_revision_for_namespace(namespace).unwrap(),
            )
        };
        let seen = Instant::now();
        let later = seen + Duration::from_secs(10);
        let live = [true; 2];
        let mut pass = PartitionReplicationPass::default();
        assert_eq!(
            full_pass(&streams, &live, seen, None, &mut pass, 1).0,
            PartitionReplication::default()
        );
        assert_eq!(
            full_pass(&streams, &live, later, Some(seen), &mut pass, 1).0,
            PartitionReplication::default(),
            "both were first found at the cutoff, not before it"
        );
        streams.record_partition_statuses(
            &[PartitionStatusEntry {
                namespace: reporting.inner(),
                created_revision: incarnation(reporting).1,
                view: 0,
                commit: 0,
                current_offset: 0,
                messages_count: 0,
                size_bytes: 0,
                segments_count: 1,
                in_sync_nodes: 0b11,
            }],
            0,
            2,
            later,
        );
        assert_eq!(
            full_pass(
                &streams,
                &live,
                later,
                Some(seen + Duration::from_millis(1)),
                &mut pass,
                1
            )
            .0,
            PartitionReplication {
                under_replicated: 1,
                below_write_quorum: 1,
            },
            "only the silent one"
        );
        assert_eq!(
            pass.unreported.since.len(),
            1,
            "the reported one is forgotten"
        );
        assert_eq!(pass.unreported.since.get(&incarnation(silent)), Some(&seen));
        assert!(pass.unreported.previous.is_empty());
    }

    /// A pass resumes by position. Partitions deleted ahead of its cursor are
    /// not counted, ones created behind it wait for the next pass, and the end
    /// of each pass forgets the deleted ones.
    #[test]
    fn given_a_delete_and_a_create_during_a_pass_when_counting_should_skip_the_deleted_and_count_the_created_next_pass()
     {
        const LIMIT: usize = 3;
        let seeded = Streams::default();
        seeded.seed_namespace(IggyNamespace::new(0, 0, 1), 1, 0);
        seeded.seed_namespace(IggyNamespace::new(1, 0, 2), 2, 0);
        seeded.seed_namespace(IggyNamespace::new(1, 1, 0), 3, 0);
        let mut inner = seeded.read(StreamsInner::clone);
        // Node 0 leads every partition and is down, so each one counts.
        let live = [false, false, true];
        let counted = |partitions| PartitionReplication {
            under_replicated: partitions,
            below_write_quorum: partitions,
        };
        let call = |inner: &StreamsInner, pass: &mut PartitionReplicationPass| {
            Streams::from(inner.clone()).partition_replication(
                &live,
                Instant::now(),
                None,
                pass,
                LIMIT,
            )
        };
        let mut pass = PartitionReplicationPass::default();
        assert_eq!(call(&inner, &mut pass), None);
        assert_eq!(call(&inner, &mut pass), Some(counted(6)));
        assert_eq!(
            call(&inner, &mut pass),
            None,
            "the next pass stops inside topic 1/0"
        );

        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
        };
        let deleted = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(deleted.code, 0);
        let create = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            partitions: (0..2)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: u64::from(partition_id) + 1,
                    members: Vec::new(),
                })
                .collect(),
        };
        assert_eq!(
            StateHandler::apply(&create, &mut inner, IggyTimestamp::now()).code,
            0
        );

        assert_eq!(
            call(&inner, &mut pass),
            Some(counted(4)),
            "three before the delete, then topic 1/1, and not the two created behind"
        );
        assert!(pass.unreported.previous.is_empty());
        assert_eq!(
            pass.unreported.since.len(),
            4,
            "the deleted partitions the pass did not reach are forgotten"
        );
        assert_eq!(call(&inner, &mut pass), None);
        assert_eq!(
            call(&inner, &mut pass),
            Some(counted(5)),
            "the next pass counts the created ones"
        );
        assert_eq!(
            pass.unreported.since.len(),
            5,
            "and forgets the deleted one it counted before"
        );
    }

    #[test]
    fn given_a_member_beyond_the_node_count_when_checking_the_cluster_should_name_it() {
        let streams = Streams::default();
        let namespace = IggyNamespace::new(0, 0, 0);
        streams.seed_namespace_on(namespace, 1, 0, iggy_common::Durability::Persisted, &[1, 4]);
        assert_eq!(streams.member_outside_cluster(3), Some((namespace, 4)));
        assert_eq!(streams.member_outside_cluster(5), None);
    }

    fn stream_creation_keys(inner: &StreamsInner) -> BTreeSet<(u64, usize)> {
        inner
            .items
            .iter()
            .map(|(id, stream)| (stream.created_at.as_micros(), id))
            .collect()
    }

    fn create_stream_at(inner: &mut StreamsInner, name: &str, micros: u64) {
        let create = CreateStreamRequest {
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        };
        let reply = StateHandler::apply(&create, inner, IggyTimestamp::from(micros));
        assert_eq!(reply.code, 0);
    }

    fn delete_stream_at(inner: &mut StreamsInner, stream_id: usize, micros: u64) {
        let delete = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(u32::try_from(stream_id).unwrap()),
        };
        let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            inner,
            IggyTimestamp::from(micros),
        );
        assert_eq!(reply.code, 0);
    }

    #[test]
    fn given_random_stream_creates_and_deletes_when_applied_should_keep_the_creation_index_exact() {
        let mut inner = StreamsInner::new();
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        for step in 1..=400u64 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let live: Vec<usize> = inner.items.iter().map(|(id, _)| id).collect();
            if live.is_empty() || !seed.is_multiple_of(3) {
                create_stream_at(&mut inner, &format!("s{step}"), step);
            } else {
                let pick = usize::try_from(seed % live.len() as u64).unwrap();
                delete_stream_at(&mut inner, live[pick], step);
            }
            assert_eq!(
                inner.created_index,
                stream_creation_keys(&inner),
                "step {step}"
            );
        }
        assert!(inner.created_index.len() > 10);
        let snapshot = Streams::from(inner.clone()).to_snapshot();
        let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
        assert_eq!(restored.created_index, stream_creation_keys(&inner));
    }

    #[test]
    fn given_a_reused_stream_id_when_walking_by_creation_should_list_the_new_stream_last() {
        let mut inner = StreamsInner::new();
        for (micros, name) in [(10, "a"), (20, "b"), (30, "c")] {
            create_stream_at(&mut inner, name, micros);
        }
        delete_stream_at(&mut inner, 0, 40);
        create_stream_at(&mut inner, "d", 50);
        assert_eq!(inner.items[0].name.as_ref(), "d");

        let by_created = |after, descending| {
            inner
                .streams_by_created(after, descending)
                .map(|((_, id), _)| id)
                .collect::<Vec<_>>()
        };
        assert_eq!(by_created(None, false), [1, 2, 0]);
        assert_eq!(by_created(None, true), [0, 2, 1]);
        assert_eq!(by_created(Some((20, 1)), false), [2, 0]);
        assert_eq!(by_created(Some((50, 0)), true), [2, 1]);
        assert_eq!(
            by_created(Some((10, 0)), false),
            [1, 2, 0],
            "a deleted key still splits"
        );
        let by_id: Vec<usize> = inner.items.walk(None, false).map(|(id, _)| id).collect();
        assert_eq!(by_id, [0, 1, 2]);
    }

    #[test]
    fn given_a_reused_topic_id_when_sorting_by_creation_should_list_the_new_topic_last() {
        let create_topic_at = |inner: &mut StreamsInner, name: &str, micros: u64| {
            let create = CreateTopicWithAssignmentsRequest {
                request: make_topic_request(0, 1, name),
                derived_options: WireOptions::empty(),
                partitions: vec![CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: micros,
                    members: Vec::new(),
                }],
            };
            let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
                &create,
                inner,
                IggyTimestamp::from(micros),
            );
            assert_eq!(reply.code, 0);
        };
        let mut inner = StreamsInner::new();
        create_stream_at(&mut inner, "stream", 1);
        for (micros, name) in [(10, "a"), (20, "b"), (30, "c")] {
            create_topic_at(&mut inner, name, micros);
        }
        let delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        };
        let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::from(40),
        );
        assert_eq!(reply.code, 0);
        create_topic_at(&mut inner, "d", 50);

        let snapshot = Streams::from(inner.clone()).to_snapshot();
        let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
        for stream in [&inner.items[0], &restored.items[0]] {
            assert_eq!(stream.topics[0].name.as_ref(), "d");
            let ids = |after, descending| {
                stream
                    .topics_by_created_after(after, descending)
                    .map(|((_, id), _)| id)
                    .collect::<Vec<_>>()
            };
            assert_eq!(ids(None, false), [1, 2, 0]);
            assert_eq!(ids(Some((50, 0)), true), [2, 1]);
        }
    }

    #[test]
    fn given_partition_deletes_and_creates_when_walking_should_yield_ascending_ids() {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "stream");
        create_topic_with_partitions(&mut inner, 4);
        let delete = DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 2,
        };
        let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &delete,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(reply.code, 0);
        let create = CreatePartitionsWithAssignmentsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 3,
            },
            partitions: (0..3)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: 100 + u64::from(partition_id),
                    members: Vec::new(),
                })
                .collect(),
        };
        let reply = crate::stm::lifecycle::apply_with_lifecycle_completion(
            &create,
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(reply.code, 0);

        let walk = |topic: &Topic, after, descending| {
            topic
                .partitions_after(after, descending)
                .map(|partition| partition.id)
                .collect::<Vec<_>>()
        };
        let topic = &inner.items[0].topics[0];
        assert_eq!(walk(topic, None, false), [0, 1, 2, 3, 4]);
        assert_eq!(walk(topic, Some(1), false), [2, 3, 4]);
        assert_eq!(walk(topic, Some(3), true), [2, 1, 0]);
        let snapshot = Streams::from(inner.clone()).to_snapshot();
        let restored = StreamsInner::inner_from_snapshot(snapshot, Arc::default());
        assert_eq!(
            walk(&restored.items[0].topics[0], None, false),
            [0, 1, 2, 3, 4]
        );

        let mut sparse = topic.clone();
        sparse.partitions.remove(2);
        assert_eq!(walk(&sparse, Some(2), false), [3, 4]);
        assert_eq!(walk(&sparse, Some(2), true), [1, 0]);
        assert_eq!(walk(&sparse, None, true), [4, 3, 1, 0]);
    }

    const CAPTURED_CLIENT: u128 = 7;
    const UNCAPTURED_CLIENT: u128 = 8;

    fn numeric_id(id: usize) -> WireIdentifier {
        WireIdentifier::numeric(u32::try_from(id).unwrap())
    }

    /// Streams `orders` (encrypted, with non-zero totals), `events` and
    /// `audit`. Each has topic `logs` with explicit options, two partitions on
    /// nodes 0 to 2 and group `readers`, joined by `CAPTURED_CLIENT` in the
    /// first two streams and by `UNCAPTURED_CLIENT` in `audit`. `audit` also
    /// holds topic `trash`, whose deletion is pending.
    pub fn populated_catalog() -> StreamsInner {
        let mut inner = StreamsInner::new();
        let set = WrapSet::from(envelope(
            &key_context(OLD_CONFIG_KEY, &[]),
            1,
            StreamKeyOrigin::Server,
        ));
        create_encrypted_stream(&mut inner, "orders", &set, 1);
        for name in ["events", "audit"] {
            commit_counted(
                &mut inner,
                &CreateStreamRequest {
                    name: WireName::new(name).unwrap(),
                    options: WireOptions::empty(),
                },
            );
        }
        let topic_options = TopicCreateOptions {
            message_expiry: Some(IggyExpiry::from(5_000_000u64)),
            ..TopicCreateOptions::default()
        }
        .to_explicit_wire(|key| key == topic_option_keys::MESSAGE_EXPIRY)
        .unwrap();
        for stream_id in 0..3u32 {
            let mut request = make_topic_request(stream_id, 2, "logs");
            request.options = topic_options.clone();
            commit_counted(
                &mut inner,
                &CreateTopicWithAssignmentsRequest {
                    request,
                    derived_options: WireOptions::empty(),
                    partitions: (0..2)
                        .map(|partition_id| CreatedPartitionAssignment {
                            initial_view: 0,
                            partition_id,
                            consensus_group_id: u64::from(stream_id * 2 + partition_id + 1),
                            members: vec![0, 1, 2],
                        })
                        .collect(),
                },
            );
            create_counted_group(&mut inner, stream_id, 0, "readers");
            commit_counted(
                &mut inner,
                &JoinConsumerGroupRequest {
                    stream_id: WireIdentifier::numeric(stream_id),
                    topic_id: WireIdentifier::numeric(0),
                    group_id: WireIdentifier::numeric(0),
                    client_id: if stream_id < 2 {
                        CAPTURED_CLIENT
                    } else {
                        UNCAPTURED_CLIENT
                    },
                    session: 1,
                },
            );
        }
        create_counted_topic(&mut inner, 2, "trash", 10, 1);
        inner.apply_context.metadata_op += 1;
        let pending = StateHandler::apply(
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(2),
                topic_id: WireIdentifier::numeric(1),
            },
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!(pending.code, 0);
        assert_eq!(inner.lifecycle_intents.len(), 1);
        inner.items[0].stats.store_from_snapshot(512, 4, 1);
        inner.items[0].topics[0]
            .stats
            .store_from_snapshot(512, 4, 1);
        inner
    }

    /// For each stream of `capture`, whether the live catalog still holds the
    /// same allocation.
    fn shared_with_capture(capture: &StreamsCapture, inner: &StreamsInner) -> Vec<bool> {
        capture
            .items
            .iter()
            .map(|(stream_id, captured)| {
                inner
                    .items
                    .get(*stream_id)
                    .is_some_and(|live| Arc::ptr_eq(live, captured))
            })
            .collect()
    }

    fn encode_capture(capture: StreamsCapture) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut encoder = StreamsEncoder::from(capture);
        while encoder.encode_next(&mut bytes).unwrap() {}
        bytes
    }

    #[test]
    fn given_a_capture_when_the_last_step_of_a_stream_ends_should_release_that_stream() {
        let inner = populated_catalog();
        let holders = |inner: &StreamsInner| -> Vec<usize> {
            inner
                .items
                .iter()
                .map(|(_, stream)| Arc::strong_count(stream))
                .collect()
        };
        let mut encoder = StreamsEncoder::from(inner.capture());
        let mut first_stream = Vec::new();
        encode_array_len(&mut first_stream, STREAMS_SNAPSHOT_FIELDS).unwrap();
        encode_array_len(&mut first_stream, inner.items.len()).unwrap();
        encode_value(
            &mut first_stream,
            &(0usize, StreamSnapshot::from(inner.items[0].as_ref())),
        )
        .unwrap();

        let mut bytes = Vec::new();
        while holders(&inner) == [2, 2, 2] {
            assert!(
                bytes.len() < first_stream.len(),
                "the stream is still held after its last byte"
            );
            assert!(encoder.encode_next(&mut bytes).unwrap());
        }

        assert_eq!(holders(&inner), [1, 2, 2]);
        assert_eq!(bytes, first_stream);
    }

    /// A topic can hold very many partitions. Each of them is a row of the
    /// topic, of every group of the topic and of a pending delete, so none of
    /// those lists may land in one step.
    #[test]
    fn given_a_large_topic_when_encoding_its_capture_should_write_one_row_a_step() {
        // Above 15 entries a msgpack array or map takes the long form of its
        // header.
        const PARTITIONS: u32 = 40;
        let mut inner = StreamsInner::new();
        for name in ["kept", "deleted"] {
            commit_counted(
                &mut inner,
                &CreateStreamRequest {
                    name: WireName::new(name).unwrap(),
                    options: WireOptions::empty(),
                },
            );
        }
        create_counted_topic(&mut inner, 0, "empty", 1, 0);
        create_counted_topic(&mut inner, 0, "large", 1, PARTITIONS);
        create_counted_topic(&mut inner, 0, "trash", 100, PARTITIONS);
        create_counted_topic(&mut inner, 1, "gone", 200, PARTITIONS);
        create_counted_group(&mut inner, 0, 1, "readers");
        for client_id in [CAPTURED_CLIENT, UNCAPTURED_CLIENT] {
            commit_counted(
                &mut inner,
                &JoinConsumerGroupRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(1),
                    group_id: WireIdentifier::numeric(0),
                    client_id,
                    session: 1,
                },
            );
        }
        inner.apply_context.metadata_op += 1;
        let topic_delete = DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(2),
        };
        assert_eq!(
            StateHandler::apply(&topic_delete, &mut inner, IggyTimestamp::now()).code,
            0
        );
        inner.apply_context.metadata_op += 1;
        let stream_delete = DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(1),
        };
        assert_eq!(
            StateHandler::apply(&stream_delete, &mut inner, IggyTimestamp::now()).code,
            0
        );
        let streams = Streams::from(inner);
        let snapshot = streams.to_snapshot();
        let (_, large) = &snapshot.items[0].1.topics[1];
        let (_, group) = &large.consumer_groups[0];
        let intents: Vec<_> = snapshot.lifecycle_intents.values().collect();
        assert_eq!(large.partitions.len(), PARTITIONS as usize);
        assert_eq!(group.members.len(), 2);
        assert_eq!(group.assignments.len(), PARTITIONS as usize);
        assert!(
            group
                .assignments
                .values()
                .any(|assignment| assignment.pending.is_some()),
            "the second join leaves handovers pending"
        );
        assert_eq!(
            intents
                .iter()
                .map(|intent| (intent.topic_id.is_some(), intent.partitions.len()))
                .collect::<Vec<_>>(),
            [(true, PARTITIONS as usize), (false, PARTITIONS as usize)]
        );
        let smallest_list = [
            rmp_serde::to_vec(&large.partitions).unwrap().len(),
            rmp_serde::to_vec(&group.assignments).unwrap().len(),
            rmp_serde::to_vec(&intents[0].partitions).unwrap().len(),
        ]
        .into_iter()
        .min()
        .unwrap();

        let mut encoder = StreamsEncoder::from(streams.capture());
        let mut bytes = Vec::new();
        let mut largest_step = 0;
        loop {
            let before = bytes.len();
            let more = encoder.encode_next(&mut bytes).unwrap();
            largest_step = largest_step.max(bytes.len() - before);
            if !more {
                break;
            }
        }

        assert_eq!(bytes, rmp_serde::to_vec(&snapshot).unwrap());
        assert!(
            largest_step < smallest_list / 4,
            "a step of {largest_step} bytes holds several of the {PARTITIONS} rows of a list"
        );
    }

    #[test]
    fn given_an_empty_or_populated_catalog_when_encoding_its_capture_should_write_the_snapshot_bytes()
     {
        let empty = Streams::default();
        assert_eq!(
            encode_capture(empty.capture()),
            rmp_serde::to_vec(&empty.to_snapshot()).unwrap()
        );
        let streams = Streams::from(populated_catalog());
        let snapshot = streams.to_snapshot();

        let (_, orders) = &snapshot.items[0];
        assert_eq!(snapshot.items.len(), 3);
        assert!(!orders.options.is_empty());
        assert_eq!(orders.stats.size_bytes, 512);
        assert_eq!(orders.topics[0].1.stats.messages_count, 4);
        assert_eq!(snapshot.lifecycle_intents.len(), 1);
        for (_, stream) in &snapshot.items {
            let (_, logs) = &stream.topics[0];
            assert!(!logs.options.is_empty());
            assert!(
                logs.partitions
                    .iter()
                    .all(|partition| partition.members == [0, 1, 2])
            );
            assert!(!logs.consumer_groups[0].1.members.is_empty());
        }

        assert_eq!(
            encode_capture(streams.capture()),
            rmp_serde::to_vec(&snapshot).unwrap()
        );
    }

    /// Sets the fields directly: the encoder reads the catalog, whatever op
    /// wrote it.
    #[test]
    fn given_shadow_state_and_a_retired_origin_when_encoding_its_capture_should_write_the_snapshot_bytes()
     {
        let mut inner = populated_catalog();
        let stream = inner.items.make_mut(0).unwrap();
        stream.shadow = Some(ShadowStream {
            origin: "eu".to_owned(),
            cluster_uid: u128::MAX - 1,
            stream_id: 7,
        });
        let topic = &mut stream.topics[0];
        topic.shadow = Some(ShadowTopic {
            created_revision: 3,
            deleted_at: Some(5),
            retention: ShadowRetention {
                message_expiry: 11,
                max_topic_size: 13,
            },
            geo_mode: GeoMode::GeoTiered,
        });
        topic.recovered_from = Some(u128::MAX);
        inner.retired_origins.insert(
            "ap".to_owned(),
            RetiredOrigin {
                cluster_uids: vec![1, u128::MAX],
                retired_at: 17,
            },
        );
        let streams = Streams::from(inner);
        let snapshot = streams.to_snapshot();

        let (_, orders) = &snapshot.items[0];
        let (_, logs) = &orders.topics[0];
        assert!(orders.shadow.is_some());
        assert!(logs.shadow.is_some());
        assert!(logs.recovered_from.is_some());
        assert_eq!(snapshot.retired_origins.len(), 1);

        assert_eq!(
            encode_capture(streams.capture()),
            rmp_serde::to_vec(&snapshot).unwrap()
        );
    }

    /// Applies `request` over a capture of `inner`, then checks the reply code
    /// and that the live catalog still holds every captured stream.
    fn assert_copies_no_stream<R: StateHandler<State = StreamsInner>>(
        inner: &mut StreamsInner,
        request: &R,
        code: u32,
        op: &str,
    ) {
        let capture = inner.capture();
        let reply = request.apply(inner, IggyTimestamp::now());
        assert_eq!(reply.code, code, "{op}");
        assert_eq!(
            shared_with_capture(&capture, inner),
            [true; 3],
            "{op} must copy no stream"
        );
    }

    #[test]
    fn given_a_capture_when_an_op_is_refused_should_copy_no_stream() {
        let mut inner = populated_catalog();
        let orders_op = inner.items[0].created_op;
        let created_revision = inner.items[1].topics[0].partitions[0].created_revision;
        let stored = stream_wrap_set(&inner.items[0].options).unwrap().unwrap();
        let target = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY])
            .target_set(&stored)
            .unwrap()
            .unwrap();
        let truncate = |expected_history| TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: 0,
            expected_history: Some(expected_history),
        };

        assert_copies_no_stream(
            &mut inner,
            &DeleteConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(9),
            },
            u32::from(DeleteConsumerGroupResult::ConsumerGroupNotFound),
            "a delete of an unknown group",
        );
        assert_copies_no_stream(
            &mut inner,
            &CreatePartitionsWithAssignmentsRequest {
                request: WireCreatePartitionsRequest {
                    stream_id: WireIdentifier::numeric(1),
                    topic_id: WireIdentifier::numeric(0),
                    partitions_count: 1,
                },
                partitions: vec![CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 99,
                    members: vec![0],
                }],
            },
            u32::from(CreatePartitionsResult::InvalidReplicationFactor),
            "a partition with members its topic does not take",
        );
        assert_copies_no_stream(
            &mut inner,
            &truncate(created_revision + 1),
            u32::from(TruncatePartitionResult::HistoryChanged),
            "a truncate of an older history",
        );
        assert_copies_no_stream(
            &mut inner,
            &truncate(created_revision),
            0,
            "a truncate below the watermark",
        );
        assert_copies_no_stream(
            &mut inner,
            &RewrapStreamKeysRequest {
                entries: vec![rewrap_entry(0, orders_op + 1, &stored, target.as_ref())],
            },
            0,
            "a rewrap of an earlier incarnation",
        );
        assert_copies_no_stream(
            &mut inner,
            &topic_cap_update(1, None),
            u32::from(UpdateTopicResult::InvalidTopicSize),
            "a topic cap below the segment size",
        );
        assert_copies_no_stream(
            &mut inner,
            &DeletePartitionsRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 3,
            },
            u32::from(DeletePartitionsResult::InvalidPartitionsCount),
            "a delete of more partitions than the topic has",
        );
        assert_copies_no_stream(
            &mut inner,
            &CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("readers").unwrap(),
            },
            u32::from(CreateConsumerGroupResult::NameAlreadyExists),
            "a group of a taken name",
        );
    }

    #[test]
    fn given_a_capture_when_a_leave_or_a_debt_changes_nothing_should_copy_no_stream() {
        let mut inner = populated_catalog();
        let created_revision = inner.items[1].topics[0].partitions[0].created_revision;
        let leave = |group_id, client_id| LeaveConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(group_id),
            client_id,
        };
        assert_copies_no_stream(
            &mut inner,
            &leave(9, CAPTURED_CLIENT),
            u32::from(LeaveConsumerGroupResult::ConsumerGroupNotFound),
            "a leave of an unknown group",
        );
        assert_copies_no_stream(
            &mut inner,
            &leave(0, UNCAPTURED_CLIENT),
            u32::from(LeaveConsumerGroupResult::ConsumerGroupMemberNotFound),
            "a leave of a client that never joined",
        );
        assert_copies_no_stream(
            &mut inner,
            &RecordRetirementDebtRequest {
                debts: vec![RetirementDebt {
                    namespace: IggyNamespace::new(1, 0, 0).inner(),
                    created_revision: created_revision + 1,
                }],
            },
            0,
            "a debt of another incarnation",
        );
    }

    #[test]
    fn given_a_capture_when_an_update_patches_nothing_should_copy_no_stream() {
        let mut inner = populated_catalog();
        let stream = &inner.items[1];
        let topic = &stream.topics[0];
        let same_stream = UpdateStreamResolvedRequest {
            stream_id: WireIdentifier::numeric(1),
            name: Some(WireName::new(&*stream.name).unwrap()),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        };
        let (explicit_options, derived_options) =
            resource_options_to_wire_split(&topic.options).unwrap();
        assert!(
            !explicit_options.is_empty(),
            "the topic patch must carry an option"
        );
        let same_topic = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            name: Some(WireName::new(&*topic.name).unwrap()),
            explicit_options,
            derived_options,
        };
        assert_copies_no_stream(
            &mut inner,
            &same_stream,
            0,
            "a stream patch of its own name",
        );
        assert_copies_no_stream(
            &mut inner,
            &same_topic,
            0,
            "a topic patch of its own name and options",
        );
    }

    /// The reconciler reports a handover on each pass until its view shows
    /// the commit, so a second completion of the same handover commits too.
    #[test]
    fn given_a_capture_when_a_revocation_completion_is_stale_should_copy_no_stream() {
        let mut inner = populated_catalog();
        let group = &inner.items[1].topics[0].consumer_groups[&0];
        let (&partition_id, assignment) = group.assignments.iter().next().unwrap();
        let stale = CompleteConsumerGroupRevocationRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(0),
            partition_id: u32::try_from(partition_id).unwrap(),
            installation: InstallConsumerGroupOwnerRequest {
                incarnation: assignment.incarnation,
                group_id: group.id,
                owner: assignment.owner.unwrap_or_default(),
                metadata_op: u64::MAX,
            },
            partition_op: 1,
        };
        assert_copies_no_stream(&mut inner, &stale, 0, "a completion that is not pending");
    }

    #[test]
    fn given_a_capture_when_a_membership_op_changes_nothing_should_copy_no_stream() {
        let mut inner = populated_catalog();
        assert_copies_no_stream(
            &mut inner,
            &JoinConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                group_id: WireIdentifier::numeric(0),
                client_id: CAPTURED_CLIENT,
                session: 1,
            },
            0,
            "a re-join in the same session",
        );
        assert_copies_no_stream(
            &mut inner,
            &RefreshConsumerGroupSessionRequest {
                client_id: CAPTURED_CLIENT,
                session: 1,
                actor_user_id: None,
            },
            0,
            "a session refresh that changes nothing",
        );
    }

    #[test]
    fn given_a_capture_when_removing_a_client_should_copy_only_the_streams_holding_it() {
        let mut inner = populated_catalog();
        let capture = inner.capture();

        let reply = StateHandler::apply(
            &RemoveConsumerGroupMembersRequest {
                client_ids: vec![CAPTURED_CLIENT],
                actor_user_id: None,
            },
            &mut inner,
            IggyTimestamp::now(),
        );

        assert_eq!(reply.code, 0);
        assert_eq!(reply.changes.len(), 2);
        assert!(!inner.consumer_group_members.contains_key(&CAPTURED_CLIENT));
        assert!(
            inner
                .consumer_group_members
                .contains_key(&UNCAPTURED_CLIENT)
        );
        assert_eq!(shared_with_capture(&capture, &inner), [false, false, true]);
    }

    /// The kinds of op [`apply_random_op`] runs, by index.
    const RANDOM_OP_KINDS: [&str; 19] = [
        "CreateStream",
        "UpdateStreamResolved",
        "DeleteStream",
        "CreateTopicWithAssignments",
        "UpdateTopicResolved",
        "RewrapStreamKeys",
        "DeleteTopic",
        "CreatePartitionsWithAssignments",
        "DeletePartitions",
        "TruncatePartition",
        "RecordRetirementDebt",
        "CreateConsumerGroup",
        "DeleteConsumerGroup",
        "JoinConsumerGroup",
        "LeaveConsumerGroup",
        "RemoveConsumerGroupMembers",
        "CompleteConsumerGroupRevocation",
        "RefreshConsumerGroupSession",
        "CompleteLifecycle",
    ];

    fn next_random(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    fn pick<T>(items: &[T], random: u64) -> Option<&T> {
        items.get(usize::try_from(random).ok()? % items.len().max(1))
    }

    fn commit_at<R: StateHandler<State = StreamsInner>>(
        inner: &mut StreamsInner,
        request: &R,
        step: u64,
    ) {
        let _ = crate::stm::lifecycle::apply_with_lifecycle_completion(
            request,
            inner,
            IggyTimestamp::from(step),
        );
    }

    /// Runs op `kind` of [`RANDOM_OP_KINDS`] on a target `random` picks from
    /// the live catalog, so most ops apply. Does nothing without a target.
    #[allow(clippy::too_many_lines)]
    fn apply_random_op(
        inner: &mut StreamsInner,
        kind: usize,
        random: u64,
        step: u64,
        old_key: &ServerKeyContext,
        rotated_key: &ServerKeyContext,
    ) {
        let streams: Vec<usize> = inner.items.iter().map(|(id, _)| id).collect();
        let topics: Vec<(usize, usize)> = inner
            .items
            .iter()
            .flat_map(|(stream_id, stream)| {
                stream
                    .topics
                    .iter()
                    .map(move |(topic_id, _)| (stream_id, topic_id))
            })
            .collect();
        let partitions: Vec<(usize, usize, &Partition)> = inner
            .items
            .iter()
            .flat_map(|(stream_id, stream)| {
                stream.topics.iter().flat_map(move |(topic_id, topic)| {
                    topic
                        .partitions
                        .iter()
                        .map(move |partition| (stream_id, topic_id, partition))
                })
            })
            .collect();
        let partition = pick(&partitions, random).map(|&(stream_id, topic_id, partition)| {
            (
                stream_id,
                topic_id,
                partition.id,
                partition.created_revision,
                partition.deleted_up_to_offset,
            )
        });
        let groups: Vec<(usize, usize, &ConsumerGroup)> = inner
            .items
            .iter()
            .flat_map(|(stream_id, stream)| {
                stream.topics.iter().flat_map(move |(topic_id, topic)| {
                    topic
                        .consumer_groups
                        .values()
                        .map(move |group| (stream_id, topic_id, group.as_ref()))
                })
            })
            .collect();
        let group = pick(&groups, random).map(|&(stream_id, topic_id, group)| {
            let member = pick(&group.members.iter().collect::<Vec<_>>(), random >> 16)
                .map(|(_, member)| member.client_id);
            (stream_id, topic_id, group.id, member)
        });
        let pending: Vec<(usize, usize, usize, InstallConsumerGroupOwnerRequest)> = groups
            .iter()
            .flat_map(|&(stream_id, topic_id, group)| {
                group
                    .assignments
                    .iter()
                    .filter_map(move |(&partition_id, assignment)| {
                        let pending = assignment.pending?;
                        Some((
                            stream_id,
                            topic_id,
                            partition_id,
                            InstallConsumerGroupOwnerRequest {
                                incarnation: assignment.incarnation,
                                group_id: group.id,
                                owner: pending.owner,
                                metadata_op: pending.metadata_op,
                            },
                        ))
                    })
            })
            .collect();
        let pending = pick(&pending, random).copied();
        let rewraps: Vec<(usize, u64, WrapSet, WrapSet)> = inner
            .items
            .iter()
            .filter_map(|(stream_id, stream)| {
                let stored = stream_wrap_set(&stream.options).ok()??;
                let target = rotated_key.target_set(&stored).ok()??;
                Some((stream_id, stream.created_op, stored, target))
            })
            .collect();
        let rewrap = pick(&rewraps, random).cloned();
        let stream = pick(&streams, random).copied();
        let topic = pick(&topics, random).copied();
        let name = |prefix: &str| WireName::new(format!("{prefix}{step}")).unwrap();
        let session = 1 + (random >> 24) % 3;

        match kind {
            0 if random.is_multiple_of(4) => {
                let seed = u8::try_from(1 + step % 200).unwrap();
                let set = WrapSet::from(envelope(old_key, seed, StreamKeyOrigin::Server));
                let op = inner.apply_context.metadata_op + 1;
                create_encrypted_stream(inner, &format!("e{step}"), &set, op);
            }
            0 => commit_at(
                inner,
                &CreateStreamRequest {
                    name: name("s"),
                    options: WireOptions::empty(),
                },
                step,
            ),
            1 => {
                let Some(stream_id) = stream else { return };
                commit_at(
                    inner,
                    &UpdateStreamResolvedRequest {
                        stream_id: numeric_id(stream_id),
                        name: Some(name("r")),
                        explicit_options: WireOptions::empty(),
                        derived_options: WireOptions::empty(),
                    },
                    step,
                );
            }
            2 => {
                let Some(stream_id) = stream else { return };
                commit_at(
                    inner,
                    &DeleteStreamRequest {
                        stream_id: numeric_id(stream_id),
                    },
                    step,
                );
            }
            3 => {
                let Some(stream_id) = stream else { return };
                let count = 1 + u32::try_from(random % 3).unwrap();
                let members = if random.is_multiple_of(2) {
                    vec![0, 1, 2]
                } else {
                    Vec::new()
                };
                commit_at(
                    inner,
                    &CreateTopicWithAssignmentsRequest {
                        request: WireCreateTopicRequest {
                            stream_id: numeric_id(stream_id),
                            partitions_count: count,
                            name: name("t"),
                            options: WireOptions::empty(),
                        },
                        derived_options: WireOptions::empty(),
                        partitions: (0..count)
                            .map(|partition_id| CreatedPartitionAssignment {
                                initial_view: 0,
                                partition_id,
                                consensus_group_id: step * 8 + u64::from(partition_id),
                                members: members.clone(),
                            })
                            .collect(),
                    },
                    step,
                );
            }
            4 => {
                let Some((stream_id, topic_id)) = topic else {
                    return;
                };
                commit_at(
                    inner,
                    &UpdateTopicResolvedRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        name: Some(name("u")),
                        explicit_options: WireOptions::empty(),
                        derived_options: WireOptions::empty(),
                    },
                    step,
                );
            }
            5 => {
                let Some((stream_id, created_op, stored, target)) = rewrap else {
                    return;
                };
                commit_at(
                    inner,
                    &RewrapStreamKeysRequest {
                        entries: vec![rewrap_entry(
                            u32::try_from(stream_id).unwrap(),
                            created_op,
                            &stored,
                            target.as_ref(),
                        )],
                    },
                    step,
                );
            }
            // Left pending, so captures hold lifecycle intents. Kind 18
            // finishes it.
            6 => {
                let Some((stream_id, topic_id)) = topic else {
                    return;
                };
                inner.apply_context.metadata_op += 1;
                let _ = StateHandler::apply(
                    &DeleteTopicRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                    },
                    inner,
                    IggyTimestamp::from(step),
                );
            }
            7 => {
                let Some((stream_id, topic_id)) = topic else {
                    return;
                };
                commit_at(
                    inner,
                    &CreatePartitionsWithAssignmentsRequest {
                        request: WireCreatePartitionsRequest {
                            stream_id: numeric_id(stream_id),
                            topic_id: numeric_id(topic_id),
                            partitions_count: 1,
                        },
                        partitions: vec![CreatedPartitionAssignment {
                            initial_view: 0,
                            partition_id: 0,
                            consensus_group_id: step * 8,
                            members: Vec::new(),
                        }],
                    },
                    step,
                );
            }
            8 => {
                let Some((stream_id, topic_id, ..)) = partition else {
                    return;
                };
                commit_at(
                    inner,
                    &DeletePartitionsRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        partitions_count: 1,
                    },
                    step,
                );
            }
            9 => {
                let Some((stream_id, topic_id, partition_id, created_revision, watermark)) =
                    partition
                else {
                    return;
                };
                commit_at(
                    inner,
                    &TruncatePartitionRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        partition_id: u32::try_from(partition_id).unwrap(),
                        up_to_offset: watermark + 1 + random % 7,
                        expected_history: Some(created_revision),
                    },
                    step,
                );
            }
            10 => {
                let Some((stream_id, topic_id, partition_id, created_revision, _)) = partition
                else {
                    return;
                };
                commit_at(
                    inner,
                    &RecordRetirementDebtRequest {
                        debts: vec![RetirementDebt {
                            namespace: IggyNamespace::new(stream_id, topic_id, partition_id)
                                .inner(),
                            created_revision,
                        }],
                    },
                    step,
                );
            }
            11 => {
                let Some((stream_id, topic_id)) = topic else {
                    return;
                };
                commit_at(
                    inner,
                    &CreateConsumerGroupRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        name: name("g"),
                    },
                    step,
                );
            }
            12 => {
                let Some((stream_id, topic_id, group_id, _)) = group else {
                    return;
                };
                commit_at(
                    inner,
                    &DeleteConsumerGroupRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        group_id: WireIdentifier::numeric(u32::try_from(group_id).unwrap()),
                    },
                    step,
                );
            }
            13 => {
                let Some((stream_id, topic_id, group_id, _)) = group else {
                    return;
                };
                commit_at(
                    inner,
                    &JoinConsumerGroupRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        group_id: WireIdentifier::numeric(u32::try_from(group_id).unwrap()),
                        client_id: u128::from(1 + (random >> 32) % 4),
                        session,
                    },
                    step,
                );
            }
            14 => {
                let Some((stream_id, topic_id, group_id, Some(client_id))) = group else {
                    return;
                };
                commit_at(
                    inner,
                    &LeaveConsumerGroupRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        group_id: WireIdentifier::numeric(u32::try_from(group_id).unwrap()),
                        client_id,
                    },
                    step,
                );
            }
            15 => {
                let Some((.., Some(client_id))) = group else {
                    return;
                };
                commit_at(
                    inner,
                    &RemoveConsumerGroupMembersRequest {
                        // A second client, drawn as a join draws its client.
                        client_ids: vec![client_id, u128::from(1 + (random >> 32) % 4)],
                        actor_user_id: None,
                    },
                    step,
                );
            }
            16 => {
                let Some((stream_id, topic_id, partition_id, installation)) = pending else {
                    return;
                };
                commit_at(
                    inner,
                    &CompleteConsumerGroupRevocationRequest {
                        stream_id: numeric_id(stream_id),
                        topic_id: numeric_id(topic_id),
                        partition_id: u32::try_from(partition_id).unwrap(),
                        installation,
                        partition_op: step,
                    },
                    step,
                );
            }
            17 => {
                let Some((.., Some(client_id))) = group else {
                    return;
                };
                commit_at(
                    inner,
                    &RefreshConsumerGroupSessionRequest {
                        client_id,
                        session: step,
                        actor_user_id: None,
                    },
                    step,
                );
            }
            18 => {
                let Some(&intent_op) = inner.lifecycle_intents.keys().next() else {
                    return;
                };
                crate::stm::lifecycle::complete_lifecycle(
                    intent_op,
                    inner,
                    IggyTimestamp::from(step),
                );
            }
            _ => unreachable!("no op kind {kind}"),
        }
    }

    /// A handler that wrote through a shared stream would change what an
    /// earlier capture encodes. The totals are shared atomics read at encode
    /// time, so this run keeps them at zero.
    #[test]
    fn given_random_ops_after_captures_when_encoding_them_again_should_write_the_same_bytes() {
        const STEPS: u64 = 1_500;
        const CAPTURE_EVERY: u64 = 100;
        // Creates and joins repeat so the catalog keeps something to change.
        const SCHEDULE: [usize; 24] = [
            0, 0, 1, 2, 3, 3, 4, 5, 6, 7, 8, 9, 10, 11, 11, 12, 13, 13, 14, 15, 16, 16, 17, 18,
        ];
        let old_key = key_context(OLD_CONFIG_KEY, &[]);
        let rotated_key = key_context(NEW_CONFIG_KEY, &[OLD_CONFIG_KEY]);
        let mut inner = StreamsInner::new();
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut changed = [0usize; RANDOM_OP_KINDS.len()];
        let mut captures = Vec::new();
        let mut encoded = encode_capture(inner.capture());
        for step in 1..=STEPS {
            let random = next_random(&mut seed);
            let kind = *pick(&SCHEDULE, random).unwrap();
            apply_random_op(&mut inner, kind, random >> 5, step, &old_key, &rotated_key);
            // Member removals find their groups through this index alone.
            let mut rebuilt = inner.clone();
            rebuilt.recompute_consumer_group_metadata();
            assert_eq!(
                rebuilt.consumer_group_members, inner.consumer_group_members,
                "{} left a stale membership index at step {step}",
                RANDOM_OP_KINDS[kind]
            );
            let after = encode_capture(inner.capture());
            if after != encoded {
                changed[kind] += 1;
            }
            encoded = after;
            if step.is_multiple_of(CAPTURE_EVERY) && step < STEPS {
                captures.push((step, inner.capture(), encoded.clone()));
            }
        }

        for (kind, count) in RANDOM_OP_KINDS.iter().zip(changed) {
            assert!(count > 0, "no {kind} changed the catalog");
        }
        for (step, capture, bytes) in captures {
            let again = encode_capture(capture);
            assert_eq!(again, bytes, "capture of step {step}");
            assert_ne!(again, encoded, "the catalog changed after step {step}");
        }
    }

    const ROUTED_CLIENT: u128 = 7;
    const JOINING_CLIENT: u128 = 9;
    const ROUTED_GROUP: u32 = 0;

    /// Stream "orders" sits in slab 1 behind "alpha" and holds "audit" (one
    /// partition on every node) and "events" (three partitions on nodes 1 and
    /// 2), so a lookup that returns 0 or 1 or a count of 1 is wrong.
    fn routed_catalog() -> StreamsInner {
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "alpha");
        create_stream(&mut inner, "orders");
        create_counted_topic(&mut inner, 1, "audit", 1, 1);
        let mut request = make_topic_request(1, 3, "events");
        request.options = TopicCreateOptions {
            replication_factor: Some(2),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap();
        commit_counted(
            &mut inner,
            &CreateTopicWithAssignmentsRequest {
                request,
                derived_options: WireOptions::empty(),
                partitions: (0..3)
                    .map(|partition_id| CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id,
                        consensus_group_id: u64::from(partition_id) + 2,
                        members: vec![1, 2],
                    })
                    .collect(),
            },
        );
        inner
    }

    #[test]
    fn given_a_catalog_when_resolving_a_topic_should_return_its_slabs_partitions_and_route() {
        let mut inner = routed_catalog();
        let incarnation = committed_partition(&inner, 1, 1, 2).created_revision;
        let tiered = &mut inner.items.make_mut(1).unwrap().topics[1].resolved;
        tiered.tiered_storage = true;
        tiered.local_retention_age = IggyExpiry::from(7_000_000u64);
        tiered.local_retention_size = MaxTopicSize::from(9_000_000u64);
        let streams = Streams::from(inner);
        let orders = WireIdentifier::String(WireName::new("orders").unwrap());
        let events = WireIdentifier::String(WireName::new("events").unwrap());
        let missing = WireIdentifier::String(WireName::new("missing").unwrap());

        assert_eq!(streams.resolve_topic_ids(&orders, &events), Some((1, 1)));
        assert_eq!(streams.resolve_topic_ids(&orders, &missing), None);
        assert_eq!(streams.topic_partitions_count(&orders, &events), Some(3));
        assert_eq!(streams.topic_partitions_count(&orders, &missing), None);
        assert_eq!(
            streams.topic_partition_ids(&orders, &events),
            Some(vec![0, 1, 2])
        );
        assert_eq!(streams.topic_partition_ids(&missing, &events), None);
        assert_eq!(
            streams.partition_route(IggyNamespace::new(1, 1, 2)),
            Some((incarnation, 3))
        );
        assert_eq!(streams.partition_route(IggyNamespace::new(1, 1, 3)), None);
        assert_eq!(
            streams.topic_local_retention(1, 1),
            Some((
                IggyExpiry::from(7_000_000u64),
                MaxTopicSize::from(9_000_000u64)
            ))
        );
        assert_eq!(
            streams.topic_local_retention(1, 0),
            None,
            "a topic that is not tiered keeps everything locally"
        );
    }

    #[test]
    fn given_a_view_when_picking_the_primary_should_rotate_over_the_members_or_every_node() {
        let members = ReplicaSet::new(&[1, 2]).unwrap();
        assert_eq!(primary_of(Some(members), 3, 5), Some(2));
        assert_eq!(primary_of(None, 7, 3), Some(1));
        assert_eq!(primary_of(None, 7, 1), Some(0));
        assert_eq!(primary_of(None, 7, 0), None, "no nodes, no primary");
    }

    #[test]
    fn given_a_shadow_stream_when_its_origin_retires_should_report_it_retired() {
        let mut inner = routed_catalog();
        inner.items.make_mut(1).unwrap().shadow = Some(ShadowStream {
            origin: "eu".to_owned(),
            cluster_uid: 3,
            stream_id: 7,
        });
        let orders = WireIdentifier::numeric(1);
        assert!(!Streams::from(inner.clone()).is_retired_shadow_stream(&orders));

        inner.retired_origins.insert(
            "eu".to_owned(),
            RetiredOrigin {
                cluster_uids: vec![3],
                retired_at: 17,
            },
        );
        let streams = Streams::from(inner);
        assert!(streams.is_retired_shadow_stream(&orders));
        assert!(
            !streams.is_retired_shadow_stream(&WireIdentifier::numeric(0)),
            "a local stream serves no origin"
        );
    }

    #[test]
    fn given_a_partition_handed_to_a_new_member_when_resolving_consumer_metadata_should_stop_polls_but_keep_offset_commits()
     {
        let mut inner = routed_catalog();
        create_counted_group(&mut inner, 1, 1, "billing");
        join(&mut inner, 1, 1, ROUTED_GROUP, ROUTED_CLIENT);
        complete_pending_revocations(&mut inner);
        assert!(!Streams::from(inner.clone()).has_pending_revocations());
        join(&mut inner, 1, 1, ROUTED_GROUP, JOINING_CLIENT);
        let handovers: Vec<_> = inner.pending_revocations.values().copied().collect();
        let [handover] = handovers[..] else {
            panic!("three partitions over two members move one: {handovers:?}");
        };
        let handed = handover.partition_id as usize;
        let kept = (0..3).find(|&id| id != handed).unwrap();
        let group_id = u64::from(ROUTED_GROUP);
        let owner = inner.items[1].topics[1].consumer_groups[&group_id].assignments[&kept]
            .owner
            .unwrap();
        let incarnation = committed_partition(&inner, 1, 1, kept).created_revision;
        let streams = Streams::from(inner);
        assert!(streams.has_pending_revocations());

        let handed = IggyNamespace::new(1, 1, handed);
        assert_eq!(
            streams.poll_metadata(handed, Some(group_id), ROUTED_CLIENT),
            None,
            "the source stops polling what it hands over"
        );
        let draining = streams
            .consumer_offset_metadata(handed, Some(group_id), ROUTED_CLIENT)
            .expect("the source commits offsets while it drains");
        assert!(draining.is_valid_for_offset(&streams, handed));
        assert!(!draining.is_valid(&streams, handed));

        let kept = IggyNamespace::new(1, 1, kept);
        let metadata = streams
            .poll_metadata(kept, Some(group_id), ROUTED_CLIENT)
            .expect("the source keeps polling what it keeps");
        assert_eq!(metadata.client_id(), ROUTED_CLIENT);
        assert!(metadata.is_valid(&streams, kept));
        assert!(metadata.matches_partition(Some(incarnation)));
        assert!(!metadata.matches_partition(Some(incarnation + 1)));
        assert!(!metadata.matches_partition(None));
        let recreated = PollMetadata {
            created_revision: incarnation + 1,
            ..metadata
        };
        assert!(!recreated.is_valid(&streams, kept));
        assert!(!recreated.is_valid_for_offset(&streams, kept));

        assert!(metadata.is_installed_owner(group_id, owner));
        let unregistered = PollMetadata {
            client_id: 0,
            ..metadata
        };
        for (poller, refused, reason) in [
            (
                metadata,
                ConsumerGroupOwner {
                    client_id: JOINING_CLIENT,
                    ..owner
                },
                "another client",
            ),
            (
                metadata,
                ConsumerGroupOwner {
                    generation: owner.generation + 1,
                    ..owner
                },
                "a later generation",
            ),
            (
                unregistered,
                ConsumerGroupOwner {
                    client_id: 0,
                    session: 0,
                    ..owner
                },
                "an unassigned slot",
            ),
        ] {
            assert!(!poller.is_installed_owner(group_id, refused), "{reason}");
        }
    }

    #[test]
    fn given_a_member_when_a_register_carries_no_session_should_keep_its_session() {
        let mut inner = routed_catalog();
        create_counted_group(&mut inner, 1, 1, "billing");
        join(&mut inner, 1, 1, ROUTED_GROUP, ROUTED_CLIENT);
        let streams = Streams::from(inner);
        let sessions = || {
            streams.read(|inner| {
                inner.items[1].topics[1].consumer_groups[&u64::from(ROUTED_GROUP)]
                    .members
                    .iter()
                    .map(|(_, member)| member.session)
                    .collect::<Vec<_>>()
            })
        };

        let changes = streams.refresh_consumer_group_session(
            ROUTED_CLIENT,
            0,
            10,
            IggyTimestamp::from(1),
            None,
        );
        assert_eq!(changes, [] as [AppliedChange; 0]);
        assert_eq!(sessions(), [Some(1)]);

        streams.refresh_consumer_group_session(ROUTED_CLIENT, 2, 11, IggyTimestamp::from(2), None);
        assert_eq!(sessions(), [Some(2)]);
    }

    #[test]
    fn given_partition_reports_when_recording_should_take_counters_only_of_committed_partitions_stored_elsewhere()
     {
        let inner = routed_catalog();
        let incarnation = committed_partition(&inner, 1, 1, 0).created_revision;
        let audit_incarnation = committed_partition(&inner, 1, 0, 0).created_revision;
        let streams = Streams::from(inner);
        let report = |namespace: IggyNamespace, created_revision| PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision,
            view: 0,
            commit: 0,
            current_offset: 41,
            messages_count: 42,
            size_bytes: 43,
            segments_count: 2,
            in_sync_nodes: 0,
        };
        let remote = report(IggyNamespace::new(1, 1, 0), incarnation);
        let uncommitted = report(IggyNamespace::new(1, 1, 1), incarnation + 1);
        let stored = report(IggyNamespace::new(1, 0, 0), audit_incarnation);

        streams.record_partition_statuses(&[remote, uncommitted, stored], 0, 3, Instant::now());

        let registry = streams.read(|inner| Arc::clone(&inner.stats_registry));
        let counters = registry
            .partition_get(1, 1, 0)
            .expect("a partition stored elsewhere takes its primary's counters");
        assert_eq!(
            (
                counters.size_bytes_inconsistent(),
                counters.messages_count_inconsistent(),
                counters.current_offset()
            ),
            (43, 42, 41)
        );
        assert!(
            registry.partition_get(1, 1, 1).is_none(),
            "a report of an incarnation not committed"
        );
        assert!(
            registry.partition_get(1, 0, 0).is_none(),
            "a partition this node stores keeps its own counters"
        );

        assert_eq!(streams.partition_status_count(), 3);
        assert_eq!(streams.partition_status_last_change(), 3);
        assert_eq!(
            streams.partition_status_changes(0, 8),
            (vec![remote, stored], 3),
            "a report of an incarnation not committed is not passed on"
        );
        streams.mark_partition_statuses_changed(&[stored.namespace]);
        assert_eq!(streams.partition_status_last_change(), 4);
        assert_eq!(streams.partition_status_changes(3, 8), (vec![stored], 4));
    }

    const ROUTED_NODES: u8 = 3;

    fn add_events_partition(inner: &mut StreamsInner, initial_view: u32, consensus_group_id: u64) {
        commit_counted(
            inner,
            &CreatePartitionsWithAssignmentsRequest {
                request: WireCreatePartitionsRequest {
                    stream_id: WireIdentifier::numeric(1),
                    topic_id: WireIdentifier::numeric(1),
                    partitions_count: 1,
                },
                partitions: vec![CreatedPartitionAssignment {
                    initial_view,
                    partition_id: 0,
                    consensus_group_id,
                    members: vec![1, 2],
                }],
            },
        );
    }

    fn delete_events_partitions(partitions_count: u32) -> DeletePartitionsRequest {
        DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partitions_count,
        }
    }

    #[test]
    fn given_retirement_debts_when_listing_them_for_a_node_should_name_only_current_incarnations_it_stores()
     {
        let mut inner = routed_catalog();
        let debt = |inner: &StreamsInner, topic_id, partition_id| RetirementDebt {
            namespace: IggyNamespace::new(1, topic_id, partition_id).inner(),
            created_revision: committed_partition(inner, 1, topic_id, partition_id)
                .created_revision,
        };
        let audit = debt(&inner, 0, 0);
        let events = debt(&inner, 1, 0);
        let replaced = debt(&inner, 1, 2);
        commit_counted(
            &mut inner,
            &RecordRetirementDebtRequest {
                debts: vec![audit, events, replaced],
            },
        );
        let debt_op = inner.apply_context.metadata_op;
        commit_counted(&mut inner, &delete_events_partitions(1));
        add_events_partition(&mut inner, 0, 5);
        assert_ne!(debt(&inner, 1, 2), replaced);
        let streams = Streams::from(inner);
        let owed = |debt: RetirementDebt| {
            (
                IggyNamespace::from_raw(debt.namespace),
                debt.created_revision,
                debt_op,
            )
        };

        assert_eq!(
            streams.retirement_debts_stored_by(0, ROUTED_NODES),
            (vec![owed(audit)], debt_op),
            "node 0 stores no partition of events"
        );
        assert_eq!(
            streams.retirement_debts_stored_by(1, ROUTED_NODES),
            (vec![owed(audit), owed(events)], debt_op),
            "a stored partition without a debt owes nothing"
        );
        assert_eq!(
            streams.retirement_debts_since(0, 0, ROUTED_NODES),
            Some((vec![owed(audit)], debt_op)),
            "node 0 stores no partition of events"
        );
        assert_eq!(
            streams.retirement_debts_since(0, 1, ROUTED_NODES),
            Some((vec![owed(audit), owed(events)], debt_op)),
            "the recreated partition does not inherit the debt of the deleted one"
        );
        assert_eq!(
            streams.retirement_debts_since(debt_op, 1, ROUTED_NODES),
            Some((vec![], debt_op))
        );
    }

    #[test]
    fn given_a_partition_when_reading_its_route_inputs_should_return_members_created_view_and_reported_view()
     {
        let mut inner = routed_catalog();
        add_events_partition(&mut inner, 4, 5);
        let added = IggyNamespace::new(1, 1, 3);
        let unreported = IggyNamespace::new(1, 1, 1);
        let incarnation = committed_partition(&inner, 1, 1, 3).created_revision;
        let committed = committed_partition(&inner, 1, 1, 1).created_revision;
        let streams = Streams::from(inner);
        let report = |namespace: IggyNamespace, created_revision, view| PartitionStatusEntry {
            namespace: namespace.inner(),
            created_revision,
            view,
            commit: 0,
            current_offset: 0,
            messages_count: 0,
            size_bytes: 0,
            segments_count: 1,
            in_sync_nodes: 0,
        };
        streams.record_partition_statuses(
            &[
                report(added, incarnation, 6),
                report(unreported, committed + 1, 7),
            ],
            0,
            ROUTED_NODES,
            Instant::now(),
        );
        let members = Some(ReplicaSet::new(&[1, 2]).unwrap());

        assert_eq!(
            streams.partition_route_inputs(added),
            Some((members, 4, Some(6)))
        );
        assert_eq!(
            streams.partition_route_inputs(unreported),
            Some((members, 0, None)),
            "a report of another incarnation"
        );
        assert_eq!(
            streams.partition_route_inputs(IggyNamespace::new(1, 0, 0)),
            Some((None, 0, None)),
            "a partition every node stores"
        );
        for missing in [
            IggyNamespace::new(1, 1, 4),
            IggyNamespace::new(1, 2, 0),
            IggyNamespace::new(2, 0, 0),
        ] {
            assert_eq!(streams.partition_route_inputs(missing), None);
        }
    }

    #[test]
    fn given_member_lists_when_seeding_namespaces_should_build_dense_partitions_with_the_callers_groups()
     {
        let streams = Streams::default();
        let persisted = iggy_common::Durability::Persisted;
        streams.seed_namespace_on(IggyNamespace::new(1, 1, 1), 70, 3, persisted, &[1, 2]);
        streams.seed_namespace_on(IggyNamespace::new(1, 1, 3), 90, 3, persisted, &[1, 2]);
        streams.seed_namespace_on(IggyNamespace::new(0, 0, 0), 50, 3, persisted, &[]);
        let replicated = |stream_id: usize, topic_id: usize| {
            streams.read(|inner| {
                let topic = &inner.items[stream_id].topics[topic_id];
                let partitions: Vec<_> = topic
                    .partitions
                    .iter()
                    .map(|partition| {
                        (
                            partition.id,
                            partition.consensus_group_id,
                            partition.members,
                            partition.created_view,
                        )
                    })
                    .collect();
                let factor =
                    TopicCreateOptions::from_resource_options(&topic.options).replication_factor;
                (partitions, factor)
            })
        };

        let (partitions, factor) = replicated(1, 1);
        assert_eq!(factor, Some(2));
        let ids: Vec<_> = partitions.iter().map(|partition| partition.0).collect();
        assert_eq!(ids, [0, 1, 2, 3], "a sibling seed fills the gap below it");
        assert_eq!((partitions[1].1, partitions[3].1), (70, 90));
        let groups: BTreeSet<_> = partitions.iter().map(|partition| partition.1).collect();
        assert_eq!(groups.len(), 4, "every partition runs its own group");
        let members = Some(ReplicaSet::new(&[1, 2]).unwrap());
        assert!(
            partitions
                .iter()
                .all(|partition| (partition.2, partition.3) == (members, 3))
        );
        assert!(
            streams.read(|inner| inner.items[1].topics[0].partitions.is_empty()),
            "a filler topic holds no partition"
        );

        assert_eq!(replicated(0, 0), (vec![(0, 50, None, 3)], None));
    }

    /// A restarted node allocates new groups above this value, so it has to
    /// cover every topic, not only the newest one.
    #[test]
    fn given_partitions_in_several_topics_when_finding_the_highest_consensus_group_should_take_the_maximum()
     {
        assert_eq!(Streams::default().highest_partition_consensus_group_id(), 0);
        let mut inner = StreamsInner::new();
        create_stream(&mut inner, "alpha");
        create_counted_topic(&mut inner, 0, "late", 7, 2);
        create_counted_topic(&mut inner, 0, "early", 2, 3);
        assert_eq!(
            Streams::from(inner).highest_partition_consensus_group_id(),
            8
        );
    }

    /// Admission refuses a zero count, but a replayed legacy entry still
    /// applies, and every replica has to treat it as the same no-op.
    #[test]
    fn given_a_replayed_zero_count_delete_when_applying_should_change_nothing() {
        let mut inner = routed_catalog();
        let revisions = |inner: &StreamsInner| (inner.revision, inner.namespace_revision);
        let partition_ids = |inner: &StreamsInner| {
            inner.items[1].topics[1]
                .partitions
                .iter()
                .map(|partition| partition.id)
                .collect::<Vec<_>>()
        };
        let before = revisions(&inner);

        let reply = StateHandler::apply(
            &delete_events_partitions(0),
            &mut inner,
            IggyTimestamp::now(),
        );
        assert_eq!((reply.code, reply.changes.len()), (0, 0));
        assert_eq!(revisions(&inner), before);
        assert_eq!(partition_ids(&inner), [0, 1, 2]);

        commit_counted(&mut inner, &delete_events_partitions(1));
        assert_ne!(revisions(&inner), before);
        assert_eq!(partition_ids(&inner), [0, 1]);
    }

    #[test]
    fn given_invalid_partition_members_when_restoring_a_snapshot_should_refuse() {
        const INVALID_MEMBERS: &str = "partition member list is empty, oversized or repeats a node";
        let valid = Streams::from(routed_catalog()).to_snapshot();
        let decode = |section: StreamsSnapshot| {
            let mut snapshot = MetadataSnapshot::new(1);
            snapshot.streams = Some(section);
            MetadataSnapshot::decode(&snapshot.encode().unwrap())
        };
        assert!(Streams::from_snapshot(valid.clone()).is_ok());
        assert!(decode(valid.clone()).is_ok());

        let past_limit = u8::try_from(consensus::REPLICAS_MAX).unwrap();
        for (members, rule) in [
            (vec![1, 1], "a repeated node"),
            (vec![1, past_limit], "a node id past the replica limit"),
        ] {
            let mut section = valid.clone();
            section.items[1].1.topics[1].1.partitions[0].members = members;
            assert!(
                matches!(
                    Streams::from_snapshot(section.clone()),
                    Err(SnapshotError::InvalidState(INVALID_MEMBERS))
                ),
                "{rule}"
            );
            assert!(
                matches!(
                    decode(section),
                    Err(SnapshotError::InvalidState(INVALID_MEMBERS))
                ),
                "{rule}"
            );
        }
    }

    #[test]
    fn given_bound_admissions_when_reading_the_cluster_should_return_the_membership_and_its_bound_nodes()
     {
        let mut inner = StreamsInner::new();
        inner.cluster = bound_cluster();
        let streams = Streams::from(inner);

        assert_eq!(streams.cluster_state(), bound_cluster());
        let bound: Vec<_> = streams
            .bound_nodes()
            .iter()
            .map(|admission| (admission.operation_id, admission.slot.get()))
            .collect();
        assert_eq!(bound, [(12, 3), (10, 5)]);
    }

    #[test]
    fn given_a_shadow_partition_when_its_origin_retires_should_give_its_incarnation_retention_and_partition_count()
     {
        const RETENTION: ShadowRetention = ShadowRetention {
            message_expiry: 3_600_000_000,
            max_topic_size: 500_000,
        };
        let retiring = |origin: &str| {
            let mut inner = populated_catalog();
            let stream = inner.items.make_mut(0).unwrap();
            stream.shadow = Some(ShadowStream {
                origin: "eu".to_owned(),
                cluster_uid: 9,
                stream_id: 7,
            });
            let topic = &mut stream.topics[0];
            topic.shadow = Some(ShadowTopic {
                created_revision: 3,
                deleted_at: None,
                retention: RETENTION,
                geo_mode: GeoMode::Geo,
            });
            topic.partitions[0].created_revision = 22;
            topic.partitions[1].created_revision = 23;
            inner.retired_origins.insert(
                origin.to_owned(),
                RetiredOrigin {
                    cluster_uids: vec![9],
                    retired_at: 17,
                },
            );
            Streams::from(inner)
        };
        let logs = |stream_id, partition_id| IggyNamespace::new(stream_id, 0, partition_id);

        let retired = retiring("eu");
        assert_eq!(
            retired.retired_shadow_retention(logs(0, 1)),
            Some((23, RETENTION, 2))
        );
        assert_eq!(retired.retired_shadow_retention(logs(0, 2)), None);
        assert_eq!(retired.retired_shadow_retention(logs(1, 0)), None);
        assert_eq!(
            retiring("ap").retired_shadow_retention(logs(0, 1)),
            None,
            "the origin of the stream still serves it"
        );
    }

    #[test]
    fn given_a_completion_with_a_trailing_byte_or_no_partition_op_when_decoding_should_refuse_it() {
        let completion = |partition_op| CompleteConsumerGroupRevocationRequest {
            stream_id: WireIdentifier::numeric(3),
            topic_id: WireIdentifier::numeric(4),
            partition_id: 6,
            installation: InstallConsumerGroupOwnerRequest {
                incarnation: 7,
                group_id: 8,
                owner: ConsumerGroupOwner {
                    client_id: 9,
                    session: 10,
                    generation: 11,
                },
                metadata_op: 12,
            },
            partition_op,
        };
        let decoded =
            CompleteConsumerGroupRevocationRequest::decode_from(&completion(13).to_bytes())
                .unwrap();
        assert_eq!(
            (decoded.stream_id, decoded.topic_id, decoded.partition_id),
            (WireIdentifier::numeric(3), WireIdentifier::numeric(4), 6)
        );
        assert_eq!(
            (decoded.installation, decoded.partition_op),
            (completion(13).installation, 13)
        );

        let mut trailing = completion(13).to_bytes().to_vec();
        trailing.push(0);
        for (body, rule) in [
            (trailing, "a trailing byte"),
            (completion(0).to_bytes().to_vec(), "partition op 0"),
        ] {
            assert!(
                matches!(
                    CompleteConsumerGroupRevocationRequest::decode_from(&body),
                    Err(iggy_binary_protocol::WireError::Validation(_))
                ),
                "{rule}"
            );
        }
    }

    /// Clients 7 and 9 join "events" of `routed_catalog` in slots 0 and 1,
    /// both in session 1, and leave the three handovers undone.
    fn two_member_group() -> StreamsInner {
        let mut inner = routed_catalog();
        create_counted_group(&mut inner, 1, 1, "billing");
        join(&mut inner, 1, 1, ROUTED_GROUP, ROUTED_CLIENT);
        join(&mut inner, 1, 1, ROUTED_GROUP, JOINING_CLIENT);
        inner
    }

    fn handed_over(
        inner: &StreamsInner,
        partition_id: u32,
        member_id: Option<u32>,
        actor_user_id: Option<u32>,
    ) -> AppliedChange {
        AppliedChange::new(
            &WireMetadataChange::ConsumerGroupPartitionHandedOver(WirePartitionHandedOverBody {
                topic: inner.topic_key(1, 1).unwrap(),
                group_id: ROUTED_GROUP,
                partition_id,
                member_id,
            }),
            actor_user_id,
        )
    }

    #[test]
    fn given_two_members_in_one_session_when_completing_handovers_should_install_and_name_each_new_owner()
     {
        let mut inner = two_member_group();
        let transitions: Vec<_> = inner.pending_revocations.values().copied().collect();
        let mut records = Vec::new();
        for transition in transitions {
            inner.apply_context.metadata_op += 1;
            let reply = StateHandler::apply(
                &CompleteConsumerGroupRevocationRequest {
                    stream_id: WireIdentifier::numeric(1),
                    topic_id: WireIdentifier::numeric(1),
                    partition_id: transition.partition_id,
                    installation: transition.installation,
                    partition_op: 1,
                },
                &mut inner,
                IggyTimestamp::now(),
            );
            records.extend(reply.changes);
        }

        // The members share their session, so only the client id tells them apart.
        assert_eq!(
            records,
            [
                handed_over(&inner, 0, Some(0), None),
                handed_over(&inner, 1, Some(0), None),
                handed_over(&inner, 2, Some(1), None),
            ]
        );
        let group = &inner.items[1].topics[1].consumer_groups[&u64::from(ROUTED_GROUP)];
        assert_eq!(group.generation, 5, "two joins and three completions");
        let owned: Vec<_> = group
            .members
            .iter()
            .map(|(_, member)| (member.client_id, member.partitions.clone()))
            .collect();
        assert_eq!(
            owned,
            [(ROUTED_CLIENT, vec![0, 1]), (JOINING_CLIENT, vec![2])]
        );
    }

    /// In its new session the client owns nothing, so the member that kept a
    /// partition takes the one above the fair share of one each.
    #[test]
    fn given_an_owner_in_a_new_session_when_refreshing_should_report_its_partitions_and_hand_them_over()
     {
        let mut inner = two_member_group();
        complete_pending_revocations(&mut inner);
        inner.apply_context.metadata_op += 1;

        let reply = StateHandler::apply(
            &RefreshConsumerGroupSessionRequest {
                client_id: ROUTED_CLIENT,
                session: 2,
                actor_user_id: Some(4),
            },
            &mut inner,
            IggyTimestamp::now(),
        );

        assert_eq!(
            reply.changes,
            [
                handed_over(&inner, 0, None, Some(4)),
                handed_over(&inner, 1, None, Some(4)),
            ]
        );
        let targets: Vec<_> = inner
            .pending_revocations
            .values()
            .map(|transition| {
                let owner = transition.installation.owner;
                (transition.partition_id, owner.client_id, owner.session)
            })
            .collect();
        assert_eq!(targets, [(0, ROUTED_CLIENT, 2), (1, JOINING_CLIENT, 1)]);
    }
}
