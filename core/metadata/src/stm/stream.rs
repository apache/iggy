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

//! The streams state machine: streams, topics, partitions and their consumer
//! groups, with the pending deletes, the shadow and cluster state, and the
//! segment list that share its snapshot.

use crate::stm::cluster::{ClusterState, node_mask};
use crate::stm::cluster::{MoveRecord, MoveSubject, StoredConfiguration, group_configuration};
use crate::stm::consumer_group::{
    CONSUMER_GROUP_SNAPSHOT_FIELDS, CompleteConsumerGroupRevocationRequest, ConsumerGroup,
    ConsumerGroupMemberSnapshot, ConsumerGroupOwnershipTransition, ConsumerGroupSnapshot,
    CreateConsumerGroupRequest, JoinConsumerGroupRequest, LeaveConsumerGroupRequest,
    RefreshConsumerGroupSessionRequest, RemoveConsumerGroupMemberRequest,
    RemoveConsumerGroupMembersRequest,
};
use crate::stm::id_slab::IdSlab;
use crate::stm::lifecycle::{
    CompleteLifecycleRequest, LifecycleIntent, LifecycleIntentsEncoder, LifecycleScope,
};
use crate::stm::partition_directory::PartitionDirectory;
use crate::stm::result::{
    ApplyReply, CreateTopicResult, ManageClusterResult, TruncatePartitionResult,
};
use crate::stm::segment::StreamSegmentRef;
use crate::stm::shadow::{
    RetiredOrigin, ShadowStream, ShadowTopic, ShadowTopicRequest, is_shadow_stream_name,
};
use crate::stm::snapshot::{
    FillSnapshot, MetadataCapture, SnapshotError, Snapshotable, encode_array_len, encode_map_len,
    encode_value,
};
use crate::stm::stamped_slab::StampedSlab;
use crate::stm::walk::{Directed, range_after, slice_after};
use crate::stm::{ApplyContext, StateHandler};
use crate::{collect_handlers, define_state, impl_fill_restore};
use ahash::{AHashMap, AHashSet};
use bytes::{BufMut, Bytes, BytesMut};
use consensus::{ConfigurationError, GroupConfiguration, ReplicaSet, ReplicaSetError};
use iggy_binary_protocol::codec::{WireDecode, WireEncode, read_u32_le, read_u64_le};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::primitives::partition_history::{ConsumerGroupOwner, PartitionContext};
use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use iggy_binary_protocol::requests::cluster::{
    BindClusterNodeRequest, ManageClusterResolvedRequest, ReportClusterTransitionRequest,
    WireMovePartition,
};
use iggy_binary_protocol::requests::consumer_groups::DeleteConsumerGroupRequest;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsWithAssignmentsRequest, DeletePartitionsRequest,
};
use iggy_binary_protocol::requests::streams::{
    CreateStreamRequest, DeleteStreamRequest, RewrapStreamKeysRequest, UpdateStreamResolvedRequest,
};
use iggy_binary_protocol::requests::system::{RetireGeoOriginRequest, RetirementDebt};
use iggy_binary_protocol::requests::topics::{
    CreateTopicWithAssignmentsRequest, DeleteTopicRequest, UpdateTopicResolvedRequest,
};
use iggy_binary_protocol::responses::consumer_groups::consumer_group_response::ConsumerGroupResponse;
use iggy_binary_protocol::{WireIdentifier, WireName};
use iggy_common::{
    IggyTimestamp, NodeStats, NodeStatsSample, PartitionStats, ResourceOptions, StorageIncarnation,
    StreamStats, TopicCreateOptions, TopicResolvedOptions, TopicStats, TopicType,
    fix_options_by_mode,
};
use serde::{Deserialize, Serialize};
use server_common::sharding::{IggyNamespace, MAX_PARTITIONS, MAX_STREAMS};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

mod groups;
mod handlers;
mod lookups;
pub use lookups::{GeoLinkHolder, LinkedShadowSource};
mod partition_queries;
mod replication;
#[cfg(any(test, feature = "simulator"))]
mod seeding;

pub(crate) use handlers::{
    FixedTopic, PatchError, add_partitions, committed_topic_options, create_topic, patched_options,
    public_reply_options,
};

/// Partition changes the feed in `StreamsInner` keeps. A reader that falls
/// further behind rebuilds from the tree, which a commit of this many changes
/// costs anyway.
pub const RECENT_PARTITION_CHANGES_RETAINED: usize = 65_536;

/// Partition snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionSnapshot {
    /// Partition id within its topic.
    pub id: usize,
    /// Consensus group that replicates the partition.
    pub consensus_group_id: u64,
    /// When the partition was created.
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
    /// `#[serde(default)]` so older snapshots restore at 0, the configuration
    /// a static roster derives.
    #[serde(default)]
    pub configuration_epoch: u64,
    /// The disk of each member in member order. Empty at epoch 0.
    #[serde(default)]
    pub incarnations: Vec<StorageIncarnation>,
    /// `#[serde(default)]` so older snapshots restore at 0. Read only past
    /// epoch 0.
    #[serde(default)]
    pub epoch_view: u32,
    /// `#[serde(default)]` so older snapshots restore with no move.
    #[serde(default)]
    pub transition: Option<u64>,
    /// `#[serde(default)]` so older snapshots restore as never trimmed at 0.
    /// Left out while unset, so a build without the field still reads the
    /// partition: only a field at the end can be.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub first_offset_deleted: bool,
}

/// A committed partition of a topic.
#[derive(Debug, Clone)]
pub struct Partition {
    /// Partition id within its topic.
    pub id: usize,
    /// Consensus group that replicates the partition.
    pub consensus_group_id: u64,
    /// When the partition was created.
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
    /// `0` alone does not say whether offset 0 was trimmed, see
    /// [`Self::delete_watermark`].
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
    /// The configuration epoch of `members`. 0 until the first move, the
    /// configuration a static roster derives.
    pub configuration_epoch: u64,
    /// The disk of each member in member order. Empty at epoch 0.
    pub incarnations: Vec<StorageIncarnation>,
    /// The view the configuration at `configuration_epoch` started in. Read
    /// only past epoch 0, where `created_view` no longer seeds the primary.
    pub epoch_view: u32,
    /// The move of this partition in progress, by operation id.
    pub transition: Option<u64>,
    /// A truncate removed offset 0 and nothing above it, which
    /// `deleted_up_to_offset` cannot say.
    pub first_offset_deleted: bool,
}

impl Partition {
    /// The last trimmed offset, `None` while nothing was trimmed.
    #[must_use]
    pub const fn delete_watermark(&self) -> Option<u64> {
        if self.deleted_up_to_offset > 0 || self.first_offset_deleted {
            Some(self.deleted_up_to_offset)
        } else {
            None
        }
    }

    /// A partition that every node stores, with nothing trimmed and no
    /// retirement debt.
    #[cfg(any(test, feature = "simulator"))]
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
            configuration_epoch: 0,
            incarnations: Vec::new(),
            epoch_view: 0,
            transition: None,
            first_offset_deleted: false,
        }
    }

    /// Earliest offset allowed across a migration even when a consumer delays local trimming.
    #[must_use]
    pub const fn migration_start_offset(&self) -> u64 {
        match self.delete_watermark() {
            None => 0,
            Some(last) => last.saturating_add(1),
        }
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

    /// The voter configuration of this partition in a cluster of `nodes`
    /// nodes.
    ///
    /// # Errors
    /// If `nodes` names no replica set, or the stored configuration is one no
    /// group can run.
    pub fn configuration(&self, nodes: u8) -> Result<GroupConfiguration, ConfigurationError> {
        let members = match self.members {
            Some(members) => members,
            None => ReplicaSet::new(&(0..nodes).collect::<Vec<u8>>())
                .map_err(ConfigurationError::Members)?,
        };
        group_configuration(self.configuration_epoch, members, &self.incarnations)
    }

    /// The view the current configuration started in, which seeds its
    /// primary.
    #[must_use]
    pub const fn view_floor(&self) -> u32 {
        if self.configuration_epoch == 0 {
            self.created_view
        } else {
            self.epoch_view
        }
    }

    /// Whether only a client that routes by configuration epoch may use the
    /// partition: it moved, or a move of it started. A target can serve
    /// before this node's metadata publishes its epoch, never before the move.
    #[must_use]
    pub const fn requires_epoch_routes(&self) -> bool {
        self.configuration_epoch != 0 || self.transition.is_some()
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
    /// Partitions with fewer in-sync replicas than members.
    pub under_replicated: usize,
    /// Partitions that cannot commit: fewer in-sync replicas than a write
    /// quorum, or, with the primary down, fewer live members than a view
    /// change needs.
    pub below_write_quorum: usize,
}

/// When each committed partition, by namespace, incarnation and configuration
/// epoch, was first found without a report, kept by the metadata primary from
/// one [`Streams::partition_replication`] pass to the next. The epoch keeps a
/// partition that moved from inheriting the timestamp of its prior epoch, which
/// would raise a false alarm before its new primary reports.
#[derive(Debug, Default)]
struct UnreportedPartitions {
    since: AHashMap<(u64, u64, u64), Instant>,
    /// The last pass's entries this pass has not found without a report yet.
    /// The end of the pass drops the rest, of partitions deleted or reported.
    previous: AHashMap<(u64, u64, u64), Instant>,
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
    factor: Option<u32>,
    assignments: &[CreatedPartitionAssignment],
) -> Option<Vec<Option<ReplicaSet>>> {
    let factor = factor.map_or(0, |factor| factor as usize);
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
            configuration_epoch: snapshot.configuration_epoch,
            incarnations: snapshot.incarnations,
            epoch_view: snapshot.epoch_view,
            transition: snapshot.transition,
            first_offset_deleted: snapshot.first_offset_deleted,
        })
    }
}

/// Committed partitions counted the ways placement reads them, so it needs no
/// walk. Rebuilt on restore.
#[derive(Debug, Clone, Default)]
pub(crate) struct PlacementIndex {
    /// Partitions without a member list, by created view.
    pub(crate) created_views: BTreeMap<u32, u64>,
    /// Partitions with a member list, by the node their view floor names.
    pub(crate) created_primaries: BTreeMap<u8, u64>,
    /// Partitions with a member list, once for every node storing them.
    pub(crate) stored_replicas: BTreeMap<u8, u64>,
    member_masks: BTreeMap<u32, u64>,
    pub(crate) layout_revision: u64,
    pub(crate) feasibility: crate::placement_plan::LayoutCache,
    /// Every committed partition.
    pub(crate) partitions: usize,
    /// The highest consensus group of a partition inserted since the last
    /// rebuild. A removal keeps it, so no group of a committed partition is
    /// assigned again.
    pub(crate) highest_consensus_group_id: u64,
}

impl PlacementIndex {
    pub(crate) fn build(items: &IdSlab<Arc<Stream>>) -> Self {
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

    #[cfg(test)]
    pub(crate) fn layouts(&self, static_roster: u32) -> impl ExactSizeIterator<Item = u32> {
        self.member_masks
            .keys()
            .map(move |&mask| if mask == 0 { static_roster } else { mask })
    }

    pub(crate) fn layouts_from(&self, first: u32) -> impl Iterator<Item = u32> {
        self.member_masks.range(first..).map(|(&mask, _)| mask)
    }

    fn insert(&mut self, partition: &Partition) {
        self.partitions += 1;
        self.highest_consensus_group_id = self
            .highest_consensus_group_id
            .max(partition.consensus_group_id);
        let mask = partition
            .members
            .map_or(0, |members| node_mask(members.nodes()));
        let count = self.member_masks.entry(mask).or_default();
        if *count == 0 {
            self.layout_revision = self.layout_revision.wrapping_add(1);
        }
        *count += 1;
        let Some(members) = partition.members else {
            *self
                .created_views
                .entry(partition.view_floor())
                .or_default() += 1;
            return;
        };
        if let Some(primary) = primary_of(Some(members), partition.view_floor(), members.len()) {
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
                    let _: Option<u64> = counts.remove(key);
                }
            }
        }
        self.partitions = self.partitions.saturating_sub(1);
        decrement(
            &mut self.member_masks,
            &partition
                .members
                .map_or(0, |members| node_mask(members.nodes())),
        );
        let Some(members) = partition.members else {
            decrement(&mut self.created_views, &partition.view_floor());
            return;
        };
        if let Some(primary) = primary_of(Some(members), partition.view_floor(), members.len()) {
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
    pub(crate) fn build(items: &IdSlab<Arc<Stream>>) -> Self {
        let mut counts = Self::default();
        for (_, topic) in items.iter().flat_map(|(_, stream)| stream.topics.iter()) {
            counts.topics += 1;
            counts.consumer_groups += topic.consumer_groups.len();
        }
        counts
    }

    const fn remove_topic(&mut self, topic: &Topic) {
        self.topics = self.topics.saturating_sub(1);
        self.consumer_groups = self
            .consumer_groups
            .saturating_sub(topic.consumer_groups.len());
    }
}

/// Committed resources of every kind, counted without a walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceCounts {
    /// Committed streams.
    pub streams: usize,
    /// Committed topics.
    pub topics: usize,
    /// Committed partitions.
    pub partitions: usize,
    /// Committed consumer groups.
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
    /// Size of the stored messages in bytes.
    pub size_bytes: u64,
    /// Number of stored messages.
    pub messages_count: u64,
    /// Number of segments.
    pub segments_count: u32,
}

/// Topic snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicSnapshot {
    /// Topic id within its stream.
    pub id: usize,
    /// Topic name, unique within its stream.
    pub name: String,
    /// When the topic was created.
    pub created_at: IggyTimestamp,
    /// Topic totals, see [`StatsSnapshot`].
    pub stats: StatsSnapshot,
    /// The topic's partitions, in id order.
    pub partitions: Vec<PartitionSnapshot>,
    // `round_robin_counter` is intentionally NOT snapshotted. It is a local
    // load-balancing hint advanced on the `Balanced`-send read path (outside
    // the replicated apply), so each replica's value drifts independently;
    // persisting it would make the snapshot diverge per replica. Restored to 0.
    /// The topic's consumer groups by group id, in id order.
    #[serde(default)]
    pub consumer_groups: Vec<(u64, ConsumerGroupSnapshot)>,
    /// Id that the next consumer group create takes, see
    /// [`Topic::next_consumer_group_id`].
    #[serde(default)]
    pub next_consumer_group_id: u64,
    /// The topic's stored options, see [`Topic::options`].
    #[serde(default)]
    pub options: ResourceOptions,
    /// See [`Topic::consumer_group_catalog_op`].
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

/// A committed topic of a stream, with its partitions and consumer groups.
#[derive(Debug, Clone)]
pub struct Topic {
    /// Topic id within its stream.
    pub id: usize,
    /// Topic name, unique within its stream.
    pub name: Arc<str>,
    /// When the topic was created.
    pub created_at: IggyTimestamp,
    /// The client's explicit keys plus the defaults derived at admission, the
    /// single source of truth for the topic's settings. `partitions_count` is
    /// never stored here, the partitions vec is the authority. Replace it
    /// through [`Topic::set_options`] so `resolved` follows.
    pub options: ResourceOptions,
    /// Typed view of `options`, rebuilt whenever they change. Not persisted.
    pub resolved: TopicResolvedOptions,

    /// Topic totals, one `Arc` for both left-right buffers (see
    /// [`StatsRegistry`]).
    pub stats: Arc<TopicStats>,
    /// The topic's partitions. Ids ascend over the vector.
    pub partitions: Vec<Partition>,
    /// Position of the next partition that a `Balanced` send picks. Local to
    /// this node and not snapshotted.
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
    /// The partition-plane offset key is a `u32`. The counter may reach
    /// one past its maximum, at which point creation refuses new groups.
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
    /// A topic with no partitions or consumer groups and default options. Its
    /// totals roll up into `stream_stats`.
    #[cfg(any(test, feature = "simulator"))]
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

    pub(crate) fn effective_replication_factor(
        &self,
        original_nodes: Option<usize>,
    ) -> Option<u32> {
        TopicCreateOptions::from_resource_options(&self.options)
            .replication_factor
            .or_else(|| original_nodes.and_then(|nodes| u32::try_from(nodes).ok()))
    }

    /// Replace the stored options and rebuild the typed view from them, with
    /// the durability that the topic's mode fixes.
    pub fn set_options(&mut self, mut options: ResourceOptions) {
        self.resolved =
            fix_options_by_mode(&mut options, self.shadow.map(|shadow| shadow.geo_mode));
        self.options = options;
    }

    /// Whether the topic is a geo topic.
    #[must_use]
    pub fn is_geo(&self) -> bool {
        self.resolved.topic_type == TopicType::Geo
    }

    /// Whether the deletes of removed incarnations leave the objects of the
    /// topic's partitions alone. The objects of a geo topic that places its
    /// batches wait for the topic's tombstone, because its peers read them,
    /// and a shadow topic that reads its peer's store keeps none in this
    /// cluster's store. A geo topic in the `geo_link` mode and a linked
    /// shadow topic tier their own logs into this cluster's store, where no
    /// peer reads them, so their objects go with the incarnation.
    #[must_use]
    pub fn skips_object_deletes(&self) -> bool {
        (self.is_geo() && !self.resolved.runtime.geo_link_origin)
            || self.shadow.is_some_and(|shadow| !shadow.is_linked())
    }

    /// Whether the topic of a linked shadow topic tiers in the peer, as far
    /// as this cluster learned. A shadow topic tiers only once it does.
    #[must_use]
    pub fn origin_tiers(&self) -> bool {
        self.resolved.tiered_storage || self.shadow.is_some_and(|shadow| shadow.origin_tiers)
    }

    /// Whether every partition of the topic carries one incarnation, the
    /// revision of its first partition. The peers address the partitions of
    /// a geo topic in any mode under one incarnation: in its store, in its
    /// positions, and in the fence of the reads of a link. A shadow topic
    /// keeps the same shape. Neither deletes a partition, so no partition id
    /// comes back under it.
    #[must_use]
    pub fn shares_one_incarnation(&self) -> bool {
        self.is_geo() || self.shadow.is_some()
    }

    /// The incarnation under which the peers address every partition of the
    /// topic, see [`Self::shares_one_incarnation`]. `None` for a topic whose
    /// partitions carry revisions of their own, and for one without any.
    #[must_use]
    pub fn incarnation(&self) -> Option<u64> {
        self.shares_one_incarnation()
            .then(|| self.partitions.first().map(|first| first.created_revision))
            .flatten()
    }

    pub(crate) fn rebalance_consumer_groups(&mut self, metadata_op: u64, timestamp: IggyTimestamp) {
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "partition and member counts fit `u32`, and a group id passes `u32::MAX` only \
                  after about 4 billion creates on one topic, which \
                  `Topic::next_consumer_group_id` calls unreachable in practice"
    )]
    #[expect(
        clippy::expect_used,
        clippy::missing_panics_doc,
        reason = "`unknown` is a valid name, so the fallback cannot panic"
    )]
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
    /// Stream id.
    pub id: usize,
    /// Stream name, unique among streams.
    pub name: String,
    /// When the stream was created.
    pub created_at: IggyTimestamp,
    /// Stream totals, see [`StatsSnapshot`].
    pub stats: StatsSnapshot,
    /// The stream's topics by topic id.
    pub topics: Vec<(usize, TopicSnapshot)>,
    /// The stream's stored options.
    #[serde(default)]
    pub options: ResourceOptions,
    /// Metadata op that created this stream incarnation. A reused stream id
    /// gets a new value, so per-stream key material never carries over.
    pub created_op: u64,
    /// The peer stream that a shadow stream holds the geo topics of.
    #[serde(default)]
    pub shadow: Option<ShadowStream>,
}

/// A committed stream with its topics.
#[derive(Debug)]
pub struct Stream {
    /// Stream id.
    pub id: usize,
    /// Stream name, unique among streams.
    pub name: Arc<str>,
    /// When the stream was created.
    pub created_at: IggyTimestamp,
    /// The stream's stored options.
    pub options: ResourceOptions,
    /// Metadata op that created this stream incarnation.
    pub created_op: u64,
    /// The peer stream whose geo topics this shadow stream holds. `None` for
    /// a stream of this cluster.
    pub shadow: Option<ShadowStream>,

    /// Stream totals, one `Arc` for both left-right buffers (see
    /// [`StatsRegistry`]).
    pub stats: Arc<StreamStats>,
    /// The stream's topics by topic id.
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
    /// A stream with no topics and default options.
    #[cfg(any(test, feature = "simulator"))]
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

    /// The topics after `after` in creation order, newest first when
    /// `descending`. The key of a topic is `(created_at micros, topic id)`.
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
    pub(crate) fn with_stats(
        name: Arc<str>,
        created_at: IggyTimestamp,
        stats: Arc<StreamStats>,
    ) -> Self {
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
    /// Whether any mounted partition has committed producer history on this node.
    #[must_use]
    pub fn has_producers(&self) -> bool {
        lock_entries(&self.partitions)
            .values()
            .any(|entry| entry.stats.has_producers())
    }

    /// The partitions this node hears about but does not store.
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
        lock_entries(&self.streams)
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
        lock_entries(&self.topics)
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
        lock_entries(&self.partitions)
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
        lock_entries(&self.partitions)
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
    fn remove_stream(&self, id: usize, committed_stream: &Stream) {
        for (topic_id, topic) in &committed_stream.topics {
            let partition_ids: Vec<usize> = topic
                .partitions
                .iter()
                .map(|partition| partition.id)
                .collect();
            self.remove_topic(id, topic_id, &partition_ids);
        }
        let stream = lock_entries(&self.streams).remove(&id);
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
        let topic = lock_entries(&self.topics).remove(&(stream_id, topic_id));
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
            let mut entries = lock_entries(&self.partitions);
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
            let _: bool = live_streams.insert(*stream_key);
            for (topic_key, topic) in &stream.topics {
                let _: bool = live_topics.insert((*stream_key, *topic_key));
                for partition in &topic.partitions {
                    let _: Option<u64> = live_partitions.insert(
                        (*stream_key, *topic_key, partition.id),
                        partition.created_revision,
                    );
                }
            }
        }
        lock_entries(&self.streams).retain(|id, _| live_streams.contains(id));
        lock_entries(&self.topics).retain(|key, _| live_topics.contains(key));
        // Zeroing is the other half of the eviction, exactly as in
        // [`Self::remove_partitions`]: a stale incarnation still mounted holds
        // the same `Arc`, and its `ConfirmRemove` rolls those counters back
        // through it. `rebuild_parent_totals` runs right after this and counts
        // only survivors, so an entry dropped full leaves that later rollback
        // to come out of a live sibling's totals.
        let dropped: Vec<Arc<PartitionStats>> = {
            let mut entries = lock_entries(&self.partitions);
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
        let entries = lock_entries(&self.partitions);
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

/// Locks one map of the registry.
#[expect(
    clippy::expect_used,
    reason = "no code under a registry guard panics, so the mutex is never poisoned"
)]
fn lock_entries<T>(entries: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    entries.lock().expect("stats registry mutex poisoned")
}

define_state! {
    Streams {
        pub(crate) index: AHashMap<Arc<str>, usize>,
        /// Each stream sits behind an `Arc`, so a checkpoint capture copies
        /// pointers. Change a stream only through `StampedSlab::make_mut`,
        /// which copies it while a capture still shares it and records the op
        /// that a checkpoint finds the change by.
        pub items: StampedSlab<Stream>,
        /// Monotonic counter bumped by every commit that creates, removes or
        /// truncates partitions, by the final consumer group delete, and by a
        /// few ownership and lifecycle commits. Each new partition takes it as
        /// `Partition::created_revision`, which peers compare as the partition
        /// incarnation, so no bump may move or go away. Readers of
        /// `recent_partition_changes` use it as their cursor. Deterministic
        /// across replicas: same ops, same order.
        pub revision: u64,
        /// Changes with the set of partition incarnations, never with a
        /// truncation. Keys the caches that the retirement sweep builds from
        /// that set.
        pub namespace_revision: u64,
        /// Newest op that recorded a retirement debt. Rebuilt on restore.
        pub(crate) retirement_debt_revision: u64,
        /// Debts the newest commits recorded, so a debt reader absorbs only new
        /// ones without a walk. A restore starts it empty.
        pub(crate) recent_retirement_debts: RecentRetirementDebts,
        /// Open lifecycle intents, by the metadata op that began each one.
        pub lifecycle_intents: BTreeMap<u64, LifecycleIntent>,
        /// The keys of `lifecycle_intents` ordered by stream and topic, so a
        /// blocker query visits only its own scope. Rebuilt on restore.
        pub(crate) lifecycle_scopes: BTreeSet<LifecycleScope>,
        /// The context of the intent a `CompleteLifecycle` is finishing, so its
        /// delete records name the request and the requester.
        pub(crate) finalizing_lifecycle: Option<ApplyContext>,
        /// Set while a `ShadowTopic` op applies, the one writer of shadow
        /// streams.
        pub(crate) shadow_write: bool,
        /// The geo peers that never return, by origin name.
        pub retired_origins: BTreeMap<String, RetiredOrigin>,
        /// The membership revision, the admission operations and their requests.
        pub cluster: ClusterState,
        /// The clusters whose geo topics a recovery restored, kept after
        /// those topics are gone.
        pub predecessors: BTreeSet<u128>,
        /// The revision that the last origin recovery of this cluster ended
        /// at. A geo topic above it was created since, not restored.
        pub restored_revision: Option<u64>,
        /// Rebuilt after membership changes and restore; ticks visit only open transitions.
        pub(crate) pending_revocations: BTreeMap<(usize, usize, u64, usize), ConsumerGroupOwnershipTransition>,
        /// Locations are (stream, topic, group, member); never persisted.
        pub(crate) consumer_group_members: AHashMap<u128, Vec<(usize, usize, u64, usize)>>,
        pub(crate) placement_index: PlacementIndex,
        pub(crate) catalog_counts: CatalogCounts,
        /// Partition changes of the newest commits, so placement and the
        /// reconcilers catch up without a walk. A restore starts it empty.
        pub(crate) recent_partition_changes: RecentPartitionChanges,
        /// Shared aggregate stats, one `Arc` per stream/topic across both
        /// left-right buffers (see `StatsRegistry`). Not snapshotted -- rebuilt
        /// as streams/topics restore.
        pub stats_registry: Arc<StatsRegistry>,
        /// `(created_at micros, stream id)` of every stream, so a page in
        /// creation order seeks by key. Never persisted, rebuilt on restore.
        pub(crate) created_index: BTreeSet<(u64, usize)>,
        /// The first offset each voter reports still holding after local
        /// retention, by partition incarnation. The metadata primary reads it
        /// to raise the deletion floor to the prefix every voter dropped. Never
        /// persisted: voters repeat the report on each retention pass.
        pub retention_starts: crate::stm::retention_floor::RetentionStarts,
    }
}

impl StreamsInner {
    /// Highest metadata op applied to this state machine directly or via a
    /// restored snapshot.
    #[must_use]
    pub const fn last_applied_op(&self) -> u64 {
        if self.apply_context.metadata_op >= self.installed_snapshot_op {
            self.apply_context.metadata_op
        } else {
            self.installed_snapshot_op
        }
    }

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
    /// The commit created the partition.
    Created,
    /// The commit removed the partition.
    Removed,
    /// The commit applied a truncate to the partition, see
    /// [`TruncatePartitionRequest`].
    Truncated,
    /// A consumer group of the partition's topic was deleted, so the group's
    /// offsets on the partition are now dead.
    ConsumerGroupDeleted,
    /// The partition's topic turned tiered storage on, so every replica of
    /// the partition starts its chain file.
    TieringEnabled,
    /// The partition's geo topic switched between `geo` and `geo_tiered`, so
    /// the replica that leads the partition writes its next sends the other
    /// way.
    GeoModeSwitched,
    /// A move named another voter configuration for the partition.
    Reconfigured,
}

/// One partition change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionChange {
    /// The partition.
    pub namespace: IggyNamespace,
    /// The partition incarnation, its [`Partition::created_revision`].
    pub created_revision: u64,
    /// What the commit did.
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
    /// Stream of the partition.
    pub stream_id: WireIdentifier,
    /// Topic of the partition.
    pub topic_id: WireIdentifier,
    /// Partition to truncate.
    pub partition_id: u32,
    /// The resolved inclusive offset. Unmarked client requests use zero for an empty result.
    pub up_to_offset: u64,
    /// The owner resolved a client delete to a sealed segment ending at zero.
    /// Apply requires a history guard and offset zero when set. Older
    /// journal entries omit this marker and retain their original meaning.
    pub delete_first_offset: bool,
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
            + usize::from(self.delete_first_offset)
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        buf.put_u32_le(self.partition_id);
        buf.put_u64_le(self.up_to_offset);
        if let Some(created_revision) = self.expected_history {
            buf.put_u64_le(created_revision);
        }
        if self.delete_first_offset {
            buf.put_u8(1);
        }
    }
}

impl WireDecode for TruncatePartitionRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let (stream_id, mut pos) = WireIdentifier::decode(buf)?;
        let (topic_id, n) = WireIdentifier::decode(&buf[pos..])?;
        pos += n;
        let partition_id = read_u32_le(buf, pos)?;
        pos += 4;
        let up_to_offset = read_u64_le(buf, pos)?;
        pos += 8;
        // Both suffixes are optional. A one-byte marker alone decodes so
        // apply can reject an unguarded first-offset request consistently.
        let (expected_history, delete_first_offset) = match &buf[pos..] {
            [] => (None, false),
            [1] => (None, true),
            history if history.len() == size_of::<u64>() => (Some(read_u64_le(history, 0)?), false),
            [history @ .., 1] if history.len() == size_of::<u64>() => {
                (Some(read_u64_le(history, 0)?), true)
            }
            _ => {
                return Err(iggy_binary_protocol::WireError::Validation(
                    "invalid truncate suffix".into(),
                ));
            }
        };
        Ok((
            Self {
                stream_id,
                topic_id,
                partition_id,
                up_to_offset,
                delete_first_offset,
                expected_history,
            },
            buf.len(),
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
        let (namespace, created_revision, skips_object_deletes, floor_advanced) = {
            let Some(stream_id) = state.resolve_stream_id(&self.stream_id) else {
                return ApplyReply::err(TruncatePartitionResult::StreamNotFound);
            };
            // Retention names the incarnation it decided for, and the server
            // sends it as no client.
            let from_retention = self.expected_history.is_some()
                && state.apply_context.client_id == consensus::RESERVED_CLIENT_ID;
            if !from_retention && state.refuses_shadow_write(stream_id) {
                return ApplyReply::err(TruncatePartitionResult::ShadowStreamReadOnly);
            }
            let Some(topic_id) = state.resolve_topic_id(stream_id, &self.topic_id) else {
                return ApplyReply::err(TruncatePartitionResult::TopicNotFound);
            };
            if state.lifecycle_blocks(stream_id, Some(topic_id)) {
                return ApplyReply::err(iggy_common::IggyError::LifecycleBusy.as_code());
            }

            let Some(committed_stream) = state.items.get(stream_id) else {
                return ApplyReply::err(TruncatePartitionResult::StreamNotFound);
            };
            let Some(committed_topic) = committed_stream.topics.get(topic_id) else {
                return ApplyReply::err(TruncatePartitionResult::TopicNotFound);
            };
            let skips_object_deletes = committed_topic.skips_object_deletes();
            let Some(index) =
                partition_position(&committed_topic.partitions, self.partition_id as usize)
            else {
                return ApplyReply::err(TruncatePartitionResult::PartitionNotFound);
            };
            let committed_partition = &committed_topic.partitions[index];
            if self.delete_first_offset
                && (self.up_to_offset != 0 || self.expected_history.is_none())
            {
                return ApplyReply::err(iggy_common::IggyError::InvalidCommand.as_code());
            }
            if self.expected_history.is_some_and(|created_revision| {
                created_revision != committed_partition.created_revision
            }) {
                return ApplyReply::err(TruncatePartitionResult::HistoryChanged);
            }
            let namespace = IggyNamespace::new(stream_id, topic_id, committed_partition.id);
            let created_revision = committed_partition.created_revision;
            // Monotonic within the resolved history. A legacy client zero
            // remains a no-op when replayed, so only retention or a marked
            // first-offset delete moves an empty watermark.
            let floor_advanced = self.up_to_offset > committed_partition.deleted_up_to_offset
                || ((from_retention || self.delete_first_offset)
                    && committed_partition.delete_watermark().is_none());
            if floor_advanced
                && let Some(partition) = state
                    .items
                    .make_mut(stream_id, state.apply_context.metadata_op)
                    .and_then(|stream| stream.topics.get_mut(topic_id))
                    .and_then(|topic| topic.partitions.get_mut(index))
            {
                partition.deleted_up_to_offset = self.up_to_offset;
                partition.first_offset_deleted = self.up_to_offset == 0;
            }
            (
                namespace,
                created_revision,
                skips_object_deletes,
                floor_advanced,
            )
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
        // The committed floor now covers the voters' reported starts, so their
        // cross-voter scratch has served its purpose. A later retention pass
        // rebuilds it if the voters trim further.
        if floor_advanced {
            state
                .retention_starts
                .forget(namespace.inner(), created_revision);
        }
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
        ReportClusterTransition,
    }
    internal { RefreshConsumerGroupSession, RemoveConsumerGroupMembers, RecordRetirementDebt, BindMigrationLog }
}

/// The committed metadata log that identifies this cluster during migration.
#[derive(Debug, Clone)]
pub struct BindMigrationLogRequest(Option<u128>);

impl StateHandler for BindMigrationLogRequest {
    type State = StreamsInner;
    fn apply(&self, state: &mut StreamsInner, _: IggyTimestamp) -> ApplyReply {
        let migration = &mut state.cluster.migration;
        migration.local_cluster = if migration.is_empty() || migration.local_cluster == self.0 {
            self.0
        } else {
            None
        };
        ApplyReply::default()
    }
}

impl Streams {
    /// Bind migration commands to the log that owns the committed prepare.
    ///
    /// # Errors
    /// Returns an error when this shard cannot write metadata.
    pub fn bind_migration_log(&self, log_id: Option<u128>) -> Result<(), iggy_common::IggyError> {
        if self.read(|state| state.cluster.migration.local_cluster == log_id) {
            return Ok(());
        }
        self.inner
            .try_apply(StreamsCommand::BindMigrationLog(
                BindMigrationLogRequest(log_id),
                IggyTimestamp::default(),
                ApplyContext::default(),
            ))
            .map_err(|_| iggy_common::IggyError::InvalidConfiguration)
    }
}

/// The retirement debts of one committed `FinalizeSession`. Never decoded from
/// the wire: the op body carries them.
#[derive(Debug, Clone)]
pub struct RecordRetirementDebtRequest {
    pub(crate) debts: Vec<RetirementDebt>,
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
                .make_mut(namespace.stream_id(), state.apply_context.metadata_op)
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
    /// Committed streams, topics, partitions and consumer groups, read from
    /// the counts that the applies keep.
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
            let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
            if let Some(operation_id) = partition.transition {
                self.cluster
                    .abandon_move(operation_id, self.apply_context.metadata_op);
            }
            self.cluster
                .migration
                .retire_partition(namespace.inner(), partition.created_revision);
            self.retention_starts
                .forget(namespace.inner(), partition.created_revision);
            self.recent_partition_changes.push(
                self.revision,
                PartitionChange {
                    namespace,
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

    /// The partition `movement` names with its committed configuration. A
    /// partition without a member list is stored by the static roster nodes,
    /// in ascending order.
    pub(crate) fn move_subject(
        &self,
        movement: &WireMovePartition,
        static_roster: u32,
    ) -> Result<MoveSubject, ManageClusterResult> {
        let stream_id =
            usize::try_from(movement.stream_id).map_err(|_| ManageClusterResult::StreamNotFound)?;
        let topic_id =
            usize::try_from(movement.topic_id).map_err(|_| ManageClusterResult::TopicNotFound)?;
        let partition_id = usize::try_from(movement.partition_id)
            .map_err(|_| ManageClusterResult::PartitionNotFound)?;
        let topic = self
            .items
            .get(stream_id)
            .ok_or(ManageClusterResult::StreamNotFound)?
            .topics
            .get(topic_id)
            .ok_or(ManageClusterResult::TopicNotFound)?;
        let partition = find_partition(&topic.partitions, partition_id)
            .ok_or(ManageClusterResult::PartitionNotFound)?;
        let namespace = IggyNamespace::try_new(stream_id, topic_id, partition_id)
            .ok_or(ManageClusterResult::PartitionNotFound)?;
        if self.lifecycle_holds_partition(stream_id, topic_id, partition_id) {
            return Err(ManageClusterResult::LifecycleBusy);
        }
        let members = partition.members.map_or_else(
            || {
                (0..CLUSTER_NODE_SLOTS)
                    .filter(|node| static_roster & (1 << node) != 0)
                    .collect()
            },
            |members| members.nodes().to_vec(),
        );
        Ok(MoveSubject {
            namespace,
            partition_incarnation: partition.created_revision,
            source: StoredConfiguration {
                epoch: partition.configuration_epoch,
                members,
                incarnations: partition.incarnations.clone(),
            },
            transition: partition.transition,
        })
    }

    /// Whether incarnation `partition_incarnation` of `namespace` is
    /// committed.
    pub(crate) fn holds_partition(
        &self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
    ) -> bool {
        self.committed_partition(namespace)
            .is_some_and(|partition| partition.created_revision == partition_incarnation)
    }

    /// The move in progress of incarnation `partition_incarnation` of
    /// `namespace`.
    pub fn partition_transition(
        &self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
    ) -> Option<u64> {
        self.committed_partition(namespace)
            .filter(|partition| partition.created_revision == partition_incarnation)
            .and_then(|partition| partition.transition)
    }

    /// Names the move in progress of incarnation `partition_incarnation` of
    /// `namespace`, or none.
    pub(crate) fn set_partition_transition(
        &mut self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        transition: Option<u64>,
    ) {
        if let Some(partition) = self.committed_partition_mut(namespace, partition_incarnation) {
            partition.transition = transition;
        }
    }

    /// Names `configuration`, started in `epoch_view`, as the voters of
    /// incarnation `partition_incarnation` of `namespace`, then bumps
    /// `revision` for the change feed.
    pub(crate) fn reconfigure_partition(
        &mut self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        configuration: &StoredConfiguration,
        epoch_view: u32,
        transition: Option<u64>,
    ) {
        let Ok(members) = ReplicaSet::new(&configuration.members) else {
            return;
        };
        let Some(partition) = self.committed_partition_mut(namespace, partition_incarnation) else {
            return;
        };
        let before = partition.clone();
        partition.members = Some(members);
        partition.configuration_epoch = configuration.epoch;
        partition
            .incarnations
            .clone_from(&configuration.incarnations);
        partition.epoch_view = epoch_view;
        partition.transition = transition;
        let after = partition.clone();
        let skips_object_deletes = self
            .items
            .get(namespace.stream_id())
            .and_then(|stream| stream.topics.get(namespace.topic_id()))
            .is_some_and(Topic::skips_object_deletes);
        self.placement_index.remove(&before);
        self.placement_index.insert(&after);
        self.retention_starts
            .forget(namespace.inner(), partition_incarnation);
        self.revision = self.revision.wrapping_add(1);
        self.recent_partition_changes.push(
            self.revision,
            PartitionChange {
                namespace,
                created_revision: partition_incarnation,
                kind: PartitionChangeKind::Reconfigured,
                skips_object_deletes,
            },
        );
    }

    /// The current partition at this namespace, including its creation revision.
    #[must_use]
    pub fn committed_partition(&self, namespace: IggyNamespace) -> Option<&Partition> {
        let topic = self
            .items
            .get(namespace.stream_id())?
            .topics
            .get(namespace.topic_id())?;
        find_partition(&topic.partitions, namespace.partition_id())
    }

    /// Read first: `make_mut` copies a stream that a checkpoint capture
    /// shares.
    fn committed_partition_mut(
        &mut self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
    ) -> Option<&mut Partition> {
        if !self.holds_partition(namespace, partition_incarnation) {
            return None;
        }
        self.items
            .make_mut(namespace.stream_id(), self.apply_context.metadata_op)?
            .topics
            .get_mut(namespace.topic_id())
            .and_then(|topic| find_partition_mut(&mut topic.partitions, namespace.partition_id()))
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

/// What a route lookup reads from committed metadata, under one guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedRoute {
    /// The `created_revision` of the partition, which a recreated partition
    /// changes.
    pub incarnation: u64,
    /// The partition count of the topic, as `GetTopic` reports it.
    pub partitions_count: usize,
    /// See [`Partition::requires_epoch_routes`].
    pub requires_epoch_routes: bool,
}

/// The route a node that stores no copy of a partition answers: the committed
/// members and epoch, with the view the group's primary last reported in that
/// epoch, or the view the epoch started in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacementRoute {
    /// The nodes storing the partition, `None` for one created before
    /// replication factors, which every node stores.
    pub members: Option<ReplicaSet>,
    /// The committed configuration epoch of the partition.
    pub configuration_epoch: u64,
    /// The view of the group in that epoch, from which the primary follows.
    pub view: u32,
}

/// Metadata identity for a consumer operation, independent of unrelated groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollMetadata {
    created_revision: u64,
    group: Option<(u64, u64)>,
    client_id: u128,
}

impl PollMetadata {
    /// The context of a request admitted at `metadata_op`: the partition
    /// incarnation and the owner generation, `0` without a group.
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

    /// The client this metadata was resolved for.
    #[must_use]
    pub const fn client_id(&self) -> u128 {
        self.client_id
    }

    /// Whether `created_revision` names the partition incarnation this
    /// metadata was resolved against.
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

    /// Whether the committed state still resolves the same poll metadata for
    /// `namespace`.
    #[must_use]
    pub fn is_valid(&self, streams: &Streams, namespace: IggyNamespace) -> bool {
        streams
            .poll_metadata(namespace, self.group.map(|(id, _)| id), self.client_id)
            .as_ref()
            == Some(self)
    }

    /// Whether the committed state still resolves the same consumer offset
    /// metadata for `namespace`.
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
    /// The client can poll the partition.
    Pollable {
        /// The partition.
        namespace: IggyNamespace,
        /// The metadata that the poll is checked against.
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

/// Snapshot representation for the Streams state machine.
///
/// Serialized-form invariant (see [`crate::stm::snapshot::MetadataSnapshot`]):
/// `items` and the nested `topics` / `consumer_groups` / `partitions` stay ordered
/// `Vec`s, so two replicas with the same state write the same bytes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StreamsSnapshot {
    /// The streams by stream id.
    pub items: Vec<(usize, StreamSnapshot)>,
    /// `#[serde(default)]` so older snapshots restore at revision 0.
    #[serde(default)]
    pub revision: u64,
    /// See [`StreamsInner::namespace_revision`].
    pub namespace_revision: u64,
    /// See [`StreamsInner::lifecycle_intents`].
    pub lifecycle_intents: BTreeMap<u64, LifecycleIntent>,
    /// `#[serde(default)]` so older snapshots restore with no retired origin.
    #[serde(default)]
    pub retired_origins: BTreeMap<String, RetiredOrigin>,
    /// `#[serde(default)]` so a version 21 snapshot restores with no admission.
    #[serde(default)]
    pub cluster: ClusterState,
    /// The segment files that hold the streams, oldest first. The streams
    /// are in `items` or in these files, never in both.
    ///
    /// `#[serde(default)]` because a section of format 21 or 22 ends ahead of
    /// this list. Its streams are in `items`, which is what an empty list says.
    #[serde(default)]
    pub segments: Vec<StreamSegmentRef>,
    /// The clusters whose geo topics a recovery restored, kept after those
    /// topics are gone.
    ///
    /// `#[serde(default)]` because a section of an earlier format ends ahead
    /// of it.
    #[serde(default)]
    pub predecessors: BTreeSet<u128>,
    /// The revision that the last origin recovery ended at, `None` without
    /// one and in a section of an earlier format. Left out while unset, as
    /// [`PartitionSnapshot::first_offset_deleted`] is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_revision: Option<u64>,
}

#[cfg(any(test, feature = "simulator"))]
impl StreamsSnapshot {
    /// This section with the totals of each stream and topic at zero. A
    /// checkpoint reads the totals while it encodes, so two snapshots of one
    /// commit can differ in them.
    #[must_use]
    pub(crate) fn without_stats(mut self) -> Self {
        const NO_STATS: (u64, u64, u32) = (0, 0, 0);
        for (_, stream) in &mut self.items {
            stream.stats = NO_STATS.into();
            for (_, topic) in &mut stream.topics {
                topic.stats = NO_STATS.into();
            }
        }
        self
    }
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
    pub(crate) segments: Vec<StreamSegmentRef>,
    predecessors: BTreeSet<u128>,
    restored_revision: Option<u64>,
}

impl StreamsInner {
    #[must_use]
    pub(crate) fn capture(&self) -> StreamsCapture {
        StreamsCapture {
            items: self
                .items
                .iter()
                .map(|(stream_id, stream)| (stream_id, Arc::clone(stream)))
                .collect(),
            ..self.capture_root()
        }
    }

    /// The section without its streams, as a root holds it. The streams of
    /// that root are in segment files, see [`Self::changes`].
    fn capture_root(&self) -> StreamsCapture {
        StreamsCapture {
            items: Vec::new(),
            revision: self.revision,
            namespace_revision: self.namespace_revision,
            lifecycle_intents: self.lifecycle_intents.clone(),
            retired_origins: self.retired_origins.clone(),
            cluster: self.cluster.clone(),
            segments: Vec::new(),
            predecessors: self.predecessors.clone(),
            restored_revision: self.restored_revision,
        }
    }

    /// The streams that a checkpoint writes to its segment files, ascending
    /// by id. With a `floor` they are the streams of [`Self::written_after`].
    /// Without one they are every stream, and no entry is `None`.
    pub(crate) fn changes(&self, floor: Option<u64>) -> Vec<(usize, Option<Arc<Stream>>)> {
        floor.map_or_else(
            || {
                self.items
                    .iter()
                    .map(|(stream_id, stream)| (stream_id, Some(Arc::clone(stream))))
                    .collect()
            },
            |floor| self.written_after(floor),
        )
    }

    /// The streams that a commit above `floor` wrote, ascending by id, with
    /// `None` for a stream that is gone.
    pub(crate) fn written_after(&self, floor: u64) -> Vec<(usize, Option<Arc<Stream>>)> {
        self.items
            .written_after(floor)
            .map(|(stream_id, stream)| (stream_id, stream.cloned()))
            .collect()
    }
}

impl Streams {
    #[must_use]
    pub(crate) fn capture(&self) -> StreamsCapture {
        self.inner.read(StreamsInner::capture)
    }
}

/// The length of the msgpack array a [`StreamsSnapshot`] encodes as without
/// a restored revision.
const STREAMS_SNAPSHOT_FIELDS: usize = 8;
/// The length of the msgpack array a [`StreamSnapshot`] encodes as.
const STREAM_SNAPSHOT_FIELDS: usize = 8;
/// The length of the msgpack array a [`TopicSnapshot`] encodes as.
const TOPIC_SNAPSHOT_FIELDS: usize = 12;
/// The length of the msgpack array a key with its value encodes as.
const KEYED_FIELDS: usize = 2;

/// Writes what the derived `Serialize` of [`StreamsSnapshot`] writes for a
/// [`StreamsCapture`], one step at a time: the array headers, the steps of
/// each stream (see [`StreamSteps`]), the revisions, the steps of
/// [`LifecycleIntentsEncoder`], then the retired origins, the cluster
/// membership, the segment list, the predecessors and the restored revision.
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
    /// One entry for each segment file, so the last step writes them whole.
    segments: Vec<StreamSegmentRef>,
    predecessors: BTreeSet<u128>,
    restored_revision: Option<u64>,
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
            segments: capture.segments,
            predecessors: capture.predecessors,
            restored_revision: capture.restored_revision,
            headers_written: false,
        }
    }
}

impl StreamsEncoder {
    /// Append the next step to `out` and return whether steps remain.
    pub(crate) fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        if !self.headers_written {
            let restored = usize::from(self.restored_revision.is_some());
            encode_array_len(out, STREAMS_SNAPSHOT_FIELDS + restored)?;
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
            self.stream = Some(StreamSteps::begin(out, stream_id, stream)?);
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
        encode_value(out, &self.segments)?;
        encode_value(out, &self.predecessors)?;
        if let Some(restored_revision) = self.restored_revision {
            encode_value(out, &restored_revision)?;
        }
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
pub(crate) struct StreamSteps {
    stream: Arc<Stream>,
    next: StreamStep,
}

impl StreamSteps {
    /// Start the entry of `stream` in [`StreamsSnapshot::items`]: its key, then
    /// the steps of the stream.
    pub(crate) fn begin(
        out: &mut Vec<u8>,
        stream_id: usize,
        stream: Arc<Stream>,
    ) -> Result<Self, SnapshotError> {
        encode_array_len(out, KEYED_FIELDS)?;
        encode_value(out, &stream_id)?;
        Ok(Self {
            stream,
            next: StreamStep::Head,
        })
    }

    /// Append the next step to `out` and return whether steps remain.
    pub(crate) fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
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
            } => encode_member_step(out, stream, topic_id, group_id, key)?,
            StreamStep::Assignment {
                topic_id,
                group_id,
                after,
            } => encode_assignment_step(out, stream, topic_id, group_id, after)?,
        };
        Ok(true)
    }
}

/// The [`StreamStep::Member`] step: the first member of the group from `key`
/// on, or the header of the group's assignments.
fn encode_member_step(
    out: &mut Vec<u8>,
    stream: &Stream,
    topic_id: usize,
    group_id: u64,
    key: usize,
) -> Result<StreamStep, SnapshotError> {
    let group = captured_group(stream, topic_id, group_id)?;
    if let Some((member_key, member)) = group.members.iter_from(key).next() {
        let member = ConsumerGroupMemberSnapshot::from(member);
        encode_value(out, &(member_key, member))?;
        Ok(StreamStep::Member {
            topic_id,
            group_id,
            key: member_key + 1,
        })
    } else {
        encode_map_len(out, group.assignments.len())?;
        Ok(StreamStep::Assignment {
            topic_id,
            group_id,
            after: None,
        })
    }
}

/// The [`StreamStep::Assignment`] step: the first assignment of the group
/// after partition `after`, or the step after the group.
fn encode_assignment_step(
    out: &mut Vec<u8>,
    stream: &Stream,
    topic_id: usize,
    group_id: u64,
    after: Option<usize>,
) -> Result<StreamStep, SnapshotError> {
    let group = captured_group(stream, topic_id, group_id)?;
    if let Some((partition_id, assignment)) = first_after(&group.assignments, after) {
        encode_value(out, partition_id)?;
        encode_value(out, assignment)?;
        Ok(StreamStep::Assignment {
            topic_id,
            group_id,
            after: Some(*partition_id),
        })
    } else {
        Ok(StreamStep::Group {
            topic_id,
            after: Some(group_id),
        })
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
            configuration_epoch: partition.configuration_epoch,
            incarnations: partition.incarnations.clone(),
            epoch_view: partition.epoch_view,
            transition: partition.transition,
            first_offset_deleted: partition.first_offset_deleted,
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
            segments: capture.segments,
            predecessors: capture.predecessors,
            restored_revision: capture.restored_revision,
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
        snapshot.validate_segments_folded()?;
        snapshot.validate_stream_keys()?;
        snapshot.validate_ownership_history(u64::MAX)?;
        snapshot.validate_partition_members()?;
        snapshot.validate_partition_order()?;
        snapshot.cluster.validate()?;
        snapshot.validate_activation_inventory()?;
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
    /// A restore takes its streams from `items` and never opens a listed
    /// file, so the files must be folded into `items` first.
    pub(crate) const fn validate_segments_folded(&self) -> Result<(), SnapshotError> {
        if self.segments.is_empty() {
            Ok(())
        } else {
            Err(SnapshotError::InvalidState(
                "the root needs its segment files",
            ))
        }
    }

    /// A restore sizes the stream slab by its highest key, so a key that no
    /// stream can hold must not reach it.
    pub(crate) fn validate_stream_keys(&self) -> Result<(), SnapshotError> {
        let admitted = self
            .items
            .iter()
            .all(|(stream_key, _)| admits_slab_key(*stream_key, MAX_STREAMS));
        if admitted {
            Ok(())
        } else {
            Err(SnapshotError::InvalidState(
                "a stream key is past the stream limit",
            ))
        }
    }

    pub(crate) fn validate_partition_members(&self) -> Result<(), SnapshotError> {
        let valid = self
            .items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .flat_map(|(_, topic)| topic.partitions.iter())
            .all(|partition| {
                let derived =
                    partition.configuration_epoch == 0 && partition.incarnations.is_empty();
                if partition.members.is_empty() {
                    return derived;
                }
                // Releases before moves never checked the order of an epoch 0
                // member list, so a restore must not either.
                ReplicaSet::new(&partition.members).is_ok_and(|members| {
                    derived
                        || group_configuration(
                            partition.configuration_epoch,
                            members,
                            &partition.incarnations,
                        )
                        .is_ok()
                })
            });
        if valid {
            Ok(())
        } else {
            Err(SnapshotError::InvalidState(
                "partition member list or configuration is one no group can run",
            ))
        }
    }

    /// Each partition names the move in progress that names it back, and
    /// nothing else.
    pub(crate) fn validate_partition_moves(&self) -> Result<(), SnapshotError> {
        let mut named = BTreeSet::new();
        for (stream_id, stream) in &self.items {
            for (topic_id, topic) in &stream.topics {
                for partition in &topic.partitions {
                    let Some(operation_id) = partition.transition else {
                        continue;
                    };
                    let namespace = IggyNamespace::try_new(*stream_id, *topic_id, partition.id)
                        .map(|namespace| namespace.inner());
                    let names_back = self
                        .cluster
                        .move_record(operation_id)
                        .is_some_and(|record| {
                            record.is_active()
                                && Some(record.namespace) == namespace
                                && record.partition_incarnation == partition.created_revision
                        });
                    if !names_back || !named.insert(operation_id) {
                        return Err(SnapshotError::InvalidState(
                            "partition names a move that does not name it",
                        ));
                    }
                }
            }
        }
        let unnamed = self
            .cluster
            .moves
            .values()
            .any(|record| record.is_active() && !named.contains(&record.operation_id));
        if unnamed {
            return Err(SnapshotError::InvalidState(
                "move in progress names no partition",
            ));
        }
        Ok(())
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
                let topic = Self::topic_from_snapshot(topic_snap, topic_stats);
                let _: Option<usize> = topic_index.insert(topic.name.clone(), topic_slab_key);
                let _: bool =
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

            let _: Option<usize> = index.insert(stream_name, slab_key);
            stream_entries.push((slab_key, Arc::new(stream)));
        }

        let items: StampedSlab<Stream> = stream_entries.into_iter().collect();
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
            predecessors: snapshot.predecessors,
            restored_revision: snapshot.restored_revision,
            // Recomputed from the restored groups just below.
            pending_revocations: BTreeMap::new(),
            consumer_group_members: AHashMap::new(),
            placement_index,
            catalog_counts,
            recent_partition_changes: RecentPartitionChanges::after(snapshot.revision),
            // Rebuilt from the voters' periodic reports after a restore.
            retention_starts: crate::stm::retention_floor::RetentionStarts::default(),
            installed_snapshot_op: 0,
            last_result: None,
            apply_context: ApplyContext::default(),
            stats_registry,
        };
        // Older snapshots stored the original wire spelling. Replay
        // canonicalizes it when applying the admission.
        for admission in inner.cluster.admissions.values_mut() {
            if let Some(target) = admission.endpoint.replica_target() {
                admission.endpoint.ip = target.host().to_string();
            }
        }
        inner.recompute_consumer_group_metadata();
        inner
    }

    /// The topic that `topic_snap` describes, counting into `topic_stats`.
    #[expect(
        clippy::expect_used,
        reason = "every restore runs `StreamsSnapshot::validate_partition_members` first: \
                  `Snapshotable::from_snapshot` itself, and the state transfer through \
                  `MetadataSnapshot::validate`"
    )]
    fn topic_from_snapshot(topic_snap: TopicSnapshot, topic_stats: Arc<TopicStats>) -> Topic {
        let topic_name: Arc<str> = Arc::from(topic_snap.name.as_str());
        let mut options = topic_snap.options;
        let resolved = fix_options_by_mode(
            &mut options,
            topic_snap.shadow.map(|shadow| shadow.geo_mode),
        );
        Topic {
            id: topic_snap.id,
            name: topic_name,
            created_at: topic_snap.created_at,
            resolved,
            options,
            stats: topic_stats,
            partitions: topic_snap
                .partitions
                .into_iter()
                .map(|partition| {
                    Partition::try_from(partition)
                        .expect("StreamsSnapshot::validate_partition_members runs before restore")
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
        }
    }
}

impl_fill_restore!(Streams, streams);

impl FillSnapshot<MetadataCapture> for Streams {
    fn fill_snapshot(&self, capture: &mut MetadataCapture) -> Result<(), SnapshotError> {
        // One read, so the root, the changes and the count belong to the same
        // commit.
        let (root, changes, stream_count) = self.inner.read(|inner| {
            (
                inner.capture_root(),
                inner.changes(capture.floor),
                inner.items.len(),
            )
        });
        if !root.cluster.released_disks.is_empty() {
            capture.version = super::snapshot::RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION;
        } else if !root.cluster.migration.is_empty() {
            capture.version = super::snapshot::MIGRATION_SNAPSHOT_FORMAT_VERSION;
        } else if root.cluster.activation.requires_activated_snapshot() {
            capture.version = super::snapshot::ACTIVATED_SNAPSHOT_FORMAT_VERSION;
        } else if !root.cluster.moves.is_empty() || !root.cluster.metadata_transitions.is_empty() {
            capture.version = super::snapshot::MOVEMENT_SNAPSHOT_FORMAT_VERSION;
        }
        capture.streams = Some(root);
        capture.changes = changes;
        capture.stream_count = stream_count;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
