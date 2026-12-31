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

//! The replicated placement operations: evacuations, redistributions,
//! replacements and maintenance windows, and the partition moves they start
//! one coordinator step at a time.

use crate::stm::cluster::{ClusterState, MovePhase, cluster_history_limit, node_mask};
use crate::stm::result::{ManageClusterResult, ReportClusterTransitionResult};
use crate::stm::snapshot::SnapshotError;
use crate::stm::stream::{Partition, StreamsInner, find_partition};
use iggy_binary_protocol::namespace::PACKED_NAMESPACE_MAX;
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::requests::cluster::{
    WireClusterAction, WireMovePartition, WirePlacementStep, WirePromoteMetadataVoters,
};
use iggy_common::StorageIncarnation;
use serde::{Deserialize, Serialize};
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, BTreeSet};
use std::mem;

/// Most moves one placement operation keeps in flight, so one operation
/// never floods the cluster with copies.
pub const MAX_PLACEMENT_MOVES_IN_FLIGHT: usize = 4;

/// One evacuation, redistribution, replacement or maintenance window. Its
/// id is the metadata op that created it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementRecord {
    /// The metadata op that created the operation, its key in
    /// [`ClusterState::placements`].
    pub operation_id: u64,
    /// The request identity that created the operation.
    pub request_id: u128,
    /// The static roster the request resolved, which stores every partition
    /// without a member list.
    pub static_roster: u32,
    /// What the operation does.
    pub kind: PlacementKind,
    /// Where the operation stands.
    pub phase: PlacementPhase,
    /// The metadata op of the record's last change. A coordinator step names
    /// it, so a step planned against an older record never applies.
    pub revision: u64,
    /// The moves the operation started that may still run, by operation id.
    pub inflight: BTreeSet<u64>,
    /// Moves the operation started.
    pub moves_started: u64,
    /// Started moves that a settle step counted as completed.
    pub moves_completed: u64,
    /// Started moves that a settle step counted as abandoned, because their
    /// partition was deleted.
    pub moves_abandoned: u64,
    /// The prepare timestamp of the op that created the operation, in
    /// microseconds.
    pub created_at_us: u64,
}

/// What a placement operation does with the partition copies of its nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlacementKind {
    /// Move every copy off `node`, then retire the disk `incarnation`.
    Evacuate {
        /// The node that leaves.
        node: u8,
        /// The disk of `node` that the operation retires.
        incarnation: StorageIncarnation,
    },
    /// Spread copies onto `nodes`, in ascending order.
    Redistribute {
        /// The nodes that receive copies.
        nodes: Vec<u8>,
    },
    /// Move every copy of `node` to `spare`.
    Replace {
        /// The node that leaves.
        node: u8,
        /// The disk of `node` that the operation retires.
        incarnation: StorageIncarnation,
        /// The node that takes every copy of `node`.
        spare: u8,
    },
    /// Drain the primary duties of `node` until cancelled.
    Maintain {
        /// The node that gives up its primary duties.
        node: u8,
    },
}

/// Where a placement operation stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlacementPhase {
    /// Waits until the metadata voters hold every node of `include` and no
    /// node of `exclude`.
    AwaitingMetadataMembership {
        /// Bit `n` for each node that must become a metadata voter.
        include: u32,
        /// Bit `n` for each node that must leave the metadata voters.
        exclude: u32,
    },
    /// Copies move, at most [`MAX_PLACEMENT_MOVES_IN_FLIGHT`] at a time.
    Moving,
    /// The maintenance window is open until a cancellation closes it.
    Maintaining,
    /// Every copy the operation moves is in place, and a leaving node no
    /// longer votes in the metadata group.
    Completed,
    /// A cancellation stopped the operation. The moves it started run on.
    Cancelled,
}

/// One committed partition group as a placement reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementGroup {
    pub(crate) configuration_epoch: u64,
    pub(crate) namespace: IggyNamespace,
    pub(crate) partition_incarnation: u64,
    /// Node ids in member order, the static roster for a partition without a
    /// member list.
    pub members: Vec<u8>,
    pub(crate) transition: Option<u64>,
    /// A create or delete still holds the partition.
    pub busy: bool,
}

/// Where a walk of the partition groups stands: a stream, a topic and the
/// index of a partition in its topic. Partition ids ascend over the index, so
/// the walk keeps namespace order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GroupPosition {
    stream_id: usize,
    topic_id: usize,
    index: usize,
}

/// What a settle step changes on a placement record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementSettlement {
    /// Finished moves the record drops, each with whether it was abandoned.
    pub finished: Vec<(u64, bool)>,
    pub(crate) phase: PlacementPhase,
}

impl PlacementRecord {
    /// Whether the operation still changes the cluster.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.phase.is_active()
    }
}

impl PlacementPhase {
    /// Whether an operation in this phase still changes the cluster: false
    /// once it completed or was cancelled.
    #[must_use]
    pub const fn is_active(self) -> bool {
        !matches!(self, Self::Completed | Self::Cancelled)
    }
}

impl PlacementKind {
    /// Bit `n` for each node the operation acts on.
    #[must_use]
    pub fn subject_nodes(&self) -> u32 {
        match self {
            Self::Evacuate { node, .. } | Self::Maintain { node } => node_mask(&[*node]),
            Self::Redistribute { nodes } => node_mask(nodes),
            Self::Replace { node, spare, .. } => node_mask(&[*node, *spare]),
        }
    }

    /// The node a reply names: the node that leaves or rests, or the first
    /// new node.
    #[must_use]
    pub fn subject_node(&self) -> u8 {
        match self {
            Self::Evacuate { node, .. } | Self::Replace { node, .. } | Self::Maintain { node } => {
                *node
            }
            Self::Redistribute { nodes } => nodes.first().copied().unwrap_or_default(),
        }
    }

    /// The node whose copies all move away.
    #[must_use]
    pub const fn leaving_node(&self) -> Option<u8> {
        match self {
            Self::Evacuate { node, .. } | Self::Replace { node, .. } => Some(*node),
            Self::Redistribute { .. } | Self::Maintain { .. } => None,
        }
    }

    /// The node that leaves and the disk the operation retires, for an
    /// evacuation or a replacement.
    #[must_use]
    pub const fn leaving_disk(&self) -> Option<(u8, StorageIncarnation)> {
        match *self {
            Self::Evacuate { node, incarnation }
            | Self::Replace {
                node, incarnation, ..
            } => Some((node, incarnation)),
            Self::Redistribute { .. } | Self::Maintain { .. } => None,
        }
    }

    /// A redistribution waits for its new nodes to vote, a replacement of a
    /// voter for its spare to vote, before any copy moves.
    fn first_phase(&self, voters: u32) -> PlacementPhase {
        match self {
            Self::Evacuate { .. } => PlacementPhase::Moving,
            Self::Replace { node, spare, .. } => {
                if voters & node_mask(&[*node]) != 0 && voters & node_mask(&[*spare]) == 0 {
                    PlacementPhase::AwaitingMetadataMembership {
                        include: node_mask(&[*spare]),
                        exclude: 0,
                    }
                } else {
                    PlacementPhase::Moving
                }
            }
            Self::Redistribute { nodes } => {
                let include = node_mask(nodes);
                if include & !voters == 0 {
                    PlacementPhase::Moving
                } else {
                    PlacementPhase::AwaitingMetadataMembership {
                        include,
                        exclude: 0,
                    }
                }
            }
            Self::Maintain { .. } => PlacementPhase::Maintaining,
        }
    }

    /// A node that leaves the metadata voters does so last, once it stores
    /// no copy.
    fn after_moving(&self, voters: u32) -> PlacementPhase {
        match self.leaving_node() {
            Some(node) if voters & node_mask(&[node]) != 0 => {
                PlacementPhase::AwaitingMetadataMembership {
                    include: 0,
                    exclude: node_mask(&[node]),
                }
            }
            _ => PlacementPhase::Completed,
        }
    }
}

impl ClusterState {
    /// The placement operation `operation_id`, `None` when it is unknown or
    /// was dropped from a full history.
    #[must_use]
    pub fn placement(&self, operation_id: u64) -> Option<&PlacementRecord> {
        self.placements.get(&operation_id)
    }

    /// The placement operations still changing the cluster, oldest first.
    pub fn active_placements(&self) -> impl Iterator<Item = &PlacementRecord> {
        self.placements.values().filter(|record| record.is_active())
    }

    /// The metadata voters, which the metadata membership operations
    /// change. Until one does, the static roster votes.
    #[must_use]
    pub fn metadata_voters(&self, static_roster: u32) -> u32 {
        self.metadata_configuration()
            .map_or(static_roster, |configuration| {
                node_mask(&configuration.members)
            })
    }

    /// Nodes in maintenance, leaving placement, or departing the metadata voter set take no new copies or primary duties.
    #[must_use]
    pub fn draining_nodes(&self) -> u32 {
        self.outgoing_nodes() | self.maintained_nodes()
    }

    /// Nodes that take over no store duty: each leaves its placement, or the
    /// metadata voters once the open transition cuts.
    pub(crate) fn outgoing_nodes(&self) -> u32 {
        self.leaving_nodes() | self.departing_voters()
    }

    /// Bit `n` for each metadata voter that the open voter change removes.
    #[must_use]
    pub fn departing_voters(&self) -> u32 {
        self.metadata_transition().map_or(0, |transition| {
            node_mask(&transition.source.members) & !node_mask(&transition.target.members)
        })
    }

    /// Bit `n` for each node slot that a completed evacuation or replacement
    /// released. The static roster mask still sets such a slot, so a reader of
    /// the live roster clears these bits, as `taken_slots` does.
    #[must_use]
    pub fn released_slots(&self) -> u32 {
        self.placements
            .values()
            .filter(|record| record.phase == PlacementPhase::Completed)
            .filter_map(|record| record.kind.leaving_node())
            .fold(0, |slots, node| slots | node_mask(&[node]))
    }

    /// Bit `n` for each node an active evacuation or replacement empties.
    #[must_use]
    pub fn leaving_nodes(&self) -> u32 {
        self.active_placements()
            .filter_map(|record| record.kind.leaving_node())
            .fold(0, |nodes, node| nodes | node_mask(&[node]))
    }

    /// Bit `n` for each node in an open maintenance window.
    #[must_use]
    pub fn maintained_nodes(&self) -> u32 {
        self.active_placements()
            .filter_map(|record| match record.kind {
                PlacementKind::Maintain { node } => Some(node_mask(&[node])),
                PlacementKind::Evacuate { .. }
                | PlacementKind::Redistribute { .. }
                | PlacementKind::Replace { .. } => None,
            })
            .fold(0, |nodes, node| nodes | node)
    }

    /// Metadata voters with a recorded disk can receive partition copies.
    #[must_use]
    pub fn storage_nodes(&self, static_roster: u32) -> u32 {
        let voters = self.metadata_voters(static_roster);
        (0..CLUSTER_NODE_SLOTS)
            .filter(|node| {
                voters & node_mask(&[*node]) != 0
                    && self.storage_incarnation(*node, static_roster).is_some()
            })
            .fold(0, |nodes, node| nodes | node_mask(&[node]))
    }

    /// Start the placement operation `action` names.
    pub(crate) fn start_placement(
        &mut self,
        request_id: u128,
        action: &WireClusterAction,
        static_roster: u32,
        partitions: &StreamsInner,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        // A node already under an operation refuses before anything about it
        // is checked, whatever else is wrong with the request.
        let subjects = match action {
            WireClusterAction::EvacuateNode { node } | WireClusterAction::MaintainNode { node } => {
                node_mask(&[*node])
            }
            WireClusterAction::RedistributeNodes { nodes } => node_mask(nodes),
            WireClusterAction::ReplaceNode { node, spare } => node_mask(&[*node, *spare]),
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::CancelAdmission { .. }
            | WireClusterAction::CancelOperation { .. }
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::ActivateRelease { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::PromoteMetadataVoters(_)
            | WireClusterAction::RemoveMetadataVoter { .. }
            | WireClusterAction::ImportCatalog(_) => 0,
        };
        if self
            .active_placements()
            .any(|record| record.kind.subject_nodes() & subjects != 0)
        {
            return Err(ManageClusterResult::OperationActive);
        }
        let kind = self.placement_kind(action, static_roster, partitions)?;
        if self.placements.len() >= cluster_history_limit() {
            let oldest = self
                .oldest_prunable_placement()
                .ok_or(ManageClusterResult::HistoryFull)?;
            let _: Option<PlacementRecord> = self.placements.remove(&oldest);
            self.requests
                .retain(|_, record| record.operation_id != oldest);
        }
        let phase = kind.first_phase(self.metadata_voters(static_roster));
        let _: Option<PlacementRecord> = self.placements.insert(
            metadata_op,
            PlacementRecord {
                operation_id: metadata_op,
                request_id,
                static_roster,
                kind,
                phase,
                revision: metadata_op,
                inflight: BTreeSet::new(),
                moves_started: 0,
                moves_completed: 0,
                moves_abandoned: 0,
                created_at_us: now_us,
            },
        );
        Ok(metadata_op)
    }

    /// Stop the placement operation `operation_id` from starting more moves.
    /// The moves it started run on, and a maintenance window closes.
    pub(crate) fn cancel_placement(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
    ) -> Result<u64, ManageClusterResult> {
        let record = self
            .placements
            .get_mut(&operation_id)
            .ok_or(ManageClusterResult::OperationNotFound)?;
        if !record.is_active() {
            return Err(ManageClusterResult::OperationFinished);
        }
        record.phase = PlacementPhase::Cancelled;
        record.revision = metadata_op;
        Ok(operation_id)
    }

    pub(crate) fn validate_placements(&self) -> Result<(), SnapshotError> {
        let mut active_subjects = 0u32;
        for (operation_id, record) in &self.placements {
            let subjects = record.kind.subject_nodes();
            let sorted = match &record.kind {
                PlacementKind::Redistribute { nodes } => {
                    !nodes.is_empty() && nodes.windows(2).all(|pair| pair[0] < pair[1])
                }
                PlacementKind::Evacuate { .. }
                | PlacementKind::Replace { .. }
                | PlacementKind::Maintain { .. } => true,
            };
            if *operation_id != record.operation_id
                || record.revision > self.revision
                || record.operation_id > record.revision
                || record.inflight.len() > MAX_PLACEMENT_MOVES_IN_FLIGHT
                || !sorted
                || self.admissions.contains_key(operation_id)
                || self.moves.contains_key(operation_id)
                || (record.is_active() && active_subjects & subjects != 0)
            {
                return Err(SnapshotError::InvalidState(
                    "cluster placement record contradicts itself",
                ));
            }
            if record.is_active() {
                active_subjects |= subjects;
            }
        }
        Ok(())
    }

    fn placement_kind(
        &self,
        action: &WireClusterAction,
        static_roster: u32,
        partitions: &StreamsInner,
    ) -> Result<PlacementKind, ManageClusterResult> {
        let recorded_disk = |node: u8| {
            if !self.is_member(node, static_roster) {
                return Err(ManageClusterResult::NodeUnknown);
            }
            self.storage_incarnation(node, static_roster)
                .ok_or(ManageClusterResult::NodeStorageUnknown)
        };
        match action {
            WireClusterAction::EvacuateNode { node } => Ok(PlacementKind::Evacuate {
                node: *node,
                incarnation: recorded_disk(*node)?,
            }),
            WireClusterAction::RedistributeNodes { nodes } => {
                if nodes.is_empty() || !nodes.windows(2).all(|pair| pair[0] < pair[1]) {
                    return Err(ManageClusterResult::InvalidCommand);
                }
                for node in nodes {
                    let _: StorageIncarnation = recorded_disk(*node)?;
                }
                Ok(PlacementKind::Redistribute {
                    nodes: nodes.clone(),
                })
            }
            WireClusterAction::ReplaceNode { node, spare } => {
                if node == spare {
                    return Err(ManageClusterResult::InvalidCommand);
                }
                let incarnation = recorded_disk(*node)?;
                let _: StorageIncarnation = recorded_disk(*spare)?;
                if partitions
                    .copies_per_node(static_roster)
                    .get(usize::from(*spare))
                    .is_some_and(|count| *count != 0)
                {
                    return Err(ManageClusterResult::SpareInUse);
                }
                Ok(PlacementKind::Replace {
                    node: *node,
                    incarnation,
                    spare: *spare,
                })
            }
            WireClusterAction::MaintainNode { node } => {
                if !self.is_member(*node, static_roster) {
                    return Err(ManageClusterResult::NodeUnknown);
                }
                Ok(PlacementKind::Maintain { node: *node })
            }
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::CancelAdmission { .. }
            | WireClusterAction::CancelOperation { .. }
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::ActivateRelease { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::PromoteMetadataVoters(_)
            | WireClusterAction::RemoveMetadataVoter { .. }
            | WireClusterAction::ImportCatalog(_) => Err(ManageClusterResult::InvalidCommand),
        }
    }

    /// The oldest finished placement no reader needs. The newest completed
    /// evacuation or replacement of a node stays, the receipt that its disk
    /// may go.
    fn oldest_prunable_placement(&self) -> Option<u64> {
        let receipts: BTreeMap<u8, u64> = self
            .placements
            .values()
            .filter(|record| record.phase == PlacementPhase::Completed)
            .filter_map(|record| Some((record.kind.leaving_node()?, record.operation_id)))
            .collect();
        self.placements
            .values()
            .find(|record| {
                !record.is_active()
                    && record
                        .kind
                        .leaving_node()
                        .and_then(|node| receipts.get(&node))
                        != Some(&record.operation_id)
            })
            .map(|record| record.operation_id)
    }

    pub(super) fn is_member(&self, node: u8, static_roster: u32) -> bool {
        static_roster & node_mask(&[node]) != 0
            || self
                .bound_nodes()
                .any(|admission| admission.slot.get() == node)
    }
}

impl StreamsInner {
    /// Every committed partition group in namespace order.
    pub fn placement_groups(&self, static_roster: u32) -> impl Iterator<Item = PlacementGroup> {
        self.placement_groups_from(static_roster, GroupPosition::default())
            .map(|(_, group)| group)
    }

    /// The committed partition groups from `from` on in namespace order, each
    /// with the position right after it.
    pub fn placement_groups_from(
        &self,
        static_roster: u32,
        from: GroupPosition,
    ) -> impl Iterator<Item = (GroupPosition, PlacementGroup)> {
        let static_members: Vec<u8> = (0..CLUSTER_NODE_SLOTS)
            .filter(|node| static_roster & node_mask(&[*node]) != 0)
            .collect();
        let GroupPosition {
            stream_id: first_stream,
            topic_id: first_topic,
            index: first_index,
        } = from;
        self.items
            .iter_from(first_stream)
            .flat_map(move |(stream_id, stream)| {
                let static_members = static_members.clone();
                let same_stream = stream_id == first_stream;
                stream
                    .topics
                    .iter_from(if same_stream { first_topic } else { 0 })
                    .flat_map(move |(topic_id, topic)| {
                        let static_members = static_members.clone();
                        let skipped = if same_stream && topic_id == first_topic {
                            first_index
                        } else {
                            0
                        };
                        topic
                            .partitions
                            .iter()
                            .enumerate()
                            .skip(skipped)
                            .filter_map(move |(index, partition)| {
                                let next = GroupPosition {
                                    stream_id,
                                    topic_id,
                                    index: index + 1,
                                };
                                Some((
                                    next,
                                    self.placement_group_of(
                                        stream_id,
                                        topic_id,
                                        partition,
                                        &static_members,
                                    )?,
                                ))
                            })
                    })
            })
    }

    /// The committed partition groups strictly after `after` in namespace
    /// order, yielding `(raw_namespace, members_mask)` without allocating per
    /// partition.
    pub fn placement_groups_after(
        &self,
        static_roster: u32,
        after: Option<u64>,
    ) -> impl Iterator<Item = (u64, u32)> {
        let after_ns = after.map(IggyNamespace::from_raw);
        let first_stream = if after.is_some_and(|cursor| cursor > PACKED_NAMESPACE_MAX) {
            usize::MAX
        } else {
            after_ns.as_ref().map_or(0, IggyNamespace::stream_id)
        };
        let first_topic = after_ns.as_ref().map_or(0, IggyNamespace::topic_id);
        let after_partition = after_ns.as_ref().map(IggyNamespace::partition_id);
        self.items
            .iter_from(first_stream)
            .flat_map(move |(stream_id, stream)| {
                let same_stream = stream_id == first_stream;
                stream
                    .topics
                    .iter_from(if same_stream { first_topic } else { 0 })
                    .flat_map(move |(topic_id, topic)| {
                        let start = if same_stream && topic_id == first_topic {
                            after_partition.map_or(0, |partition_id| {
                                topic
                                    .partitions
                                    .partition_point(|partition| partition.id <= partition_id)
                            })
                        } else {
                            0
                        };
                        topic.partitions[start..]
                            .iter()
                            .filter_map(move |partition| {
                                let namespace =
                                    IggyNamespace::try_new(stream_id, topic_id, partition.id)?;
                                let members = partition
                                    .members
                                    .map_or(static_roster, |members| node_mask(members.nodes()));
                                Some((namespace.inner(), members))
                            })
                    })
            })
    }

    /// The committed group of `namespace`.
    #[must_use]
    pub fn placement_group(
        &self,
        namespace: IggyNamespace,
        static_roster: u32,
    ) -> Option<PlacementGroup> {
        let topic = self
            .items
            .get(namespace.stream_id())?
            .topics
            .get(namespace.topic_id())?;
        let partition = find_partition(&topic.partitions, namespace.partition_id())?;
        let static_members: Vec<u8> = (0..CLUSTER_NODE_SLOTS)
            .filter(|node| static_roster & node_mask(&[*node]) != 0)
            .collect();
        self.placement_group_of(
            namespace.stream_id(),
            namespace.topic_id(),
            partition,
            &static_members,
        )
    }

    fn placement_group_of(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition: &Partition,
        static_members: &[u8],
    ) -> Option<PlacementGroup> {
        Some(PlacementGroup {
            configuration_epoch: partition.configuration_epoch,
            namespace: IggyNamespace::try_new(stream_id, topic_id, partition.id)?,
            partition_incarnation: partition.created_revision,
            members: partition.members.map_or_else(
                || static_members.to_vec(),
                |members| members.nodes().to_vec(),
            ),
            transition: partition.transition,
            busy: self.lifecycle_holds_partition(stream_id, topic_id, partition.id),
        })
    }

    /// Whether a committed group or a move in progress still names `node`.
    #[must_use]
    pub fn stores_node(&self, node: u8, static_roster: u32) -> bool {
        self.cluster.stores_copies(node, static_roster, self)
    }

    /// Copies each node stores, by node id, read from the placement index so
    /// it costs no walk. A partition without a member list sits on every node
    /// of the static roster.
    #[must_use]
    pub fn copies_per_node(&self, static_roster: u32) -> [u64; CLUSTER_NODE_SLOTS as usize] {
        let index = &self.placement_index;
        let without_members: u64 = index.created_views.values().sum();
        let mut copies = [0; CLUSTER_NODE_SLOTS as usize];
        for (node, count) in (0..CLUSTER_NODE_SLOTS).zip(copies.iter_mut()) {
            let static_copies = if static_roster & node_mask(&[node]) != 0 {
                without_members
            } else {
                0
            };
            *count = static_copies + index.stored_replicas.get(&node).copied().unwrap_or(0);
        }
        copies
    }

    /// The fewest copies each new node of a redistribution holds once the
    /// copies spread evenly over every node that may store them.
    #[must_use]
    pub fn fair_share(&self, static_roster: u32, incoming: u32) -> u64 {
        let copies = self.copies_per_node(static_roster);
        let eligible = (self.cluster.storage_nodes(static_roster) | incoming)
            & !self.cluster.leaving_nodes()
            & !self.cluster.maintained_nodes();
        let total: u64 = copies.iter().sum();
        total
            .checked_div(u64::from(eligible.count_ones()))
            .unwrap_or_default()
    }

    /// Groups that still hold a copy the operation must move.
    #[must_use]
    pub fn placement_remaining(&self, record: &PlacementRecord) -> u64 {
        if !record.is_active() {
            return 0;
        }
        match &record.kind {
            // A group names a node at most once, so its copies count its groups.
            PlacementKind::Evacuate { node, .. } | PlacementKind::Replace { node, .. } => self
                .copies_per_node(record.static_roster)
                .get(usize::from(*node))
                .copied()
                .unwrap_or_default(),
            PlacementKind::Redistribute { nodes } => {
                let copies = self.copies_per_node(record.static_roster);
                let share = self.fair_share(record.static_roster, node_mask(nodes));
                nodes
                    .iter()
                    .map(|node| {
                        let held = copies.get(usize::from(*node)).copied();
                        share.saturating_sub(held.unwrap_or_default())
                    })
                    .sum()
            }
            PlacementKind::Maintain { .. } => 0,
        }
    }

    /// What a settle step would change on `record` now, `None` when nothing.
    #[must_use]
    pub fn placement_settlement(&self, record: &PlacementRecord) -> Option<PlacementSettlement> {
        let finished: Vec<(u64, bool)> = record
            .inflight
            .iter()
            .filter_map(|operation_id| match self.cluster.moves.get(operation_id) {
                Some(movement) if movement.is_active() => None,
                Some(movement) => Some((*operation_id, movement.phase == MovePhase::Abandoned)),
                None => Some((*operation_id, false)),
            })
            .collect();
        let running = record.inflight.len() > finished.len();
        let voters = self.cluster.metadata_voters(record.static_roster);
        let phase = match record.phase {
            PlacementPhase::AwaitingMetadataMembership { include, exclude }
                if voters & include == include && voters & exclude == 0 =>
            {
                if exclude == 0 {
                    PlacementPhase::Moving
                } else {
                    PlacementPhase::Completed
                }
            }
            PlacementPhase::Moving if !running && self.moved_everything(record) => {
                record.kind.after_moving(voters)
            }
            phase @ (PlacementPhase::AwaitingMetadataMembership { .. }
            | PlacementPhase::Moving
            | PlacementPhase::Maintaining
            | PlacementPhase::Completed
            | PlacementPhase::Cancelled) => phase,
        };
        if finished.is_empty() && phase == record.phase {
            return None;
        }
        Some(PlacementSettlement { finished, phase })
    }

    /// Apply one coordinator step of placement `operation_id`.
    pub(crate) fn advance_placement(
        &mut self,
        operation_id: u64,
        expected_revision: u64,
        step: WirePlacementStep,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let placement = self
            .cluster
            .placements
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if placement.revision != expected_revision {
            return Err(ReportClusterTransitionResult::PlacementStale);
        }
        match step {
            WirePlacementStep::Settle => self.settle_placement(operation_id, metadata_op)?,
            WirePlacementStep::Move {
                namespace,
                partition_incarnation,
                from,
                to,
                primary,
            } => {
                self.start_placement_move(
                    operation_id,
                    IggyNamespace::from_raw(namespace),
                    partition_incarnation,
                    from,
                    to,
                    primary,
                    metadata_op,
                    now_us,
                )?;
            }
            WirePlacementStep::MetadataVoters { primary } => {
                let placement = placement.clone();
                self.change_placement_voters(&placement, primary, metadata_op, now_us)?;
                let Some(record) = self.cluster.placements.get_mut(&operation_id) else {
                    return Err(ReportClusterTransitionResult::OperationNotFound);
                };
                record.revision = metadata_op;
            }
            WirePlacementStep::WaiveLeavingNode { move_id, node } => {
                if placement.kind.leaving_node() != Some(node) {
                    return Err(ReportClusterTransitionResult::PlacementRefused);
                }
                self.waive_leaving_node_legacy(move_id, node, metadata_op)
                    .map_err(|_| ReportClusterTransitionResult::PlacementRefused)?;
                let Some(record) = self.cluster.placements.get_mut(&operation_id) else {
                    return Err(ReportClusterTransitionResult::OperationNotFound);
                };
                record.revision = metadata_op;
            }
            WirePlacementStep::WaiveMoveWait { move_id, node } => {
                if placement.kind.leaving_node() != Some(node) {
                    return Err(ReportClusterTransitionResult::PlacementRefused);
                }
                self.waive_leaving_node(move_id, node, metadata_op)
                    .map_err(|_| ReportClusterTransitionResult::PlacementRefused)?;
                let Some(record) = self.cluster.placements.get_mut(&operation_id) else {
                    return Err(ReportClusterTransitionResult::OperationNotFound);
                };
                record.revision = metadata_op;
            }
            WirePlacementStep::ReplaceWaivedTarget {
                move_id,
                from,
                to,
                primary,
            } => {
                self.replace_waived_target(
                    operation_id,
                    move_id,
                    from,
                    to,
                    primary,
                    metadata_op,
                    now_us,
                )?;
            }
            WirePlacementStep::CancelStagedMove { move_id, node } => {
                self.cancel_staged_move(operation_id, move_id, node, metadata_op)?;
            }
        }
        self.cluster.revision = metadata_op;
        Ok(())
    }

    fn settle_placement(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let placement = self
            .cluster
            .placements
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        let settlement = self
            .placement_settlement(placement)
            .ok_or(ReportClusterTransitionResult::PlacementRefused)?;
        let Some(record) = self.cluster.placements.get_mut(&operation_id) else {
            return Err(ReportClusterTransitionResult::OperationNotFound);
        };
        for (move_id, abandoned) in settlement.finished {
            let _: bool = record.inflight.remove(&move_id);
            if abandoned {
                record.moves_abandoned += 1;
            } else {
                record.moves_completed += 1;
            }
        }
        record.phase = settlement.phase;
        record.revision = metadata_op;
        if settlement.phase == PlacementPhase::Completed
            && let Some((node, disk)) = record.kind.leaving_disk()
        {
            self.cluster.release_admission(node, disk, metadata_op);
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "forwards wire move step fields with metadata op and clock"
    )]
    fn start_placement_move(
        &mut self,
        operation_id: u64,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        from: u8,
        to: u8,
        primary: u8,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let placement = self
            .cluster
            .placements
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        let (request_id, static_roster) = (placement.request_id, placement.static_roster);
        let movement = self.placement_move(
            placement,
            namespace,
            partition_incarnation,
            from,
            to,
            primary,
        )?;
        let mut cluster = mem::take(&mut self.cluster);
        let started = cluster.start_move(
            request_id,
            &movement,
            static_roster,
            self,
            metadata_op,
            now_us,
        );
        self.cluster = cluster;
        let _: u64 = started.map_err(|_| ReportClusterTransitionResult::PlacementRefused)?;
        self.set_partition_transition(namespace, partition_incarnation, Some(metadata_op));
        let Some(record) = self.cluster.placements.get_mut(&operation_id) else {
            return Err(ReportClusterTransitionResult::OperationNotFound);
        };
        let _: bool = record.inflight.insert(metadata_op);
        record.moves_started += 1;
        record.revision = metadata_op;
        Ok(())
    }

    /// Promote the nodes `record` waits to see voting, else remove the node
    /// it waits to see leave.
    fn change_placement_voters(
        &mut self,
        record: &PlacementRecord,
        primary: u8,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let refused = ReportClusterTransitionResult::PlacementRefused;
        let PlacementPhase::AwaitingMetadataMembership { include, exclude } = record.phase else {
            return Err(refused);
        };
        let (request_id, static_roster) = (record.request_id, record.static_roster);
        let voters = self.cluster.metadata_voters(static_roster);
        let promoted: Vec<u8> = (0..CLUSTER_NODE_SLOTS)
            .filter(|node| include & !voters & node_mask(&[*node]) != 0)
            .collect();
        let mut cluster = mem::take(&mut self.cluster);
        let started = if promoted.is_empty() {
            let node = (0..CLUSTER_NODE_SLOTS)
                .find(|node| exclude & voters & node_mask(&[*node]) != 0)
                .ok_or(refused);
            node.and_then(|node| {
                cluster
                    .remove_metadata_voter(
                        request_id,
                        (node, primary),
                        static_roster,
                        self,
                        metadata_op,
                        now_us,
                    )
                    .map_err(|_| refused)
            })
        } else {
            let promotion = WirePromoteMetadataVoters {
                nodes: promoted,
                primary_node: primary,
            };
            cluster
                .promote_metadata_voters(request_id, &promotion, static_roster, metadata_op, now_us)
                .map_err(|_| refused)
        };
        self.cluster = cluster;
        started.map(|_| ())
    }

    /// The move a step names, refused unless it keeps every placement rule.
    fn placement_move(
        &self,
        record: &PlacementRecord,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        from: u8,
        to: u8,
        primary: u8,
    ) -> Result<WireMovePartition, ReportClusterTransitionResult> {
        let refused = ReportClusterTransitionResult::PlacementRefused;
        if record.phase != PlacementPhase::Moving
            || record.inflight.len() >= MAX_PLACEMENT_MOVES_IN_FLIGHT
        {
            return Err(refused);
        }
        let fits_kind = match &record.kind {
            PlacementKind::Evacuate { node, .. } => from == *node,
            PlacementKind::Replace { node, spare, .. } => from == *node && to == *spare,
            PlacementKind::Redistribute { nodes } => nodes.contains(&to),
            PlacementKind::Maintain { .. } => false,
        };
        let excluded = self.cluster.leaving_nodes() | self.cluster.maintained_nodes();
        if !fits_kind || excluded & node_mask(&[to]) != 0 {
            return Err(refused);
        }
        let group = self
            .placement_group(namespace, record.static_roster)
            .filter(|group| group.partition_incarnation == partition_incarnation)
            .ok_or(refused)?;
        let position = group
            .members
            .iter()
            .position(|member| *member == from)
            .ok_or(refused)?;
        if group.members.contains(&to) {
            return Err(refused);
        }
        let mut target_nodes = group.members;
        target_nodes[position] = to;
        if !target_nodes.contains(&primary) {
            return Err(refused);
        }
        Ok(WireMovePartition {
            stream_id: u32::try_from(namespace.stream_id()).map_err(|_| refused)?,
            topic_id: u32::try_from(namespace.topic_id()).map_err(|_| refused)?,
            partition_id: u32::try_from(namespace.partition_id()).map_err(|_| refused)?,
            target_nodes,
            primary_node: primary,
        })
    }

    fn cancel_staged_move(
        &mut self,
        operation_id: u64,
        move_id: u64,
        node: u8,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let refused = ReportClusterTransitionResult::PlacementRefused;
        let placement = self
            .cluster
            .placements
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        let leaving = placement.kind.leaving_node().ok_or(refused)?;
        if placement.phase != PlacementPhase::Moving {
            return Err(refused);
        }
        let movement = self.cluster.moves.get_mut(&move_id).ok_or(refused)?;
        if movement.phase != MovePhase::Staging
            || movement.retained_donors.is_empty()
            || !movement.source.members.contains(&leaving)
            || movement.incoming_nodes() & node_mask(&[node]) == 0
        {
            return Err(refused);
        }
        movement.phase = MovePhase::Cancelling;
        movement.updated_op = metadata_op;
        if let Some(record) = self.cluster.placements.get_mut(&operation_id) {
            record.revision = metadata_op;
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "applies one ReplaceWaivedTarget placement step with its metadata op context"
    )]
    fn replace_waived_target(
        &mut self,
        operation_id: u64,
        move_id: u64,
        from: u8,
        to: u8,
        primary: u8,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let refused = ReportClusterTransitionResult::PlacementRefused;
        let placement = self
            .cluster
            .placements
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        // A replaced move keeps its slot until a settle frees it, so the new
        // move needs a slot of its own.
        if placement.phase != PlacementPhase::Moving
            || placement.inflight.len() >= MAX_PLACEMENT_MOVES_IN_FLIGHT
        {
            return Err(refused);
        }
        let fits_kind = match &placement.kind {
            PlacementKind::Evacuate { node, .. } => from == *node,
            PlacementKind::Replace { node, spare, .. } => from == *node && to == *spare,
            PlacementKind::Redistribute { .. } | PlacementKind::Maintain { .. } => false,
        };
        let excluded = self.cluster.leaving_nodes() | self.cluster.maintained_nodes();
        if !fits_kind || excluded & node_mask(&[to]) != 0 {
            return Err(refused);
        }
        let (request_id, static_roster) = (placement.request_id, placement.static_roster);
        let prior = self.cluster.moves.get(&move_id).ok_or(refused)?;
        if !prior.waived_target(from) && !prior.abandoned_replacement(from) {
            return Err(refused);
        }
        let namespace = IggyNamespace::from_raw(prior.namespace);
        let partition_incarnation = prior.partition_incarnation;
        let group = self
            .placement_group(namespace, static_roster)
            .filter(|group| {
                group.partition_incarnation == partition_incarnation
                    && group.transition == Some(move_id)
                    && !group.busy
            })
            .ok_or(refused)?;
        let position = group
            .members
            .iter()
            .position(|member| *member == from)
            .ok_or(refused)?;
        if group.members.contains(&to) {
            return Err(refused);
        }
        let mut target_nodes = group.members;
        target_nodes[position] = to;
        if !target_nodes.contains(&primary) {
            return Err(refused);
        }
        let unreleased = prior.unreleased_donors();
        if unreleased & node_mask(&[to]) != 0 {
            return Err(refused);
        }
        let retained_donors = if prior.phase == MovePhase::Abandoned {
            prior.retained_donors.clone()
        } else {
            let mut donors = BTreeMap::new();
            for donor in 0..CLUSTER_NODE_SLOTS {
                if unreleased & node_mask(&[donor]) == 0 || target_nodes.contains(&donor) {
                    continue;
                }
                let incarnation = prior
                    .source_incarnation(donor, &self.cluster)
                    .ok_or(refused)?;
                let _previous = donors.insert(donor, incarnation);
            }
            donors
        };
        let movement = WireMovePartition {
            stream_id: u32::try_from(namespace.stream_id()).map_err(|_| refused)?,
            topic_id: u32::try_from(namespace.topic_id()).map_err(|_| refused)?,
            partition_id: u32::try_from(namespace.partition_id()).map_err(|_| refused)?,
            target_nodes,
            primary_node: primary,
        };
        let mut cluster = mem::take(&mut self.cluster);
        let started = cluster.start_move_with_donors(
            request_id,
            &movement,
            static_roster,
            self,
            metadata_op,
            now_us,
            Some(move_id),
            retained_donors,
        );
        self.cluster = cluster;
        let _: u64 = started.map_err(|_| refused)?;
        self.set_partition_transition(namespace, partition_incarnation, Some(metadata_op));
        let Some(record) = self.cluster.placements.get_mut(&operation_id) else {
            return Err(ReportClusterTransitionResult::OperationNotFound);
        };
        let _: bool = record.inflight.insert(metadata_op);
        record.moves_started += 1;
        record.revision = metadata_op;
        Ok(())
    }

    /// Whether the copies the operation moves are where it wants them.
    fn moved_everything(&self, record: &PlacementRecord) -> bool {
        match &record.kind {
            PlacementKind::Evacuate { node, .. } | PlacementKind::Replace { node, .. } => {
                !self.stores_node(*node, record.static_roster)
            }
            PlacementKind::Redistribute { .. } => self.placement_remaining(record) == 0,
            PlacementKind::Maintain { .. } => false,
        }
    }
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
    use crate::placement_plan::{PlacementContext, PlacementPlan, PlacementWalk, plan_slice};
    use crate::stm::ApplyContext;
    use crate::stm::cluster::tests::{
        START_US, STATIC_ROSTER, admission_request, apply_at, assert_refused, client, endpoint,
        learner_fixture, movable, partition, promote, reply, report, resolved_request,
    };
    use crate::stm::cluster::{BootstrapPhase, MAX_CLUSTER_OPERATIONS, MoveRecord};
    use crate::stm::lifecycle::apply_with_lifecycle_completion;
    use crate::stm::result::ApplyReply;
    use crate::stm::store_duties::StoreClaim;
    use iggy_binary_protocol::WireIdentifier;
    use iggy_binary_protocol::requests::cluster::{
        BindClusterNodeRequest, ReportClusterTransitionRequest,
    };
    use iggy_binary_protocol::requests::partitions::{
        CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest, CreatedPartitionAssignment,
    };
    use iggy_binary_protocol::requests::topics::DeleteTopicRequest;
    use iggy_common::{IggyError, IggyTimestamp};

    #[test]
    fn given_an_evacuation_when_starting_should_record_it_and_replay_the_request() {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        let started = reply(&manage(&mut inner, 20, revision, evacuate(2)));
        assert_eq!((started.operation_id, started.node_id), (20, 2));
        assert!(!started.existing);
        let record = inner.cluster.placement(20).unwrap();
        assert_eq!(
            record.kind,
            PlacementKind::Evacuate {
                node: 2,
                incarnation: StorageIncarnation::from(0x12),
            }
        );
        assert_eq!(record.phase, PlacementPhase::Moving);
        assert_eq!(record.created_at_us, START_US);
        assert_eq!(inner.cluster.leaving_nodes(), node_mask(&[2]));

        let retried = reply(&manage_with(&mut inner, 21, 20, revision, evacuate(2)));
        assert_eq!((retried.operation_id, retried.existing), (20, true));
        assert_refused(
            &manage_with(&mut inner, 21, 20, revision, evacuate(1)),
            ManageClusterResult::RequestMismatch,
        );
        assert_refused(
            &manage_with(&mut inner, 22, 99, revision, evacuate(1)),
            ManageClusterResult::RevisionChanged,
        );
    }

    #[test]
    fn given_an_evacuated_node_that_stopped_when_its_confirmed_move_waits_for_it_should_waive_it_once_every_target_acked()
     {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        reply(&manage(&mut inner, 20, revision, evacuate(2)));
        assert_eq!(
            advance(&mut inner, 21, 20, 20, move_step(0, 2, 3, 0)).code,
            0
        );
        let movement = inner.cluster.moves.get_mut(&21).expect("the started move");
        movement.phase = MovePhase::Confirmed {
            cut_op: 5,
            cut_checksum: 1,
            target_view: 1,
            confirm_op: 6,
        };
        movement.acked_nodes = node_mask(&[0, 1]);
        let target = movement.target.clone();
        let namespace = IggyNamespace::new(0, 0, 0);
        inner.reconfigure_partition(namespace, 1, &target, 1, Some(21));
        let planned = |inner: &StreamsInner,
                       available: &[u8],
                       unreachable: &[u8],
                       sustained_unreachable: &[u8]| {
            let context = PlacementContext {
                available: node_mask(available),
                reachable: node_mask(&[0, 1, 2, 3]) & !node_mask(unreachable),
                unreachable: node_mask(unreachable),
                sustained_unreachable: node_mask(sustained_unreachable),
                racks: Vec::new(),
                primaries: [0; CLUSTER_NODE_SLOTS as usize],
                metadata_primary: Some(0),
                revisions: (inner.revision, inner.cluster.revision),
                report_cutoff: None,
            };
            let record = inner.cluster.placement(20).expect("the evacuation");
            plan_slice(inner, record, &context, &mut PlacementWalk::default(), 8)
        };
        let waive = |node| WirePlacementStep::WaiveMoveWait { move_id: 21, node };
        let refused = ReportClusterTransitionResult::PlacementRefused;

        assert_ne!(
            planned(&inner, &[0, 1, 3], &[2], &[2]),
            PlacementPlan::Step(waive(2))
        );
        assert_refused(&advance(&mut inner, 22, 20, 21, waive(2)), refused);
        assert_refused(&advance(&mut inner, 22, 20, 21, waive(3)), refused);
        inner
            .cluster
            .moves
            .get_mut(&21)
            .expect("the move")
            .acked_nodes = node_mask(&[0, 1, 3]);
        assert_ne!(
            planned(&inner, &[0, 1, 2, 3], &[], &[]),
            PlacementPlan::Step(waive(2))
        );
        // A reachable source that declines new primaries must still release its copy.
        assert_ne!(
            planned(&inner, &[0, 1, 3], &[], &[]),
            PlacementPlan::Step(waive(2)),
            "a reachable source that declines new primaries must still release its copy"
        );
        // Transiently unreachable (not sustained unreachable) must not waive.
        assert_ne!(
            planned(&inner, &[0, 1, 3], &[2], &[]),
            PlacementPlan::Step(waive(2))
        );
        assert_eq!(
            planned(&inner, &[0, 1, 3], &[2], &[2]),
            PlacementPlan::Step(waive(2))
        );

        assert_eq!(advance(&mut inner, 22, 20, 21, waive(2)).code, 0);
        let movement = &inner.cluster.moves[&21];
        assert_eq!(movement.phase, MovePhase::Completed);
        assert_eq!(movement.released_nodes, 0);
        assert_eq!(movement.waived_nodes, node_mask(&[2]));
        assert_eq!(inner.partition_transition(namespace, 1), None);
        assert_eq!(
            inner
                .cluster
                .placement(20)
                .expect("the evacuation")
                .revision,
            22
        );
        assert_eq!(
            advance(&mut inner, 23, 20, 22, WirePlacementStep::Settle).code,
            0
        );
        assert_eq!(
            inner
                .cluster
                .placement(20)
                .expect("the evacuation")
                .moves_completed,
            1
        );
    }

    #[test]
    fn given_a_promotion_and_departure_when_replaying_should_preserve_an_earlier_settlement() {
        let mut promoting = learner_fixture();
        reply(&promote(&mut promoting, 20, &[3], 0));
        let evacuation = resolved_request(21, 20, evacuate(3));
        assert_eq!(
            promoting.cluster.admit_placement(&evacuation, &promoting),
            Err(IggyError::ClusterOperationActive)
        );
        reply(&apply_at(&mut promoting, &evacuation, client(21)));
        promoting
            .cluster
            .admit_placement(&evacuation, &promoting)
            .unwrap();
        let mut leaving = learner_fixture();
        let revision = leaving.cluster.revision;
        reply(&manage(&mut leaving, 20, revision, evacuate(3)));
        let promotion = resolved_request(
            21,
            20,
            WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
                nodes: vec![3],
                primary_node: 0,
            }),
        );
        assert_eq!(
            leaving.cluster.admit_placement(&promotion, &leaving),
            Err(IggyError::ClusterOperationActive)
        );
        reply(&apply_at(&mut leaving, &promotion, client(21)));
        let context = PlacementContext {
            available: 15,
            reachable: 15,
            unreachable: 0,
            sustained_unreachable: 0,
            racks: Vec::new(),
            primaries: [0; CLUSTER_NODE_SLOTS as usize],
            metadata_primary: Some(0),
            revisions: (leaving.revision, leaving.cluster.revision),
            report_cutoff: None,
        };
        let record = leaving.cluster.placement(20).unwrap();
        assert!(matches!(
            plan_slice(&leaving, record, &context, &mut PlacementWalk::default(), 8),
            PlacementPlan::Blocked(_)
        ));
        assert_eq!(leaving.cluster.bound_nodes().count(), 1);
        assert_eq!(
            advance(&mut leaving, 22, 20, 20, WirePlacementStep::Settle).code,
            0
        );
        assert_eq!(leaving.cluster.released_slots(), 1 << 3);
        assert_eq!(leaving.cluster.bound_nodes().count(), 0);
    }

    #[test]
    fn given_an_active_operation_on_a_node_when_starting_another_should_refuse_as_active() {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        reply(&manage(&mut inner, 20, revision, evacuate(2)));
        let revision = inner.cluster.revision;
        for action in [
            evacuate(2),
            WireClusterAction::MaintainNode { node: 2 },
            WireClusterAction::RedistributeNodes { nodes: vec![2, 3] },
        ] {
            assert_refused(
                &manage_with(&mut inner, 21, 21, revision, action),
                ManageClusterResult::OperationActive,
            );
        }
        reply(&manage(
            &mut inner,
            21,
            revision,
            WireClusterAction::MaintainNode { node: 1 },
        ));
        assert_eq!(inner.cluster.maintained_nodes(), node_mask(&[1]));
        inner.cluster.static_bindings.remove(&1);
        assert_refused(
            &manage_with(&mut inner, 22, 22, 21, evacuate(1)),
            ManageClusterResult::OperationActive,
        );
        assert_eq!(
            inner.cluster.placement(21).unwrap().phase,
            PlacementPhase::Maintaining
        );
    }

    #[test]
    fn given_an_unknown_node_or_spare_when_starting_should_refuse_with_its_result() {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        let cases = [
            (evacuate(9), ManageClusterResult::NodeUnknown),
            (
                WireClusterAction::MaintainNode { node: 9 },
                ManageClusterResult::NodeUnknown,
            ),
            (
                WireClusterAction::RedistributeNodes { nodes: vec![3, 3] },
                ManageClusterResult::InvalidCommand,
            ),
            (
                WireClusterAction::ReplaceNode { node: 2, spare: 2 },
                ManageClusterResult::InvalidCommand,
            ),
            (
                WireClusterAction::ReplaceNode { node: 2, spare: 0 },
                ManageClusterResult::SpareInUse,
            ),
            (
                WireClusterAction::ReplaceNode { node: 2, spare: 9 },
                ManageClusterResult::NodeUnknown,
            ),
        ];
        for (offset, (action, result)) in (20..).zip(cases) {
            assert_refused(&manage(&mut inner, offset, revision, action), result);
        }
        assert!(inner.cluster.placements.is_empty());
        assert_eq!(inner.cluster.revision, revision);
    }

    #[test]
    fn given_a_redistribution_onto_a_learner_when_starting_should_wait_for_metadata_membership() {
        let mut inner = learner_fixture();
        let revision = inner.cluster.revision;
        reply(&manage(
            &mut inner,
            20,
            revision,
            WireClusterAction::RedistributeNodes { nodes: vec![3] },
        ));
        assert_eq!(
            inner.cluster.placement(20).unwrap().phase,
            PlacementPhase::AwaitingMetadataMembership {
                include: node_mask(&[3]),
                exclude: 0,
            }
        );
        assert_refused(
            &advance(&mut inner, 21, 20, 20, WirePlacementStep::Settle),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_refused(
            &advance(&mut inner, 21, 20, 20, move_step(0, 0, 3, 0)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_eq!(advance(&mut inner, 21, 20, 20, voters_step(0)).code, 0);
        let transition = inner.cluster.metadata_transition().unwrap();
        assert_eq!(
            (transition.request_id, &transition.target.members[..]),
            (20, &[0, 1, 2, 3][..])
        );
        assert_eq!(inner.cluster.placement(20).unwrap().revision, 21);
        assert_refused(
            &advance(&mut inner, 22, 20, 21, voters_step(0)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        confirm_metadata(&mut inner, 21);
        assert_eq!(
            advance(&mut inner, 22, 20, 21, WirePlacementStep::Settle).code,
            0
        );
        assert_eq!(
            inner.cluster.placement(20).unwrap().phase,
            PlacementPhase::Moving
        );
    }

    #[test]
    fn given_an_evacuated_voter_when_changing_voters_should_remove_it_only_without_a_store_duty() {
        let mut inner = movable();
        evacuate_node_2(&mut inner);
        inner.cluster.store.claim = Some(StoreClaim {
            node: 2,
            incarnation: StorageIncarnation::from(0x12),
            successor: None,
            revision: 0,
        });
        for primary in [0, 2] {
            assert_refused(
                &advance(&mut inner, 25, 20, 24, voters_step(primary)),
                ReportClusterTransitionResult::PlacementRefused,
            );
        }
        inner.cluster.store.claim = None;
        assert_refused(
            &advance(&mut inner, 25, 20, 24, voters_step(2)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_eq!(advance(&mut inner, 25, 20, 24, voters_step(0)).code, 0);
        let transition = inner.cluster.metadata_transition().unwrap();
        assert_eq!(
            (transition.request_id, &transition.target.members[..]),
            (20, &[0, 1, 3][..])
        );
        confirm_metadata(&mut inner, 25);
        assert_eq!(
            advance(&mut inner, 26, 20, 25, WirePlacementStep::Settle).code,
            0
        );
        let record = inner.cluster.placement(20).unwrap();
        assert_eq!(
            (record.phase, record.revision),
            (PlacementPhase::Completed, 26)
        );
    }

    #[test]
    fn given_a_move_step_when_advancing_should_start_the_move_against_the_named_revision() {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        reply(&manage(&mut inner, 20, revision, evacuate(2)));
        assert_refused(
            &advance(&mut inner, 21, 20, 19, move_step(0, 2, 3, 0)),
            ReportClusterTransitionResult::PlacementStale,
        );
        assert_refused(
            &advance(&mut inner, 21, 20, 20, move_step(0, 1, 3, 0)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_refused(
            &advance(&mut inner, 21, 20, 20, move_step(0, 2, 3, 2)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_eq!(
            advance(&mut inner, 21, 20, 20, move_step(0, 2, 3, 0)).code,
            0
        );
        let movement = inner.cluster.move_record(21).unwrap();
        assert_eq!(movement.target.members, vec![0, 1, 3]);
        assert_eq!(
            movement.request_id,
            inner.cluster.placement(20).unwrap().request_id
        );
        assert_eq!(partition(&inner, 0).transition, Some(21));
        let record = inner.cluster.placement(20).unwrap();
        assert_eq!((record.revision, record.moves_started), (21, 1));
        assert_eq!(record.inflight, BTreeSet::from([21]));
        assert_eq!(inner.cluster.revision, 21);

        assert_refused(
            &advance(&mut inner, 22, 20, 20, move_step(1, 2, 3, 0)),
            ReportClusterTransitionResult::PlacementStale,
        );
        assert_refused(
            &advance(&mut inner, 22, 20, 21, move_step(0, 2, 3, 0)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_eq!(
            advance(&mut inner, 22, 20, 21, move_step(1, 2, 3, 1)).code,
            0
        );
    }

    #[test]
    fn given_every_copy_moved_when_settling_should_wait_for_the_voter_to_leave() {
        let mut inner = movable();
        evacuate_node_2(&mut inner);
        let record = inner.cluster.placement(20).unwrap();
        assert_eq!(record.moves_completed, 2);
        assert_eq!(
            record.phase,
            PlacementPhase::AwaitingMetadataMembership {
                include: 0,
                exclude: node_mask(&[2]),
            }
        );
        assert_eq!(inner.placement_remaining(record), 0);
        assert_refused(
            &advance(&mut inner, 25, 20, 24, WirePlacementStep::Settle),
            ReportClusterTransitionResult::PlacementRefused,
        );
    }

    #[test]
    fn given_moved_and_static_partitions_when_counting_copies_should_match_every_group() {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        reply(&manage(&mut inner, 20, revision, evacuate(2)));
        assert_eq!(
            advance(&mut inner, 21, 20, 20, move_step(0, 2, 3, 0)).code,
            0
        );
        complete_move(&mut inner, 21, 0);
        let mut walked = [0; CLUSTER_NODE_SLOTS as usize];
        for group in inner.placement_groups(STATIC_ROSTER) {
            for node in group.members {
                walked[usize::from(node)] += 1;
            }
        }
        assert_eq!(walked[..4], [2, 2, 1, 1]);
        assert_eq!(inner.copies_per_node(STATIC_ROSTER), walked);
        assert!(inner.stores_node(2, STATIC_ROSTER));
        assert_eq!(inner.placement_remaining(&inner.cluster.placements[&20]), 1);
    }

    #[test]
    fn given_a_started_move_when_cancelling_should_stop_new_moves_and_keep_the_move() {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        reply(&manage(&mut inner, 20, revision, evacuate(2)));
        assert_eq!(
            advance(&mut inner, 21, 20, 20, move_step(0, 2, 3, 0)).code,
            0
        );
        let cancelled = reply(&manage(
            &mut inner,
            22,
            21,
            WireClusterAction::CancelAdmission { operation_id: 20 },
        ));
        assert_eq!((cancelled.operation_id, cancelled.node_id), (20, 2));
        assert_eq!(
            inner.cluster.placement(20).unwrap().phase,
            PlacementPhase::Cancelled
        );
        assert!(inner.cluster.move_record(21).unwrap().is_active());
        assert_eq!(inner.cluster.leaving_nodes(), 0);
        assert_refused(
            &advance(&mut inner, 23, 20, 22, move_step(1, 2, 3, 0)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_refused(
            &manage(
                &mut inner,
                23,
                22,
                WireClusterAction::CancelAdmission { operation_id: 20 },
            ),
            ManageClusterResult::OperationFinished,
        );
    }

    #[test]
    fn given_a_redistribution_when_every_new_node_holds_its_share_should_complete() {
        let mut inner = movable();
        let mut cluster = mem::take(&mut inner.cluster);
        cluster.placements.insert(
            20,
            PlacementRecord {
                operation_id: 20,
                request_id: 20,
                static_roster: STATIC_ROSTER,
                kind: PlacementKind::Redistribute { nodes: vec![3] },
                phase: PlacementPhase::Moving,
                revision: 20,
                inflight: BTreeSet::new(),
                moves_started: 0,
                moves_completed: 0,
                moves_abandoned: 0,
                created_at_us: 0,
            },
        );
        cluster.revision = 20;
        inner.cluster = cluster;
        assert_eq!(inner.fair_share(STATIC_ROSTER, 0), 1);
        assert_eq!(inner.placement_remaining(&inner.cluster.placements[&20]), 1);
        assert_refused(
            &advance(&mut inner, 21, 20, 20, move_step(0, 0, 2, 0)),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_eq!(
            advance(&mut inner, 21, 20, 20, move_step(0, 0, 3, 1)).code,
            0
        );
        complete_move(&mut inner, 21, 0);
        assert_eq!(
            advance(&mut inner, 22, 20, 21, WirePlacementStep::Settle).code,
            0
        );
        assert_eq!(
            inner.cluster.placement(20).unwrap().phase,
            PlacementPhase::Completed
        );
    }

    #[test]
    fn given_a_full_history_when_starting_should_keep_the_newest_removal_receipt_of_each_node() {
        let mut inner = movable();
        let finished = |operation_id, kind, phase| PlacementRecord {
            operation_id,
            request_id: u128::from(operation_id),
            static_roster: STATIC_ROSTER,
            kind,
            phase,
            revision: operation_id,
            inflight: BTreeSet::new(),
            moves_started: 0,
            moves_completed: 0,
            moves_abandoned: 0,
            created_at_us: 0,
        };
        let evacuated = |node| PlacementKind::Evacuate {
            node,
            incarnation: StorageIncarnation::from(0x10),
        };
        let first = 1000;
        let receipts = [
            (first, evacuated(1)),
            (first + 1, evacuated(2)),
            (first + 2, evacuated(1)),
        ];
        for (operation_id, kind) in receipts {
            let record = finished(operation_id, kind, PlacementPhase::Completed);
            inner.cluster.placements.insert(operation_id, record);
        }
        let last = first + MAX_CLUSTER_OPERATIONS as u64 - 1;
        for operation_id in first + 3..=last {
            let kind = PlacementKind::Maintain { node: 0 };
            let record = finished(operation_id, kind, PlacementPhase::Cancelled);
            inner.cluster.placements.insert(operation_id, record);
        }
        inner.cluster.revision = last;
        for (op, node) in [(last + 1, 3), (last + 2, 1)] {
            let maintain = WireClusterAction::MaintainNode { node };
            reply(&manage(&mut inner, op, op - 1, maintain));
        }
        let placements = &inner.cluster.placements;
        assert_eq!(placements.len(), MAX_CLUSTER_OPERATIONS);
        assert!(!placements.contains_key(&first));
        assert!(!placements.contains_key(&(first + 3)));
        assert!(placements.contains_key(&(first + 1)));
        assert!(placements.contains_key(&(first + 2)));
    }

    #[test]
    fn given_placements_that_contradict_themselves_when_validating_should_refuse() {
        let mut inner = movable();
        let revision = inner.cluster.revision;
        reply(&manage(&mut inner, 20, revision, evacuate(2)));
        assert!(inner.cluster.validate().is_ok());
        let mut overlapping = inner.cluster.clone();
        let mut second = overlapping.placements[&20].clone();
        second.operation_id = 21;
        second.revision = 21;
        overlapping.revision = 21;
        overlapping.placements.insert(21, second);
        assert!(overlapping.validate().is_err());
        let mut dangling = inner.cluster.clone();
        dangling.placements.clear();
        assert!(dangling.validate().is_err());
        let mut future = inner.cluster;
        future.placements.get_mut(&20).unwrap().revision = 99;
        assert!(future.validate().is_err());
    }

    fn evacuate(node: u8) -> WireClusterAction {
        WireClusterAction::EvacuateNode { node }
    }

    fn manage(
        inner: &mut StreamsInner,
        op: u64,
        expected_revision: u64,
        action: WireClusterAction,
    ) -> ApplyReply {
        manage_with(inner, op, u128::from(op), expected_revision, action)
    }

    fn manage_with(
        inner: &mut StreamsInner,
        op: u64,
        request_id: u128,
        expected_revision: u64,
        action: WireClusterAction,
    ) -> ApplyReply {
        let request = resolved_request(request_id, expected_revision, action);
        apply_at(inner, &request, client(op))
    }

    fn advance(
        inner: &mut StreamsInner,
        op: u64,
        operation_id: u64,
        expected_revision: u64,
        step: WirePlacementStep,
    ) -> ApplyReply {
        report(
            inner,
            ReportClusterTransitionRequest::AdvancePlacement {
                operation_id,
                expected_revision,
                step,
            },
            op,
        )
    }

    /// Evacuates node 2 at op 20 through ops 21 to 24, checking that the
    /// operation keeps moving while one move runs.
    fn evacuate_node_2(inner: &mut StreamsInner) {
        let revision = inner.cluster.revision;
        reply(&manage(inner, 20, revision, evacuate(2)));
        assert_refused(
            &advance(inner, 21, 20, 20, WirePlacementStep::Settle),
            ReportClusterTransitionResult::PlacementRefused,
        );
        assert_eq!(advance(inner, 21, 20, 20, move_step(0, 2, 3, 0)).code, 0);
        assert_eq!(advance(inner, 22, 20, 21, move_step(1, 2, 3, 0)).code, 0);
        complete_move(inner, 21, 0);
        assert_eq!(
            advance(inner, 23, 20, 22, WirePlacementStep::Settle).code,
            0
        );
        let record = inner.cluster.placement(20).unwrap();
        assert_eq!(record.phase, PlacementPhase::Moving);
        assert_eq!((record.moves_completed, record.inflight.len()), (1, 1));
        complete_move(inner, 22, 1);
        assert_eq!(
            advance(inner, 24, 20, 23, WirePlacementStep::Settle).code,
            0
        );
    }

    const fn voters_step(primary: u8) -> WirePlacementStep {
        WirePlacementStep::MetadataVoters { primary }
    }

    /// Confirms the open metadata transition at `op` as its target would.
    fn confirm_metadata(inner: &mut StreamsInner, op: u64) {
        let cluster = &mut inner.cluster;
        let operation_id = cluster.metadata_transition().unwrap().operation_id;
        let transition = cluster.metadata_transitions.get_mut(&operation_id).unwrap();
        transition.phase = BootstrapPhase::Confirmed {
            cut_op: op,
            target_view: 1,
            confirm_op: op,
        };
        cluster.metadata_configuration = Some(transition.target.clone());
    }

    fn move_step(partition_id: usize, from: u8, to: u8, primary: u8) -> WirePlacementStep {
        WirePlacementStep::Move {
            namespace: IggyNamespace::new(0, 0, partition_id).inner(),
            partition_incarnation: 1,
            from,
            to,
            primary,
        }
    }

    /// Ends move `operation_id` as its release would: the partition names
    /// the target and the move completes.
    fn complete_move(inner: &mut StreamsInner, operation_id: u64, partition_id: usize) {
        let target = inner.cluster.moves[&operation_id].target.clone();
        let namespace = IggyNamespace::new(0, 0, partition_id);
        inner.reconfigure_partition(namespace, 1, &target, 0, None);
        inner.cluster.moves.get_mut(&operation_id).unwrap().phase = MovePhase::Completed;
    }

    #[test]
    fn given_a_legacy_waive_leaving_node_when_replaying_should_keep_legacy_ack_and_release_rule() {
        let mut inner = movable();
        let namespace = IggyNamespace::new(0, 0, 0);
        let revision = inner.cluster.revision;
        assert_eq!(manage(&mut inner, 20, revision, evacuate(2)).code, 0);
        assert_eq!(
            advance(&mut inner, 21, 20, 20, move_step(0, 2, 3, 0)).code,
            0
        );
        let target = inner.cluster.moves[&21].target.clone();
        inner.reconfigure_partition(namespace, 1, &target, 0, Some(21));
        let movement = inner.cluster.moves.get_mut(&21).expect("move");
        movement.phase = MovePhase::Confirmed {
            cut_op: 10,
            cut_checksum: 5,
            target_view: 1,
            confirm_op: 11,
        };
        movement.acked_nodes = node_mask(&[0, 1, 3]);

        let legacy_waive = WirePlacementStep::WaiveLeavingNode {
            move_id: 21,
            node: 2,
        };
        assert_eq!(advance(&mut inner, 22, 20, 21, legacy_waive).code, 0);
        let movement = &inner.cluster.moves[&21];
        assert_eq!(movement.phase, MovePhase::Completed);
        assert_eq!(movement.released_nodes, node_mask(&[2]));
        assert_eq!(movement.waived_nodes, 0);
        assert_eq!(inner.partition_transition(namespace, 1), None);
    }

    fn confirmed_move_with_dead_target() -> (StreamsInner, IggyNamespace, PlacementContext) {
        let mut inner = movable();
        let namespace = IggyNamespace::new(0, 0, 0);
        // Admit and bind a 5th voter (node 4) so evacuating dead target node 3 has a replacement target.
        let mut admit_four =
            admission_request(15, inner.cluster.revision, Some(4), START_US + 1_000_000);
        if let WireClusterAction::AdmitNode(admission) = &mut admit_four.request.action {
            admission.endpoint = endpoint("10.0.0.10");
        }
        reply(&apply_at(&mut inner, &admit_four, client(15)));
        reply(&inner.cluster.bind(
            &BindClusterNodeRequest {
                certificate: None,
                operation_id: 15,
                storage_incarnation: 0x14,
            },
            &ApplyContext {
                metadata_op: 16,
                ..ApplyContext::default()
            },
            IggyTimestamp::from(START_US),
        ));
        let mut config = inner
            .cluster
            .metadata_configuration
            .clone()
            .expect("metadata config");
        config.members.push(4);
        config.incarnations.push(StorageIncarnation::from(0x14));
        inner.cluster.metadata_configuration = Some(config);

        // Start a confirmed move [0, 1, 2] -> [0, 1, 3] where targets [0, 1] acked, target 3 died.
        let revision = inner.cluster.revision;
        assert_eq!(manage(&mut inner, 20, revision, evacuate(2)).code, 0);
        assert_eq!(
            advance(&mut inner, 21, 20, 20, move_step(0, 2, 3, 0)).code,
            0
        );
        let target = inner.cluster.moves[&21].target.clone();
        inner.reconfigure_partition(namespace, 1, &target, 0, Some(21));
        {
            let movement = inner.cluster.moves.get_mut(&21).expect("move");
            movement.phase = MovePhase::Confirmed {
                cut_op: 10,
                cut_checksum: 5,
                target_view: 1,
                confirm_op: 11,
            };
            movement.acked_nodes = node_mask(&[0, 1]);
        }
        let rev = inner.cluster.revision;
        assert_eq!(manage(&mut inner, 30, rev, evacuate(3)).code, 0);
        let context = PlacementContext {
            available: node_mask(&[0, 1, 2, 4]),
            reachable: node_mask(&[0, 1, 2, 4]),
            unreachable: node_mask(&[3]),
            sustained_unreachable: node_mask(&[3]),
            racks: Vec::new(),
            primaries: [0; 32],
            metadata_primary: Some(0),
            revisions: (inner.revision, inner.cluster.revision),
            report_cutoff: None,
        };
        (inner, namespace, context)
    }

    #[test]
    fn given_a_confirmed_move_with_a_waived_target_when_replacing_should_keep_donors_and_finish_evacuation()
     {
        let (mut inner, namespace, context) = confirmed_move_with_dead_target();
        let record = inner.cluster.placement(30).expect("evacuate 3");
        assert_eq!(
            plan_slice(&inner, record, &context, &mut PlacementWalk::default(), 8),
            PlacementPlan::Step(WirePlacementStep::WaiveMoveWait {
                move_id: 21,
                node: 3,
            })
        );
        assert_eq!(
            advance(
                &mut inner,
                31,
                30,
                30,
                WirePlacementStep::WaiveMoveWait {
                    move_id: 21,
                    node: 3,
                },
            )
            .code,
            0
        );
        assert!(matches!(
            inner.cluster.moves[&21].phase,
            MovePhase::Confirmed { .. }
        ));
        assert!(!inner.cluster.moves[&21].targets_settled());

        // Next plan_slice emits ReplaceWaivedTarget to replace dead 3 with 4.
        let record = inner.cluster.placement(30).expect("evacuate 3");
        let step = plan_slice(&inner, record, &context, &mut PlacementWalk::default(), 8);
        let PlacementPlan::Step(WirePlacementStep::ReplaceWaivedTarget {
            move_id: 21,
            from: 3,
            to,
            primary,
        }) = step
        else {
            panic!("expected ReplaceWaivedTarget, got {step:?}");
        };
        assert_eq!(to, 4);
        assert_eq!(
            advance(
                &mut inner,
                32,
                30,
                31,
                WirePlacementStep::ReplaceWaivedTarget {
                    move_id: 21,
                    from: 3,
                    to,
                    primary,
                },
            )
            .code,
            0
        );
        assert_eq!(inner.cluster.moves[&21].phase, MovePhase::Completed);
        assert_eq!(inner.cluster.moves[&21].superseded_by, Some(32));
        let replacement = &inner.cluster.moves[&32];
        assert_eq!(replacement.target.members, vec![0, 1, 4]);
        assert_eq!(
            replacement.retained_donors.get(&2),
            Some(&StorageIncarnation::from(0x12)),
            "node 2's source donor copy must stay retained until replacement move 32 settles"
        );
        assert!(inner.cluster.stores_copies(2, STATIC_ROSTER, &inner));
        assert_eq!(inner.partition_transition(namespace, 1), Some(32));
        inner.cluster.validate().expect("valid cluster state");
        confirm_and_finish_replacement(&mut inner, namespace);
    }

    fn confirm_and_finish_replacement(inner: &mut StreamsInner, namespace: IggyNamespace) {
        let target2 = inner.cluster.moves[&32].target.clone();
        inner.reconfigure_partition(namespace, 1, &target2, 1, Some(32));
        {
            let m2 = inner.cluster.moves.get_mut(&32).expect("move 32");
            m2.phase = MovePhase::Confirmed {
                cut_op: 20,
                cut_checksum: 9,
                target_view: 2,
                confirm_op: 21,
            };
            m2.acked_nodes = node_mask(&[0, 1, 4]);
        }
        assert_eq!(
            report(
                inner,
                ReportClusterTransitionRequest::Released {
                    operation_id: 32,
                    node: 2,
                    incarnation: 0x12,
                },
                33,
            )
            .code,
            0
        );
        assert_eq!(
            advance(
                inner,
                34,
                30,
                32,
                WirePlacementStep::WaiveMoveWait {
                    move_id: 32,
                    node: 3,
                },
            )
            .code,
            0
        );
        assert_eq!(inner.cluster.moves[&32].phase, MovePhase::Completed);
        assert!(!inner.cluster.stores_copies(3, STATIC_ROSTER, inner));
        assert_eq!(
            advance(inner, 35, 30, 34, WirePlacementStep::Settle).code,
            0
        );
        assert_eq!(
            inner.cluster.placement(30).expect("evacuate 3").phase,
            PlacementPhase::AwaitingMetadataMembership {
                include: 0,
                exclude: node_mask(&[3]),
            }
        );
        inner.cluster.validate().expect("valid final state");
    }

    #[test]
    fn given_an_unreleased_donor_when_replacing_waived_target_should_exclude_donor() {
        let (mut inner, _, mut context) = confirmed_move_with_dead_target();
        // Cancel evacuation 20 so node 2 is no longer draining, while still holding
        // its unreleased source donor copy from confirmed move 21.
        inner
            .cluster
            .placements
            .get_mut(&20)
            .expect("evacuate 2")
            .phase = PlacementPhase::Cancelled;
        assert_eq!(
            advance(
                &mut inner,
                31,
                30,
                30,
                WirePlacementStep::WaiveMoveWait {
                    move_id: 21,
                    node: 3,
                },
            )
            .code,
            0
        );
        // Make node 4 unavailable so donor 2 would be picked if unreleased donors were allowed.
        context.available = node_mask(&[0, 1, 2]);
        context.reachable = node_mask(&[0, 1, 2]);
        context.unreachable = node_mask(&[3, 4]);
        let record = inner.cluster.placement(30).expect("evacuate 3");
        let plan = plan_slice(&inner, record, &context, &mut PlacementWalk::default(), 8);
        assert!(
            matches!(plan, PlacementPlan::Blocked(_)),
            "expected node 2 to be excluded as an unreleased donor, got {plan:?}"
        );
        assert_eq!(
            advance(
                &mut inner,
                32,
                30,
                31,
                WirePlacementStep::ReplaceWaivedTarget {
                    move_id: 21,
                    from: 3,
                    to: 2,
                    primary: 0,
                },
            )
            .code,
            u32::from(ReportClusterTransitionResult::PlacementRefused)
        );
    }

    fn add_bound_voter(inner: &mut StreamsInner, op: u64, slot: u8, disk: u128, ip: &str) {
        let mut admit = admission_request(
            u128::from(op),
            inner.cluster.revision,
            Some(slot),
            START_US + 1_000_000,
        );
        if let WireClusterAction::AdmitNode(admission) = &mut admit.request.action {
            admission.endpoint = endpoint(ip);
        }
        reply(&apply_at(inner, &admit, client(op)));
        reply(&inner.cluster.bind(
            &BindClusterNodeRequest {
                certificate: None,
                operation_id: op,
                storage_incarnation: disk,
            },
            &ApplyContext {
                metadata_op: op + 1,
                ..ApplyContext::default()
            },
            IggyTimestamp::from(START_US),
        ));
        let mut config = inner
            .cluster
            .metadata_configuration
            .clone()
            .expect("metadata config");
        config.members.push(slot);
        config.incarnations.push(StorageIncarnation::from(disk));
        inner.cluster.metadata_configuration = Some(config);
    }

    #[test]
    fn given_a_staged_replacement_move_when_its_target_dies_should_abandon_and_replace_preserving_donors()
     {
        let (mut inner, namespace, mut context) = confirmed_move_with_dead_target();
        add_bound_voter(&mut inner, 17, 5, 0x15, "10.0.0.11");

        let waive = WirePlacementStep::WaiveMoveWait {
            move_id: 21,
            node: 3,
        };
        assert_eq!(advance(&mut inner, 31, 30, 30, waive).code, 0);
        let replace_four = WirePlacementStep::ReplaceWaivedTarget {
            move_id: 21,
            from: 3,
            to: 4,
            primary: 0,
        };
        assert_eq!(advance(&mut inner, 32, 30, 31, replace_four).code, 0);

        // Node 4 now dies while replacement move 32 is still in Staging.
        context.available = node_mask(&[0, 1, 2, 5]);
        context.reachable = node_mask(&[0, 1, 2, 5]);
        context.unreachable = node_mask(&[3, 4]);
        context.sustained_unreachable = node_mask(&[3, 4]);
        let cancel_step = WirePlacementStep::CancelStagedMove {
            move_id: 32,
            node: 4,
        };
        let record = inner.cluster.placement(30).expect("evacuate 3");
        assert_eq!(
            plan_slice(&inner, record, &context, &mut PlacementWalk::default(), 8),
            PlacementPlan::Step(cancel_step)
        );
        assert_eq!(advance(&mut inner, 33, 30, 32, cancel_step).code, 0);
        assert_eq!(inner.cluster.moves[&32].phase, MovePhase::Cancelling);
        assert!(inner.cluster.stores_copies(2, STATIC_ROSTER, &inner));

        // Partition source commits GroupAbandon for move 32; retained donor 2 stays held.
        let abandoned = ReportClusterTransitionRequest::MoveAbandoned {
            operation_id: 32,
            namespace: namespace.inner(),
            partition_incarnation: 1,
            source_epoch: 1,
            abandon_op: 15,
            abandon_checksum: 99,
        };
        assert_eq!(report(&mut inner, abandoned, 34).code, 0);
        assert_eq!(inner.cluster.moves[&32].phase, MovePhase::Abandoned);
        assert!(inner.cluster.moves[&32].holds_retained_donors());
        assert_eq!(inner.partition_transition(namespace, 1), Some(32));
        assert!(inner.cluster.stores_copies(2, STATIC_ROSTER, &inner));

        // Settle drops abandoned move 32 from inflight while keeping placement Moving.
        let record = inner.cluster.placement(30).expect("evacuate 3");
        assert_eq!(
            plan_slice(&inner, record, &context, &mut PlacementWalk::default(), 8),
            PlacementPlan::Step(WirePlacementStep::Settle)
        );
        assert_eq!(
            advance(&mut inner, 35, 30, 33, WirePlacementStep::Settle).code,
            0
        );
        assert_eq!(
            inner.cluster.placement(30).expect("evacuate 3").phase,
            PlacementPhase::Moving
        );

        // Next planner tick supersedes abandoned move 32 with healthy node 5 and keeps donor 2.
        let record = inner.cluster.placement(30).expect("evacuate 3");
        let step = plan_slice(&inner, record, &context, &mut PlacementWalk::default(), 8);
        let PlacementPlan::Step(WirePlacementStep::ReplaceWaivedTarget {
            move_id: 32,
            from: 3,
            to,
            primary,
        }) = step
        else {
            panic!("expected ReplaceWaivedTarget, got {step:?}");
        };
        assert_eq!(to, 5);
        let replace_five = WirePlacementStep::ReplaceWaivedTarget {
            move_id: 32,
            from: 3,
            to,
            primary,
        };
        assert_eq!(advance(&mut inner, 36, 30, 35, replace_five).code, 0);
        assert_eq!(inner.cluster.moves[&32].phase, MovePhase::Abandoned);
        assert_eq!(inner.cluster.moves[&32].superseded_by, Some(36));
        assert!(!inner.cluster.moves[&32].holds_retained_donors());
        let move36 = &inner.cluster.moves[&36];
        assert_eq!(move36.target.members, vec![0, 1, 5]);
        assert_eq!(
            move36.retained_donors.get(&2),
            Some(&StorageIncarnation::from(0x12))
        );
        assert_eq!(inner.partition_transition(namespace, 1), Some(36));
        inner.cluster.validate().expect("valid cluster state");
    }

    #[test]
    fn given_a_replacement_move_when_its_partition_is_deleted_should_let_go_of_its_donor_in_a_step()
    {
        for (abandoned_first, donor_released) in [(false, false), (true, false), (true, true)] {
            let (mut inner, namespace, context) = confirmed_move_with_dead_target();
            let waive = WirePlacementStep::WaiveMoveWait {
                move_id: 21,
                node: 3,
            };
            assert_eq!(advance(&mut inner, 31, 30, 30, waive).code, 0);
            let replace = WirePlacementStep::ReplaceWaivedTarget {
                move_id: 21,
                from: 3,
                to: 4,
                primary: 0,
            };
            assert_eq!(advance(&mut inner, 32, 30, 31, replace).code, 0);
            if abandoned_first {
                let cancel = WirePlacementStep::CancelStagedMove {
                    move_id: 32,
                    node: 4,
                };
                assert_eq!(advance(&mut inner, 33, 30, 32, cancel).code, 0);
                let abandoned = ReportClusterTransitionRequest::MoveAbandoned {
                    operation_id: 32,
                    namespace: namespace.inner(),
                    partition_incarnation: 1,
                    source_epoch: 1,
                    abandon_op: 15,
                    abandon_checksum: 99,
                };
                assert_eq!(report(&mut inner, abandoned, 34).code, 0);
            }
            if donor_released {
                // A confirmed move records the release of its donor the same way.
                let movement = inner.cluster.moves.get_mut(&32).expect("replacement move");
                movement.released_nodes = node_mask(&[2]);
                inner.cluster.validate().expect("a donor that released");
            }
            assert!(inner.cluster.moves[&32].holds_retained_donors());
            assert_eq!(
                inner.cluster_cleanup(),
                None,
                "the partition is still there"
            );
            let before = inner.cluster.moves[&32].clone();
            let revision = inner.cluster.revision;

            let delete = DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            };
            inner.apply_context = client(40);
            let deleted =
                apply_with_lifecycle_completion(&delete, &mut inner, IggyTimestamp::from(START_US));
            assert_eq!(deleted.code, 0);
            let (updated_op, revision) = if abandoned_first {
                (before.updated_op, revision)
            } else {
                let deleted_op = inner.apply_context.metadata_op;
                (deleted_op, deleted_op)
            };
            let logged = MoveRecord {
                phase: MovePhase::Abandoned,
                updated_op,
                ..before
            };
            assert_eq!(inner.cluster.moves[&32], logged, "a logged delete");
            assert_eq!(inner.cluster.revision, revision);

            let step = ReportClusterTransitionRequest::AbandonedDonorsReleased { operation_id: 32 };
            assert_eq!(inner.cluster_cleanup(), Some(step));
            assert_eq!(report(&mut inner, step, 50).code, 0);
            assert_eq!(inner.cluster_cleanup(), None);
            assert_ne!(report(&mut inner, step, 51).code, 0, "released once");
            let released = MoveRecord {
                retained_donors: BTreeMap::new(),
                released_nodes: 0,
                waived_nodes: 0,
                updated_op: 50,
                ..logged
            };
            assert_eq!(inner.cluster.moves[&32], released);
            assert!(!inner.cluster.stores_copies(2, STATIC_ROSTER, &inner));
            let record = inner.cluster.placement(30).expect("evacuate 3");
            let plan = plan_slice(&inner, record, &context, &mut PlacementWalk::default(), 8);
            assert_eq!(plan, PlacementPlan::Step(WirePlacementStep::Settle));
            let revision = inner.cluster.placement(30).expect("evacuate 3").revision;
            assert_eq!(
                advance(&mut inner, 60, 30, revision, WirePlacementStep::Settle).code,
                0
            );
            assert_eq!(inner.cluster.oldest_prunable_move(), Some(32));
            inner.cluster.validate().expect("valid cluster state");
        }
    }

    /// The planner settles an abandoned replacement before it replaces it, so
    /// the new replacement takes the slot that the settle frees.
    #[test]
    fn given_four_moves_in_flight_with_an_abandoned_replacement_when_planning_should_settle_before_replacing()
     {
        let (mut inner, context) = four_moves_with_an_abandoned_replacement();
        let plan = |inner: &StreamsInner| {
            let record = inner.cluster.placement(30).expect("evacuate 3");
            plan_slice(inner, record, &context, &mut PlacementWalk::default(), 8)
        };

        let first = plan(&inner);
        assert_eq!(
            advance(&mut inner, 38, 30, 36, WirePlacementStep::Settle).code,
            0
        );
        let step = plan(&inner);
        let PlacementPlan::Step(
            replace @ WirePlacementStep::ReplaceWaivedTarget { move_id: 32, .. },
        ) = step
        else {
            panic!("expected a replacement of abandoned move 32, got {step:?}");
        };
        let replaced = advance(&mut inner, 39, 30, 38, replace).code;

        assert_eq!(
            (
                first,
                replaced,
                inner
                    .cluster
                    .placement(30)
                    .map(|record| record.inflight.len()),
                inner
                    .cluster
                    .validate()
                    .err()
                    .map(|error| format!("{error:?}")),
            ),
            (
                PlacementPlan::Step(WirePlacementStep::Settle),
                0,
                Some(MAX_PLACEMENT_MOVES_IN_FLIGHT),
                None,
            ),
            "(first plan, result code of the replacement, moves in flight, why the cluster state \
             is invalid)"
        );
    }

    /// A replacement step that comes before that settle must not push the
    /// placement past the cap of moves in flight, though the move it replaces
    /// is one of them. A placement past the cap contradicts itself, so no
    /// snapshot of the cluster state loads.
    #[test]
    fn given_four_moves_in_flight_with_an_abandoned_replacement_when_replacing_it_before_settling_should_refuse()
     {
        let (mut inner, _) = four_moves_with_an_abandoned_replacement();
        let replace = WirePlacementStep::ReplaceWaivedTarget {
            move_id: 32,
            from: 3,
            to: 5,
            primary: 0,
        };

        let code = advance(&mut inner, 38, 30, 36, replace).code;

        assert_eq!(
            (
                code,
                inner
                    .cluster
                    .placement(30)
                    .map(|record| record.inflight.len()),
                inner
                    .cluster
                    .validate()
                    .err()
                    .map(|error| format!("{error:?}")),
            ),
            (
                u32::from(ReportClusterTransitionResult::PlacementRefused),
                Some(MAX_PLACEMENT_MOVES_IN_FLIGHT),
                None,
            ),
            "(result code, moves in flight, why the cluster state is invalid)"
        );
    }

    /// Evacuation 30 of node 3 on six voters, at revision 36 with four moves
    /// in flight. Replacement move 32 of waived move 21 lost its target node 4,
    /// so its source abandoned it, and it waits for a settle. Moves 33 to 35
    /// started while move 32 staged, and take partitions 2 to 4 from node 3 to
    /// node 4. Ops from 38 on are free.
    fn four_moves_with_an_abandoned_replacement() -> (StreamsInner, PlacementContext) {
        const ADDED: std::ops::Range<usize> = 2..5;
        let (mut inner, namespace, mut context) = confirmed_move_with_dead_target();
        add_bound_voter(&mut inner, 17, 5, 0x15, "10.0.0.11");
        let grow = CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: u32::try_from(ADDED.len()).expect("few partitions"),
            },
            partitions: (0..)
                .zip(ADDED)
                .map(|(offset, partition_id)| CreatedPartitionAssignment {
                    partition_id: offset,
                    consensus_group_id: IggyNamespace::new(0, 0, partition_id).inner(),
                    initial_view: 0,
                    members: vec![0, 1, 2],
                })
                .collect(),
        };
        let grow_context = ApplyContext {
            metadata_op: 19,
            ..ApplyContext::default()
        };
        assert_eq!(apply_at(&mut inner, &grow, grow_context).code, 0);
        // Where move 21 put partition 0, members 0, 1 and 3.
        let with_node_3 = inner.cluster.moves[&21].target.clone();
        for partition_id in ADDED {
            let incarnation = partition(&inner, partition_id).created_revision;
            let namespace = IggyNamespace::new(0, 0, partition_id);
            inner.reconfigure_partition(namespace, incarnation, &with_node_3, 1, None);
        }

        let waive = WirePlacementStep::WaiveMoveWait {
            move_id: 21,
            node: 3,
        };
        assert_eq!(advance(&mut inner, 31, 30, 30, waive).code, 0);
        let replace = WirePlacementStep::ReplaceWaivedTarget {
            move_id: 21,
            from: 3,
            to: 4,
            primary: 0,
        };
        assert_eq!(advance(&mut inner, 32, 30, 31, replace).code, 0);
        for (op, partition_id) in (33..).zip(ADDED) {
            let step = WirePlacementStep::Move {
                namespace: IggyNamespace::new(0, 0, partition_id).inner(),
                partition_incarnation: partition(&inner, partition_id).created_revision,
                from: 3,
                to: 4,
                primary: 0,
            };
            assert_eq!(advance(&mut inner, op, 30, op - 1, step).code, 0);
        }
        context.available = node_mask(&[0, 1, 2, 5]);
        context.reachable = node_mask(&[0, 1, 2, 5]);
        context.unreachable = node_mask(&[3, 4]);
        context.sustained_unreachable = node_mask(&[3, 4]);
        let cancel = WirePlacementStep::CancelStagedMove {
            move_id: 32,
            node: 4,
        };
        assert_eq!(advance(&mut inner, 36, 30, 35, cancel).code, 0);
        let abandoned = ReportClusterTransitionRequest::MoveAbandoned {
            operation_id: 32,
            namespace: namespace.inner(),
            partition_incarnation: 1,
            source_epoch: 1,
            abandon_op: 15,
            abandon_checksum: 99,
        };
        assert_eq!(report(&mut inner, abandoned, 37).code, 0);
        assert_eq!(
            inner
                .cluster
                .placement(30)
                .map(|record| record.inflight.len()),
            Some(MAX_PLACEMENT_MOVES_IN_FLIGHT)
        );
        (inner, context)
    }
}
