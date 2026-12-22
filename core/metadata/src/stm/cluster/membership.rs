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

use super::{ClusterState, MAX_CLUSTER_OPERATIONS, MetadataTransitionRecord, MovePhase, node_mask};
use crate::stm::placement_operation::{PlacementPhase, PlacementRecord};
use crate::stm::result::ManageClusterResult;
use crate::stm::stream::StreamsInner;
use consensus::BootstrapPhase;
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::requests::cluster::{WireClusterAction, WirePromoteMetadataVoters};
#[cfg(any(test, feature = "simulator"))]
use std::cell::Cell;

#[cfg(any(test, feature = "simulator"))]
thread_local! {
    static HISTORY_LIMIT: Cell<usize> = const { Cell::new(MAX_CLUSTER_OPERATIONS) };
}

/// Why a metadata membership transition target cannot safely commit or elect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataTargetQuorumError {
    /// Ordered voters of the next metadata configuration.
    pub target_members: Vec<u8>,
    /// Designated first primary of the target configuration.
    pub primary_node: u8,
    /// Minimum voters required to satisfy both replication and view-change quorums.
    pub required_quorum: usize,
    /// Target voters freshly confirmed reachable.
    pub confirmed_members: Vec<u8>,
    /// Target voters not freshly confirmed reachable.
    pub missing_members: Vec<u8>,
    /// Whether the designated target primary is freshly confirmed reachable.
    pub primary_ready: bool,
}

impl std::error::Error for MetadataTargetQuorumError {}

impl std::fmt::Display for MetadataTargetQuorumError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "metadata target {:?} (primary {}) needs {} live voters for replication and \
             view-change quorums, confirmed {:?}, missing {:?}, primary_ready={}",
            self.target_members,
            self.primary_node,
            self.required_quorum,
            self.confirmed_members,
            self.missing_members,
            self.primary_ready
        )
    }
}

/// Checks whether the freshly observed `reachable_mask` satisfies both
/// replication and view-change quorums and designates a ready primary for the
/// ordered `target_members` of a metadata transition.
///
/// # Errors
/// Returns [`MetadataTargetQuorumError`] naming the exact missing voters and
/// required quorum when the target cannot safely commit or recover.
pub fn metadata_target_quorum_check(
    target_members: &[u8],
    primary_node: u8,
    reachable_mask: u32,
) -> Result<(), MetadataTargetQuorumError> {
    let count = u8::try_from(target_members.len()).unwrap_or(0);
    let required_quorum =
        consensus::quorum_replication(count).max(consensus::quorum_view_change(count));
    let mut confirmed_members = Vec::with_capacity(target_members.len());
    let mut missing_members = Vec::with_capacity(target_members.len());
    for &node in target_members {
        if node_mask(&[node]) & reachable_mask != 0 {
            confirmed_members.push(node);
        } else {
            missing_members.push(node);
        }
    }
    let primary_ready =
        target_members.contains(&primary_node) && node_mask(&[primary_node]) & reachable_mask != 0;
    if node_mask(target_members).count_ones() as usize == target_members.len()
        && confirmed_members.len() >= required_quorum
        && primary_ready
    {
        Ok(())
    } else {
        Err(MetadataTargetQuorumError {
            target_members: target_members.to_vec(),
            primary_node,
            required_quorum,
            confirmed_members,
            missing_members,
            primary_ready,
        })
    }
}

/// Lowers the kept history of metadata voter changes and of placement
/// operations on this thread until it is dropped, so a test fills it in a few
/// operations.
#[cfg(any(test, feature = "simulator"))]
pub struct ClusterHistoryLimit(usize);

#[cfg(any(test, feature = "simulator"))]
impl ClusterHistoryLimit {
    /// Keep at most `limit` records of each.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self(HISTORY_LIMIT.replace(limit))
    }
}

#[cfg(any(test, feature = "simulator"))]
impl Drop for ClusterHistoryLimit {
    fn drop(&mut self) {
        HISTORY_LIMIT.set(self.0);
    }
}

#[cfg(any(test, feature = "simulator"))]
pub(in crate::stm) fn cluster_history_limit() -> usize {
    HISTORY_LIMIT.get()
}

#[cfg(not(any(test, feature = "simulator")))]
pub(in crate::stm) const fn cluster_history_limit() -> usize {
    MAX_CLUSTER_OPERATIONS
}

impl ClusterState {
    /// The closed metadata voter change that a full history drops first. The
    /// newest cut stays, because a voter that catches up by state transfer
    /// enters its configuration from that record. The removal of a disk goes
    /// only when nothing else can, because it is the proof that a returning
    /// disk asks for.
    pub(super) fn oldest_prunable_transition(&self) -> Option<u64> {
        let newest_cut = self
            .metadata_transitions
            .values()
            .rev()
            .find(|record| record.is_cut())
            .map(|record| record.operation_id);
        let prunable = || {
            self.metadata_transitions.values().filter(|record| {
                !record.is_open()
                    && Some(record.operation_id) != newest_cut
                    && !record.source.members.iter().any(|node| {
                        self.removed_metadata_voter(*node)
                            .is_some_and(|removal| removal.operation_id == record.operation_id)
                    })
            })
        };
        prunable()
            .find(|record| !self.proves_removal(record))
            .or_else(|| prunable().next())
            .map(|record| record.operation_id)
    }

    /// Whether `record` is the removal that a returning disk would be told of.
    fn proves_removal(&self, record: &MetadataTransitionRecord) -> bool {
        record.is_cut()
            && record
                .source
                .members
                .iter()
                .enumerate()
                .filter(|(_, node)| !record.target.members.contains(node))
                .any(|(index, node)| {
                    let disk = if record.source.epoch == 0 {
                        self.static_binding(*node)
                    } else {
                        record.source.incarnations.get(index).copied()
                    };
                    disk.and_then(|disk| self.metadata_removal_of(*node, disk))
                        .is_some_and(|removal| removal.operation_id == record.operation_id)
                })
    }

    /// Return the next manual voter set only when ordinary admission can accept the change.
    #[must_use]
    pub fn proposed_metadata_target(
        &self,
        action: &WireClusterAction,
        static_roster: u32,
        streams: &StreamsInner,
    ) -> Option<(Vec<u8>, u8)> {
        if let WireClusterAction::RemoveMetadataVoter { node, .. } = action
            && (self.stores_copies(*node, static_roster, streams)
                || self.store_duty(*node, static_roster, streams).is_some())
        {
            return None;
        }
        self.next_metadata_target_for_action(action, static_roster)
    }

    /// Computes the ordered target voters and designated primary of the next
    /// metadata transition that `action` would authorize, or `None` when
    /// `action` is not a direct metadata membership change or would fail
    /// structural checks before quorum admission.
    #[must_use]
    fn next_metadata_target_for_action(
        &self,
        action: &WireClusterAction,
        static_roster: u32,
    ) -> Option<(Vec<u8>, u8)> {
        let source = self.metadata_source(static_roster).ok()?;
        match action {
            WireClusterAction::PromoteMetadataVoters(promotion) => {
                if promotion.nodes.is_empty()
                    || node_mask(&promotion.nodes).count_ones() as usize != promotion.nodes.len()
                {
                    return None;
                }
                if promotion.nodes.iter().any(|node| {
                    source.members.contains(node)
                        || self.removed_metadata_voter(*node).is_some()
                        || !self.bound_nodes().any(|bound| bound.slot.get() == *node)
                }) {
                    return None;
                }
                let mut members = source.members;
                members.extend_from_slice(&promotion.nodes);
                members
                    .contains(&promotion.primary_node)
                    .then_some((members, promotion.primary_node))
            }
            WireClusterAction::RemoveMetadataVoter { node, primary_node } => {
                if !source.members.contains(node) {
                    return None;
                }
                let members: Vec<u8> = source
                    .members
                    .into_iter()
                    .filter(|member| member != node)
                    .collect();
                if !members.contains(primary_node) {
                    return None;
                }
                Some((members, *primary_node))
            }
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::CancelAdmission { .. }
            | WireClusterAction::CancelOperation { .. }
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::EvacuateNode { .. }
            | WireClusterAction::RedistributeNodes { .. }
            | WireClusterAction::ReplaceNode { .. }
            | WireClusterAction::MaintainNode { .. }
            | WireClusterAction::ActivateRelease { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::ImportCatalog(_) => None,
        }
    }

    /// Computes the ordered target voters and designated primary of the next
    /// metadata transition a placement operation in
    /// `AwaitingMetadataMembership` would authorize.
    #[must_use]
    pub fn next_metadata_target_for_placement(
        &self,
        record: &PlacementRecord,
        primary: u8,
    ) -> Option<(Vec<u8>, u8)> {
        let PlacementPhase::AwaitingMetadataMembership { include, exclude } = record.phase else {
            return None;
        };
        let voters = self.metadata_voters(record.static_roster);
        let promoted: Vec<u8> = (0..CLUSTER_NODE_SLOTS)
            .filter(|node| include & !voters & node_mask(&[*node]) != 0)
            .collect();
        let action = if promoted.is_empty() {
            let removed =
                (0..CLUSTER_NODE_SLOTS).find(|node| exclude & voters & node_mask(&[*node]) != 0)?;
            WireClusterAction::RemoveMetadataVoter {
                node: removed,
                primary_node: primary,
            }
        } else {
            WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
                nodes: promoted,
                primary_node: primary,
            })
        };
        self.next_metadata_target_for_action(&action, record.static_roster)
    }

    pub(super) fn cancel_metadata_transition(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
    ) -> Result<u64, ManageClusterResult> {
        let transition_request_id = {
            let record = self
                .metadata_transitions
                .get_mut(&operation_id)
                .ok_or(ManageClusterResult::OperationNotFound)?;
            match record.phase {
                BootstrapPhase::Authorized => {}
                BootstrapPhase::Cut { .. } => return Err(ManageClusterResult::CutCommitted),
                BootstrapPhase::Confirmed { .. } | BootstrapPhase::Cancelled => {
                    return Err(ManageClusterResult::OperationFinished);
                }
            }
            record.phase = BootstrapPhase::Cancelled;
            record.updated_op = metadata_op;
            record.request_id
        };
        // Stop any owning placement from immediately re-authorizing the
        // cancelled metadata membership step on its next coordinator tick.
        for placement in self.placements.values_mut() {
            if placement.request_id == transition_request_id
                && matches!(
                    placement.phase,
                    PlacementPhase::AwaitingMetadataMembership { .. }
                )
            {
                placement.phase = PlacementPhase::Cancelled;
                placement.revision = metadata_op;
            }
        }
        Ok(operation_id)
    }

    pub(super) fn cancel_move(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
    ) -> Result<u64, ManageClusterResult> {
        let record = self
            .moves
            .get_mut(&operation_id)
            .ok_or(ManageClusterResult::OperationNotFound)?;
        match record.phase {
            MovePhase::Staging => {
                if !record.retained_donors.is_empty() {
                    return Err(ManageClusterResult::OperationActive);
                }
                record.phase = MovePhase::Cancelling;
                record.updated_op = metadata_op;
                Ok(operation_id)
            }
            MovePhase::Completed | MovePhase::Abandoned => {
                Err(ManageClusterResult::OperationFinished)
            }
            MovePhase::CutCommitted { .. } | MovePhase::Confirmed { .. } => {
                Err(ManageClusterResult::CutCommitted)
            }
            MovePhase::Cancelling => Err(ManageClusterResult::AdmissionRefused),
        }
    }
}
