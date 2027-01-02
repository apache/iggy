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

use super::{
    AdmissionState, ClusterState, MAX_CLUSTER_OPERATIONS, MetadataTransitionRecord, MovePhase,
    StoredConfiguration, node_mask,
};
use crate::cluster_evidence::TargetVoters;
use crate::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
use crate::stm::result::{ManageClusterResult, ReportClusterTransitionResult};
use crate::stm::stream::StreamsInner;
use consensus::BootstrapPhase;
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ReportClusterTransitionRequest, WireClusterAction,
    WirePromoteMetadataVoters,
};
use iggy_common::{IggyError, StorageIncarnation};
#[cfg(any(test, feature = "simulator"))]
use std::cell::Cell;
use std::collections::BTreeSet;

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
    /// Restarted learners that answered and wait for a missing voter.
    pub waiting_members: Vec<u8>,
    /// Whether the designated target primary is freshly confirmed reachable.
    pub primary_ready: bool,
}

impl MetadataTargetQuorumError {
    /// The target voters to restore contact with. A waiting learner is one of
    /// them only when this node misses no other voter.
    #[must_use]
    pub fn unavailable_nodes(&self) -> u32 {
        let missing = node_mask(&self.missing_members);
        if missing == 0 {
            node_mask(&self.waiting_members)
        } else {
            missing
        }
    }
}

impl std::error::Error for MetadataTargetQuorumError {}

impl std::fmt::Display for MetadataTargetQuorumError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "metadata target {:?} (primary {}) needs {} live voters for replication and \
             view-change quorums, confirmed {:?}, missing {:?}, restarted learners that wait \
             for them {:?}, primary_ready={}",
            self.target_members,
            self.primary_node,
            self.required_quorum,
            self.confirmed_members,
            self.missing_members,
            self.waiting_members,
            self.primary_ready
        )
    }
}

/// Checks whether the freshly confirmed `voters` satisfy both replication and
/// view-change quorums and designate a ready primary for the ordered
/// `target_members` of a metadata transition.
///
/// # Errors
/// Returns [`MetadataTargetQuorumError`] naming the exact missing voters and
/// required quorum when the target cannot safely commit or recover.
pub fn metadata_target_quorum_check(
    target_members: &[u8],
    primary_node: u8,
    voters: TargetVoters,
) -> Result<(), MetadataTargetQuorumError> {
    let count = u8::try_from(target_members.len()).unwrap_or(0);
    let required_quorum =
        consensus::quorum_replication(count).max(consensus::quorum_view_change(count));
    let mut confirmed_members = Vec::with_capacity(target_members.len());
    let mut missing_members = Vec::with_capacity(target_members.len());
    let mut waiting_members = Vec::new();
    for &node in target_members {
        if node_mask(&[node]) & voters.confirmed != 0 {
            confirmed_members.push(node);
        } else if node_mask(&[node]) & voters.waiting != 0 {
            waiting_members.push(node);
        } else {
            missing_members.push(node);
        }
    }
    let primary_ready = target_members.contains(&primary_node)
        && node_mask(&[primary_node]) & voters.confirmed != 0;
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
            waiting_members,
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

impl StreamsInner {
    /// The step that the metadata primary proposes next to clean up: release
    /// donors nothing can take over, record a released disk, drop the store
    /// release of a voter that stays, or make room in a full voter change
    /// history.
    #[must_use]
    pub fn cluster_cleanup(&self) -> Option<ReportClusterTransitionRequest> {
        if self.cluster.activation.active().is_some() || self.cluster.metadata_sealed() {
            return None;
        }
        self.abandoned_donor_holder()
            .map(
                |operation_id| ReportClusterTransitionRequest::AbandonedDonorsReleased {
                    operation_id,
                },
            )
            .or_else(|| {
                self.cluster.unrecorded_released_disk().map(|(node, disk)| {
                    ReportClusterTransitionRequest::ReleasedDiskRecorded {
                        node,
                        incarnation: disk.into(),
                    }
                })
            })
            .or_else(|| {
                self.cluster.stale_store_release().map(|(node, disk)| {
                    ReportClusterTransitionRequest::StoreReleaseDropped {
                        node,
                        incarnation: disk.into(),
                    }
                })
            })
            .or_else(|| {
                self.cluster
                    .metadata_history_full()
                    .then(|| self.cluster.oldest_prunable_transition())
                    .flatten()
                    .map(
                        |operation_id| ReportClusterTransitionRequest::MetadataTransitionPruned {
                            operation_id,
                        },
                    )
            })
    }
}

impl ClusterState {
    /// Whether the metadata group committed the cut out of configuration
    /// `epoch`: voters of a later epoch, or a cut or confirmed change out of it
    /// or out of a later one. The cut is the last op of its epoch, so state
    /// that holds it holds every op of that epoch.
    #[must_use]
    pub(crate) fn passed_metadata_cut(&self, epoch: u64) -> bool {
        self.metadata_configuration()
            .is_some_and(|configuration| configuration.epoch > epoch)
            || self.metadata_transitions.values().any(|record| {
                record.source.epoch >= epoch
                    && matches!(
                        record.phase,
                        BootstrapPhase::Cut { .. } | BootstrapPhase::Confirmed { .. }
                    )
            })
    }

    /// Whether this state holds the cut out of configuration `epoch` below
    /// `op`, the op of this state. The history can drop the record of that
    /// cut. A later configuration then took effect one op above it, and a
    /// later cut sits above it, so either puts every op of this state from
    /// there up past it.
    #[must_use]
    pub(crate) fn metadata_cut_below(&self, epoch: u64, op: u64) -> bool {
        self.metadata_configuration()
            .is_some_and(|configuration| configuration.epoch > epoch)
            || self
                .metadata_transitions
                .values()
                .any(|record| match record.phase {
                    BootstrapPhase::Cut { cut_op, .. }
                    | BootstrapPhase::Confirmed { cut_op, .. } => {
                        record.source.epoch > epoch || (record.source.epoch == epoch && cut_op < op)
                    }
                    BootstrapPhase::Authorized | BootstrapPhase::Cancelled => false,
                })
    }

    /// Whether the next metadata voter change waits until a closed one is dropped.
    #[must_use]
    pub fn metadata_history_full(&self) -> bool {
        self.metadata_transitions.len() >= cluster_history_limit()
    }

    /// Refuse a new metadata voter change while the history has no room.
    pub(super) fn admit_metadata_transition(&self) -> Result<(), IggyError> {
        if !self.metadata_history_full() || self.metadata_transition().is_some() {
            return Ok(());
        }
        Err(if self.oldest_prunable_transition().is_some() {
            IggyError::TransientNotAccepted
        } else {
            IggyError::ClusterHistoryFull
        })
    }

    /// Drop the closed voter change `operation_id` from a full history.
    pub(super) fn prune_metadata_transition(
        &mut self,
        operation_id: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        if !self.metadata_transitions.contains_key(&operation_id) {
            return Err(ReportClusterTransitionResult::OperationNotFound);
        }
        if !self.metadata_history_full() || self.oldest_prunable_transition() != Some(operation_id)
        {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        self.drop_metadata_transition(operation_id);
        Ok(())
    }

    pub(super) fn drop_metadata_transition(&mut self, operation_id: u64) {
        let _: Option<MetadataTransitionRecord> = self.metadata_transitions.remove(&operation_id);
        self.requests
            .retain(|_, record| record.operation_id != operation_id);
    }

    /// Legacy pre-revision-22 rule that an authorization applies to a full
    /// history, kept strictly for deterministic WAL replay.
    pub(super) fn oldest_prunable_transition_legacy(&self) -> Option<u64> {
        self.metadata_transitions
            .values()
            .find(|record| !record.is_open() && !self.holds_current_removal(record))
            .map(|record| record.operation_id)
    }

    /// Whether `record` is the removal that keeps a source member of it out.
    pub(super) fn holds_current_removal(&self, record: &MetadataTransitionRecord) -> bool {
        record.source.members.iter().any(|node| {
            self.removed_metadata_voter(*node)
                .is_some_and(|removal| removal.operation_id == record.operation_id)
        })
    }

    /// The closed metadata voter change that a full history drops first. The
    /// newest cut stays, because a voter that catches up by state transfer
    /// enters its configuration from that record. The removal of a disk goes
    /// only when nothing else can, because it is the proof that a returning
    /// disk asks for.
    pub(super) fn oldest_prunable_transition(&self) -> Option<u64> {
        let mut newest_binds = [0; CLUSTER_NODE_SLOTS as usize];
        for (operation_id, admission) in &self.admissions {
            if admission.state == AdmissionState::Bound
                && let Some(bind) = newest_binds.get_mut(usize::from(admission.slot.get()))
            {
                *bind = *operation_id;
            }
        }
        let mut newest_cut = None;
        let mut named_slots = 0_u32;
        let mut named_disks = BTreeSet::new();
        let mut prunable = None;
        let mut without_proof = None;
        for (operation_id, record) in self.metadata_transitions.iter().rev() {
            let mut holds_current_removal = false;
            let mut proves_removal = false;
            if record.is_cut() {
                let removed =
                    node_mask(&record.source.members) & !node_mask(&record.target.members);
                // A newer cut that names the slot or the disk decides on it.
                holds_current_removal = record.source.members.iter().any(|node| {
                    removed & !named_slots & node_mask(&[*node]) != 0
                        && newest_binds
                            .get(usize::from(*node))
                            .is_none_or(|bind| bind <= operation_id)
                });
                proves_removal = self.configured_disks(&record.source).any(|(node, disk)| {
                    removed & node_mask(&[node]) != 0 && !named_disks.contains(&(node, disk))
                });
                named_slots |=
                    node_mask(&record.source.members) | node_mask(&record.target.members);
                named_disks.extend(self.configured_disks(&record.source));
                named_disks.extend(self.configured_disks(&record.target));
                newest_cut = newest_cut.or(Some(*operation_id));
            }
            if record.is_open() || newest_cut == Some(*operation_id) || holds_current_removal {
                continue;
            }
            prunable = Some(*operation_id);
            if !proves_removal {
                without_proof = Some(*operation_id);
            }
        }
        without_proof.or(prunable)
    }

    /// The disk that `configuration` binds to each of its voters.
    fn configured_disks(
        &self,
        configuration: &StoredConfiguration,
    ) -> impl Iterator<Item = (u8, StorageIncarnation)> {
        configuration
            .members
            .iter()
            .enumerate()
            .filter_map(|(index, node)| {
                let disk = if configuration.epoch == 0 {
                    self.static_binding(*node)
                } else {
                    configuration.incarnations.get(index).copied()
                };
                disk.filter(|disk| disk.is_bound())
                    .map(|disk| (*node, disk))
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
            | WireClusterAction::BeginUntrimmedMigration { .. }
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

    /// The metadata voter change that a cancel of a placement in `request`
    /// must name instead, for the primary to propose: the open change that
    /// the placement started, or its removal of a voter that confirmed and
    /// that no cancel undoes. Cancelling the change also stops the placement
    /// waiting for it in the same step, and is refused once the cut
    /// committed. A retry of a cancel that committed this way names it again,
    /// also once the placement left the history, which weakens the check of a
    /// reused request id. Only the primary redirects, before it proposes the
    /// cancel.
    #[must_use]
    pub fn placement_voter_change_to_cancel(&self, request: &ManageClusterRequest) -> Option<u64> {
        let WireClusterAction::CancelOperation { operation_id } = request.action else {
            return None;
        };
        let Some(placement) = self.placements.get(&operation_id) else {
            return self.pruned_placement_voter_change(request, operation_id);
        };
        let change = self.placement_voter_change(placement)?;
        let redirected = ManageClusterRequest {
            action: WireClusterAction::CancelOperation {
                operation_id: change.operation_id,
            },
            ..request.clone()
        };
        let redirect = if self.requests.contains_key(&request.request_id) {
            self.matches_legacy_request(&redirected)
        } else {
            placement.is_active()
                && (change.is_open() || (change.is_confirmed() && change.removed_nodes() != 0))
        };
        redirect.then_some(change.operation_id)
    }

    /// Whether a first cancel of `request` could commit right after a step
    /// of its placement that the primary did not commit yet, such as the one
    /// that starts its voter change or confirms it, so it waits until that
    /// step leaves the metadata pipeline. A primary that took over can have
    /// those steps pending while its committed phase is still `Moving`.
    #[must_use]
    pub fn placement_cancel_races_voter_change(&self, request: &ManageClusterRequest) -> bool {
        let WireClusterAction::CancelOperation { operation_id } = request.action else {
            return false;
        };
        !self.requests.contains_key(&request.request_id)
            && self.placement(operation_id).is_some_and(|placement| {
                placement.is_active() && !matches!(placement.kind, PlacementKind::Maintain { .. })
            })
    }

    /// Whether no cancel stops `placement` any more: the cut of its voter
    /// change that removes a voter committed, so the placement completes.
    #[must_use]
    pub fn placement_cancel_closed(&self, placement: &PlacementRecord) -> bool {
        self.placement_voter_change(placement)
            .is_some_and(|change| change.is_cut() && change.removed_nodes() != 0)
    }

    /// The newest metadata voter change that `placement` started.
    fn placement_voter_change(
        &self,
        placement: &PlacementRecord,
    ) -> Option<&MetadataTransitionRecord> {
        self.metadata_transitions
            .values()
            .rev()
            // A request id is free again once its records were pruned, so an
            // older change can carry it. A placement starts its own changes
            // after its first op.
            .find(|record| {
                record.request_id == placement.request_id
                    && record.operation_id > placement.operation_id
            })
    }

    /// The voter change that the retry `request` of a cancel redirected to it
    /// names again once the placement `operation_id` left the history. The
    /// pruning drops the request record of the placement but keeps the record
    /// of the cancel, which names the change. The change must be one that a
    /// placement started, the history must no longer hold that placement, and
    /// `operation_id` must name no operation that the history holds and be
    /// older than the change. An operation id is the metadata op that started
    /// the operation, so ids order operations by their start, and a placement
    /// starts its voter changes after its own op: only an id below the change
    /// can be its placement.
    ///
    /// This weakens the check of a reused request id. The history no longer
    /// tells which placement the cancel named, so the retry of a request id
    /// that cancelled the change may name any id below the change that the
    /// history does not hold. Such a request gets the reply of the first
    /// cancel, where a history that holds the placement answers
    /// `RequestMismatch`. An unknown id above the change, or one the history
    /// holds, still gets `RequestMismatch`, and so does a request whose record
    /// names a change that a request started.
    fn pruned_placement_voter_change(
        &self,
        request: &ManageClusterRequest,
        operation_id: u64,
    ) -> Option<u64> {
        let record = self.requests.get(&request.request_id)?;
        let change = self.metadata_transitions.get(&record.operation_id)?;
        // A request that started a change keeps a record that names the
        // change. A change that a placement started carries the request id of
        // the placement, whose record names the placement or went with it.
        let placement_started = self
            .requests
            .get(&change.request_id)
            .is_none_or(|own| own.operation_id != change.operation_id);
        // While the history holds the placement, a retry names it.
        let placement_held = self.placements.values().any(|placement| {
            placement.request_id == change.request_id
                && placement.operation_id < change.operation_id
        });
        let redirected = ManageClusterRequest {
            action: WireClusterAction::CancelOperation {
                operation_id: change.operation_id,
            },
            ..request.clone()
        };
        (placement_started
            && !placement_held
            && operation_id < change.operation_id
            && !self.holds_operation(operation_id)
            && self.matches_legacy_request(&redirected))
        .then_some(change.operation_id)
    }

    /// Whether the history holds the operation `operation_id` of any kind.
    fn holds_operation(&self, operation_id: u64) -> bool {
        self.admissions.contains_key(&operation_id)
            || self.metadata_transitions.contains_key(&operation_id)
            || self.placements.contains_key(&operation_id)
            || self.moves.contains_key(&operation_id)
            || self.activation.operation(operation_id).is_some()
            || self.migration.operation(operation_id).is_some()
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
