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

//! The replicated cluster membership: the admissions of joining nodes, the
//! disks they bind, and the moves, placements and voter transitions that
//! change which nodes serve each group.

use crate::stm::activation::{
    ActivationError, ActivationGroupKey, ActivationOperation, ActivationReceipt, ActivationRequest,
    ActivationState,
};
use crate::stm::import::apply_import_catalog;
use crate::stm::migration::MigrationState;
use crate::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
use crate::stm::result::{
    ApplyReply, BindClusterNodeResult, ManageClusterResult, ReportClusterTransitionResult,
    result_code,
};
use crate::stm::snapshot::SnapshotError;
use crate::stm::store_duties::StoreDuties;
use crate::stm::stream::StreamsInner;
use crate::stm::{ApplyContext, StateHandler};
use bytes::Bytes;
pub use consensus::BootstrapPhase;
use consensus::client_table::RESERVED_CLIENT_ID;
use consensus::{
    ConfigurationEpoch, ConfigurationError, GroupConfiguration, REPLICAS_MAX, ReplicaSet,
    metadata_target_digest, target_view_after,
};
use iggy_binary_protocol::consensus::RESULT_COUNT_LEN;
use iggy_binary_protocol::primitives::cluster::{CLUSTER_NODE_SLOTS, PartitionStoreBlocker};
use iggy_binary_protocol::requests::cluster::{
    BindClusterNodeRequest, ManageClusterRequest, ManageClusterResolvedRequest,
    ReportClusterTransitionRequest, WireAdmitNode, WireClusterAction, WireMovePartition,
    WirePromoteMetadataVoters,
};
use iggy_binary_protocol::responses::cluster::ManageClusterResponse;
use iggy_binary_protocol::{WireDecode, WireEncode};
pub use iggy_common::MAX_ADMISSION_TTL_US;
use iggy_common::{
    ClusterNodeEndpoint, ClusterNodeId, ClusterOperationState, IggyError, IggyTimestamp,
    JoinGrantVerifier, StorageIncarnation,
};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, BTreeSet};
use std::mem;
use std::ops::Bound::{Excluded, Unbounded};

mod membership;
mod moves;
#[cfg(any(test, feature = "simulator"))]
pub use membership::ClusterHistoryLimit;
pub(in crate::stm) use membership::cluster_history_limit;
pub use membership::{MetadataTargetQuorumError, metadata_target_quorum_check};

/// Most admission operations kept, most partition moves and most placement
/// operations. A full history drops its oldest finished record with its
/// request identities, or refuses when none can go.
pub const MAX_CLUSTER_OPERATIONS: usize = 1024;
/// An admission and at most one cancellation name each admission, a start
/// and at most one cancellation each placement, one request each move and
/// each metadata voter change.
const MAX_CLUSTER_REQUESTS: usize = 6 * MAX_CLUSTER_OPERATIONS;
const REQUEST_FINGERPRINT_CONTEXT: &str = "apache.iggy cluster request v1";

/// The replicated cluster membership. Every map is ordered, so equal states
/// write equal snapshot bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ClusterState {
    /// The metadata op of the last membership change, 0 before the first.
    pub revision: u64,
    /// The admission operations by operation id, at most
    /// [`MAX_CLUSTER_OPERATIONS`].
    pub admissions: BTreeMap<u64, AdmissionRecord>,
    /// The applied request identities by request id, so a retry returns its
    /// operation. Each names an operation in exactly one of `admissions`,
    /// `moves`, `metadata_transitions` and `placements`.
    pub requests: BTreeMap<u128, RequestRecord>,
    /// The disk each static roster node runs on, recorded once by the node.
    /// `#[serde(default)]` so a version 22 snapshot restores with none.
    #[serde(default)]
    pub static_bindings: BTreeMap<u8, StorageIncarnation>,
    /// Partition moves by operation id. `#[serde(default)]` so a version 22
    /// snapshot restores with none.
    #[serde(default)]
    pub moves: BTreeMap<u64, MoveRecord>,
    /// The metadata group's voters once a transition of its own confirmed,
    /// `None` while the static roster holds them. `#[serde(default)]` so a
    /// snapshot written before it restores with none.
    #[serde(default)]
    pub metadata_configuration: Option<StoredConfiguration>,
    /// Transitions of the metadata group's own voters by operation id.
    #[serde(default)]
    pub metadata_transitions: BTreeMap<u64, MetadataTransitionRecord>,
    /// Evacuations, redistributions, replacements and maintenance windows by
    /// operation id. `#[serde(default)]` so an older snapshot restores with
    /// none.
    #[serde(default)]
    pub placements: BTreeMap<u64, PlacementRecord>,
    /// Which node claims the store root, and which nodes settled their store
    /// objects. `#[serde(default)]` so an older snapshot restores with none.
    #[serde(default)]
    pub store: StoreDuties,
    /// Release activation history and the current activation, if any.
    #[serde(default)]
    pub activation: ActivationState,
    /// Migration exports and imports with the generation floor. Admitted only
    /// after an activation.
    #[serde(default)]
    pub migration: MigrationState,
    /// Each disk that an evacuation or a replacement released, by slot. No
    /// admission binds one again, also after both histories dropped it. The
    /// first disk of a static slot stays in `static_bindings` instead.
    #[serde(default)]
    pub released_disks: BTreeSet<(u8, StorageIncarnation)>,
}

impl Serialize for ClusterState {
    /// A snapshot reads fields by position, so a trailing field is left out
    /// only while every field after it is empty too.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        const LEADING_FIELDS: usize = 9;
        let Self {
            revision,
            admissions,
            requests,
            static_bindings,
            moves,
            metadata_configuration,
            metadata_transitions,
            placements,
            store,
            activation,
            migration,
            released_disks,
        } = self;
        let trailing = if !released_disks.is_empty() {
            3
        } else if !migration.is_empty() {
            2
        } else {
            usize::from(!activation.is_empty())
        };
        let mut state = serializer.serialize_struct("ClusterState", LEADING_FIELDS + trailing)?;
        state.serialize_field("revision", revision)?;
        state.serialize_field("admissions", admissions)?;
        state.serialize_field("requests", requests)?;
        state.serialize_field("static_bindings", static_bindings)?;
        state.serialize_field("moves", moves)?;
        state.serialize_field("metadata_configuration", metadata_configuration)?;
        state.serialize_field("metadata_transitions", metadata_transitions)?;
        state.serialize_field("placements", placements)?;
        state.serialize_field("store", store)?;
        if trailing > 0 {
            state.serialize_field("activation", activation)?;
        }
        if trailing > 1 {
            state.serialize_field("migration", migration)?;
        }
        if trailing > 2 {
            state.serialize_field("released_disks", released_disks)?;
        }
        state.end()
    }
}

/// One admission operation. Its id is the metadata op that created it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionRecord {
    /// The metadata op that created the admission, its key in
    /// [`ClusterState::admissions`].
    pub operation_id: u64,
    /// The request identity that created the admission.
    pub request_id: u128,
    /// The node slot the admission holds.
    pub slot: ClusterNodeId,
    /// The endpoints of the joining node.
    pub endpoint: ClusterNodeEndpoint,
    /// The rack of the joining node, when the request named one.
    pub rack: Option<String>,
    /// `None` once cancelled, so no secret binds the operation again.
    pub verifier: Option<JoinGrantVerifier>,
    /// The disk that bound the admission, `StorageIncarnation::UNBOUND` until
    /// a bind.
    pub bound_incarnation: StorageIncarnation,
    /// The prepare timestamp of the admission, in microseconds.
    pub created_at_us: u64,
    /// The prepare timestamp after which no disk binds.
    pub expires_at_op_timestamp: u64,
    /// The metadata op of the last change: the admission, the bind, the
    /// cancellation or the release.
    pub updated_op: u64,
    /// The durable state, which [`Self::state_at`] reads at a time.
    pub state: AdmissionState,
    /// The certificate fingerprint the joining node presented at its bind,
    /// `None` without one. No two bound nodes present the same one.
    #[serde(default)]
    pub certificate: Option<[u8; 32]>,
}

/// What a committed bind of a joining node's disk answered.
#[derive(Debug, Clone)]
pub enum NodeBinding {
    /// `existing` when the disk held the slot before.
    Bound(ManageClusterResponse),
    /// The admission is unknown, expired, cancelled or bound to another disk.
    Refused(IggyError),
}

/// The durable part of an admission's state, see [`AdmissionRecord::state_at`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdmissionState {
    /// Waiting for the joining node to bind its disk. Past
    /// `expires_at_op_timestamp`, [`AdmissionRecord::state_at`] reads it as
    /// expired.
    Pending,
    /// The joining node bound its disk.
    Bound,
    /// A cancellation ended the admission before a bind.
    Cancelled,
    /// A completed evacuation or replacement retired the disk that the
    /// admission bound.
    Released,
}

/// A request identity the cluster applied, with what it asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestRecord {
    /// The `blake3` key of what the request asked for, without its identity
    /// and expected revision. A retry with the same identity must match it.
    pub fingerprint: [u8; 32],
    /// The operation the request started or changed.
    pub operation_id: u64,
}

/// One move of a partition's consensus group to another ordered voter set.
/// Its id is the metadata op that created it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveRecord {
    /// The metadata op that created the move, its key in
    /// [`ClusterState::moves`].
    pub operation_id: u64,
    /// The request identity that started the move, the identity of its
    /// placement for a move that a placement started.
    pub request_id: u128,
    /// The packed namespace of the partition, which names its consensus group.
    pub namespace: u64,
    /// The `created_revision` of the partition incarnation that moves.
    pub partition_incarnation: u64,
    /// The voters of the partition before the move.
    pub source: StoredConfiguration,
    /// The voters of the partition after the move.
    pub target: StoredConfiguration,
    /// The target node that leads the target configuration.
    pub primary_node: u8,
    /// Where the move stands.
    pub phase: MovePhase,
    /// Bit `n` for each target node known to store the target configuration.
    pub acked_nodes: u32,
    /// Bit `n` for each source-only node whose release committed.
    pub released_nodes: u32,
    /// The prepare timestamp of the op that created the move, in
    /// microseconds.
    pub created_at_us: u64,
    /// The metadata op of the last change of the record.
    pub updated_op: u64,
    /// Bit `n` for each incoming node the source primary last reported staged.
    #[serde(default)]
    pub staged_nodes: u32,
    /// The last store check each source or target node reported, by node:
    /// why the check could not complete, `None` once it did.
    #[serde(default)]
    pub store_checks: BTreeMap<u8, Option<PartitionStoreBlocker>>,
    /// Bit `n` for each leaving node whose wait was waived because it is
    /// sustained unreachable. Never counted as a durable target witness in
    /// `acked_nodes` or as a proven disk drop in `released_nodes`.
    #[serde(default)]
    pub waived_nodes: u32,
    /// The deciding source op and checksum when the source explicitly cancelled this move.
    #[serde(default)]
    pub abandonment: Option<(u64, u128)>,
    /// Retained source-only donors inherited from a superseded move whose target
    /// had a waived node, mapped from node slot to its source disk incarnation.
    #[serde(default)]
    pub retained_donors: BTreeMap<u8, StorageIncarnation>,
    /// Replacement move id that superseded this confirmed move after a target
    /// node was waived.
    #[serde(default)]
    pub superseded_by: Option<u64>,
}

/// Where a partition move stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MovePhase {
    /// The source configuration serves the partition while the target nodes
    /// copy it.
    Staging,
    /// The source partition log must resolve the pending cancellation and
    /// any competing cut.
    Cancelling,
    /// The source configuration committed its last op at `cut_op`.
    CutCommitted {
        /// The last committed op of the source configuration.
        cut_op: u64,
        /// The checksum of the entry at `cut_op`.
        cut_checksum: u128,
        /// The view in which the source primary proposed the cut.
        cut_view: u32,
        /// The first view of the target configuration.
        target_view: u32,
    },
    /// The target configuration committed its first op and the partition
    /// names it.
    Confirmed {
        /// The last committed op of the source configuration.
        cut_op: u64,
        /// The checksum of the entry at `cut_op`.
        cut_checksum: u128,
        /// The first view of the target configuration.
        target_view: u32,
        /// The first committed op of the target configuration.
        confirm_op: u64,
    },
    /// Every source-only node released its copy.
    Completed,
    /// The partition was deleted before the move completed.
    Abandoned,
}

/// One ordered voter set, as a partition move stores it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredConfiguration {
    /// The configuration epoch. Each transition adds one, and epoch 0 is the
    /// configuration that a static roster derives.
    pub epoch: u64,
    /// Node ids in member order.
    pub members: Vec<u8>,
    /// Empty at epoch 0, otherwise the disk of each member in member order.
    pub incarnations: Vec<StorageIncarnation>,
}

/// One change of the metadata group's own voters. Its id is the metadata op
/// that authorized it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataTransitionRecord {
    /// The metadata op that authorized the change, its key in
    /// [`ClusterState::metadata_transitions`].
    pub operation_id: u64,
    /// The request identity that started the change, the identity of its
    /// placement for a change that a placement started.
    pub request_id: u128,
    /// The metadata voters before the change.
    pub source: StoredConfiguration,
    /// The metadata voters after the change.
    pub target: StoredConfiguration,
    /// The target voter that leads the target configuration first.
    pub primary_node: u8,
    /// Bit `n` for each promoted node that stored the authorization on its disk.
    pub staged_nodes: u32,
    /// Where the change stands.
    pub phase: BootstrapPhase,
    /// The prepare timestamp of the op that authorized the change, in
    /// microseconds.
    pub created_at_us: u64,
    /// The metadata op of the last change of the record.
    pub updated_op: u64,
}

/// The partition a move names, as the committed tree holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MoveSubject {
    pub(crate) namespace: IggyNamespace,
    pub(crate) partition_incarnation: u64,
    pub(crate) source: StoredConfiguration,
    pub(crate) transition: Option<u64>,
}

impl ClusterState {
    /// The admission operation `operation_id`, `None` when it is unknown or
    /// was dropped from a full history.
    #[must_use]
    pub fn admission(&self, operation_id: u64) -> Option<&AdmissionRecord> {
        self.admissions.get(&operation_id)
    }

    /// The operation the request `request_id` started or changed.
    #[must_use]
    pub fn operation_of_request(&self, request_id: u128) -> Option<&AdmissionRecord> {
        self.requests
            .get(&request_id)
            .and_then(|record| self.admissions.get(&record.operation_id))
    }

    /// The admission still waiting for its node at `now_us`, at most one.
    #[must_use]
    pub fn active_operation(&self, now_us: u64) -> Option<&AdmissionRecord> {
        self.admissions
            .values()
            .find(|admission| admission.state_at(now_us) == ClusterOperationState::Pending)
    }

    /// The admitted nodes that hold their slot at `now_us`, in slot order.
    pub fn admitted_nodes(&self, now_us: u64) -> impl Iterator<Item = &AdmissionRecord> {
        self.in_slot_order(move |admission| admission.holds_slot(now_us))
    }

    /// The admitted nodes whose disk is bound, in slot order.
    pub fn bound_nodes(&self) -> impl Iterator<Item = &AdmissionRecord> {
        self.in_slot_order(|admission| admission.state == AdmissionState::Bound)
    }

    /// The partition move `operation_id`, `None` when it is unknown or was
    /// dropped from a full history.
    #[must_use]
    pub fn move_record(&self, operation_id: u64) -> Option<&MoveRecord> {
        self.moves.get(&operation_id)
    }

    /// The disk static node `slot` recorded.
    #[must_use]
    pub fn static_binding(&self, slot: u8) -> Option<StorageIncarnation> {
        self.static_bindings.get(&slot).copied()
    }

    /// The metadata group's committed voters, `None` while the static roster
    /// holds them.
    #[must_use]
    pub const fn metadata_configuration(&self) -> Option<&StoredConfiguration> {
        self.metadata_configuration.as_ref()
    }

    /// The node count of the roster the cluster formed with, once the metadata
    /// group left it. Its first transition needs every static disk bound.
    #[must_use]
    pub fn static_roster_size(&self) -> Option<usize> {
        self.metadata_configuration
            .as_ref()
            .map(|_| self.static_bindings.len())
    }

    /// The transition of the metadata group that is still open, at most one.
    #[must_use]
    pub fn metadata_transition(&self) -> Option<&MetadataTransitionRecord> {
        self.metadata_transitions
            .values()
            .find(|record| record.is_open())
    }

    /// The newest cut or confirmed change of the metadata voters that names
    /// `node`, when it removed `node` and no later admission bound a disk in
    /// the slot of `node`.
    #[must_use]
    pub fn removed_metadata_voter(&self, node: u8) -> Option<&MetadataTransitionRecord> {
        let record = self.metadata_transitions.values().rev().find(|record| {
            matches!(
                record.phase,
                BootstrapPhase::Cut { .. } | BootstrapPhase::Confirmed { .. }
            ) && (record.target.members.contains(&node) || record.source.members.contains(&node))
        })?;
        (!record.target.members.contains(&node)
            && !self
                .admissions
                .range((Excluded(record.operation_id), Unbounded))
                .any(|(_, admission)| {
                    admission.slot.get() == node && admission.state == AdmissionState::Bound
                }))
        .then_some(record)
    }

    /// The newest cut or confirmed change of the metadata voters that names
    /// disk `disk` at slot `node`, when it removed that disk. A later disk in
    /// the slot or later transitions do not hide the removal of an older disk.
    #[must_use]
    pub fn metadata_removal_of(
        &self,
        node: u8,
        disk: StorageIncarnation,
    ) -> Option<&MetadataTransitionRecord> {
        let names = |configuration: &StoredConfiguration| {
            configuration
                .members
                .iter()
                .position(|member| *member == node)
                .and_then(|index| {
                    if configuration.epoch == 0 {
                        self.static_binding(node)
                    } else {
                        configuration.incarnations.get(index).copied()
                    }
                })
                == Some(disk)
        };
        if !disk.is_bound() {
            return None;
        }
        let record = self.metadata_transitions.values().rev().find(|record| {
            matches!(
                record.phase,
                BootstrapPhase::Cut { .. } | BootstrapPhase::Confirmed { .. }
            ) && (names(&record.source) || names(&record.target))
        })?;
        (!names(&record.target)).then_some(record)
    }

    /// Whether `node` votes in the metadata group. While the static roster
    /// holds the votes, every node but a bound learner does.
    #[must_use]
    pub fn is_metadata_voter(&self, node: u8) -> bool {
        self.metadata_configuration.as_ref().map_or_else(
            || {
                !self
                    .bound_nodes()
                    .any(|admission| admission.slot.get() == node)
            },
            |configuration| configuration.members.contains(&node),
        )
    }

    /// Whether `node` is currently eligible as a partition-move target voter
    /// on disk `expected`: it must vote in the metadata group, carry no active
    /// removal fence or departing metadata transition, and match `expected`.
    ///
    /// # Errors
    /// Returns a static diagnostic describing the exact eligibility blocker.
    pub fn target_voter_eligible(
        &self,
        node: u8,
        expected: StorageIncarnation,
    ) -> Result<(), &'static str> {
        if !self.is_metadata_voter(node) {
            return Err("a target member is not a metadata voter yet");
        }
        if self.removed_metadata_voter(node).is_some() {
            return Err("a target member was removed from the metadata group");
        }
        if self
            .metadata_transition()
            .is_some_and(|transition| !transition.target.members.contains(&node))
        {
            return Err("a target member is departing in an active metadata transition");
        }
        let current = self
            .bound_nodes()
            .find(|admission| admission.slot.get() == node)
            .map(|admission| admission.bound_incarnation)
            .or_else(|| self.static_binding(node));
        if current != Some(expected) {
            return Err("a target member's bound disk identity changed");
        }
        Ok(())
    }

    /// The metadata group committed its cut and its target has not confirmed,
    /// so no other membership change applies.
    pub(crate) fn metadata_sealed(&self) -> bool {
        self.metadata_transition()
            .is_some_and(|record| matches!(record.phase, BootstrapPhase::Cut { .. }))
    }

    /// Apply one committed membership change at the prepare `timestamp`. A
    /// move reads its partition from `partitions`. A refusal changes nothing.
    pub fn manage(
        &mut self,
        resolved: &ManageClusterResolvedRequest,
        partitions: &StreamsInner,
        context: &ApplyContext,
        timestamp: IggyTimestamp,
    ) -> ApplyReply {
        let request = &resolved.request;
        if request.request_id == 0 {
            return ApplyReply::err(ManageClusterResult::InvalidCommand);
        }
        if let Some(reply) = self.manage_migration(resolved, partitions, context, timestamp) {
            return reply;
        }
        if let Some(reply) = self.manage_activation(resolved, partitions, context, timestamp) {
            return reply;
        }
        let fingerprint = request_fingerprint(request);
        if let Some(record) = self.requests.get(&request.request_id) {
            if record.fingerprint != fingerprint {
                return ApplyReply::err(ManageClusterResult::RequestMismatch);
            }
            return self.operation_reply(record.operation_id, true);
        }
        if request.expected_revision != self.revision {
            return ApplyReply::err(ManageClusterResult::RevisionChanged);
        }
        if self.migration.granted() {
            return ApplyReply::err(ManageClusterResult::Migrated);
        }
        if self.blocks_ordinary_manage(&request.action) {
            return ApplyReply::err(ManageClusterResult::OperationActive);
        }
        let (metadata_op, now_us) = (context.metadata_op, timestamp.as_micros());
        let roster = resolved.static_roster;
        let applied = match &request.action {
            WireClusterAction::ActivateRelease { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::ImportCatalog(_) => Err(ManageClusterResult::InvalidCommand),
            WireClusterAction::AdmitNode(admission) => {
                self.admit(request.request_id, admission, roster, metadata_op, now_us)
            }
            WireClusterAction::CancelAdmission { operation_id } => {
                self.cancel_admission(*operation_id, metadata_op, now_us)
            }
            WireClusterAction::CancelOperation { operation_id } => {
                self.cancel_operation(*operation_id, metadata_op, now_us)
            }
            WireClusterAction::MovePartition(movement) => self.start_move(
                request.request_id,
                movement,
                roster,
                partitions,
                metadata_op,
                now_us,
            ),
            WireClusterAction::PromoteMetadataVoters(promotion) => self.promote_metadata_voters(
                request.request_id,
                promotion,
                roster,
                metadata_op,
                now_us,
            ),
            WireClusterAction::RemoveMetadataVoter { node, primary_node } => self
                .remove_metadata_voter(
                    request.request_id,
                    (*node, *primary_node),
                    roster,
                    partitions,
                    metadata_op,
                    now_us,
                ),
            WireClusterAction::EvacuateNode { .. }
            | WireClusterAction::RedistributeNodes { .. }
            | WireClusterAction::ReplaceNode { .. }
            | WireClusterAction::MaintainNode { .. } => self.start_placement(
                request.request_id,
                &request.action,
                roster,
                partitions,
                metadata_op,
                now_us,
            ),
        };
        let operation_id = match applied {
            Ok(operation_id) => operation_id,
            Err(result) => return ApplyReply::err(result),
        };
        self.revision = metadata_op;
        let _: Option<RequestRecord> = self.requests.insert(
            request.request_id,
            RequestRecord {
                fingerprint,
                operation_id,
            },
        );
        self.operation_reply(operation_id, false)
    }

    fn blocks_ordinary_manage(&self, action: &WireClusterAction) -> bool {
        // Legacy `CancelAdmission` stays blocked when sealed for replay determinism;
        // `CancelOperation` reaches the cut transition itself and answers its phase.
        let cancels_the_cut = matches!(
            action,
            WireClusterAction::CancelOperation { operation_id }
                if self
                    .metadata_transition()
                    .is_some_and(|record| record.operation_id == *operation_id)
        );
        (self.metadata_sealed() && !cancels_the_cut)
            || self.activation.active().is_some()
            || self.migration.active().is_some()
    }

    fn manage_activation(
        &mut self,
        resolved: &ManageClusterResolvedRequest,
        partitions: &StreamsInner,
        context: &ApplyContext,
        timestamp: IggyTimestamp,
    ) -> Option<ApplyReply> {
        let request = &resolved.request;
        let activation_request = ActivationRequest {
            request_id: request.request_id,
            expected_revision: request.expected_revision,
        };
        if let Some(record) = self.activation.operation_of_request(request.request_id) {
            return Some(
                if record.matches_request(activation_request, &request.action) {
                    self.operation_reply(record.generation, true)
                } else {
                    ApplyReply::err(ManageClusterResult::RequestMismatch)
                },
            );
        }
        let cancels_activation = matches!(
            request.action,
            WireClusterAction::CancelAdmission { operation_id }
                | WireClusterAction::CancelOperation { operation_id }
                if self.activation.operation(operation_id).is_some()
        );
        if !cancels_activation
            && !matches!(request.action, WireClusterAction::ActivateRelease { .. })
        {
            return None;
        }
        if self.requests.contains_key(&request.request_id) {
            return Some(ApplyReply::err(ManageClusterResult::RequestMismatch));
        }
        if request.expected_revision != self.revision {
            return Some(ApplyReply::err(ManageClusterResult::RevisionChanged));
        }
        if self.migration.granted() {
            return Some(ApplyReply::err(ManageClusterResult::Migrated));
        }
        if self.migration.active().is_some() {
            return Some(ApplyReply::err(ManageClusterResult::OperationActive));
        }
        let metadata_op = context.metadata_op;
        let applied = match request.action {
            WireClusterAction::ActivateRelease {
                source_level,
                target_level,
            } => self.start_activation(
                partitions,
                metadata_op,
                activation_request,
                (source_level, target_level),
                resolved.static_roster,
                timestamp.as_micros(),
            ),
            WireClusterAction::CancelAdmission { operation_id }
            | WireClusterAction::CancelOperation { operation_id } => {
                self.activation
                    .cancel(operation_id, activation_request, metadata_op)
            }
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::EvacuateNode { .. }
            | WireClusterAction::RedistributeNodes { .. }
            | WireClusterAction::ReplaceNode { .. }
            | WireClusterAction::MaintainNode { .. }
            | WireClusterAction::PromoteMetadataVoters(_)
            | WireClusterAction::RemoveMetadataVoter { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::ImportCatalog(_) => return None,
        };
        Some(match applied {
            Ok(operation_id) => {
                self.revision = metadata_op;
                self.operation_reply(operation_id, false)
            }
            Err(error) => ApplyReply::err(ManageClusterResult::from(error)),
        })
    }

    /// Bind the disk of `request` to its admission once, at the prepare
    /// `timestamp`. A retry from the same disk returns the binding.
    pub fn bind(
        &mut self,
        request: &BindClusterNodeRequest,
        context: &ApplyContext,
        timestamp: IggyTimestamp,
    ) -> ApplyReply {
        // The operation class keeps clients out, this keeps out any other
        // in-process proposer.
        if context.client_id != RESERVED_CLIENT_ID || context.user_id != 0 {
            return ApplyReply::err(BindClusterNodeResult::Unauthorized);
        }
        let incarnation = StorageIncarnation::from(request.storage_incarnation);
        if request.certificate.is_some()
            && self.bound_nodes().any(|other| {
                other.operation_id != request.operation_id
                    && other.certificate == request.certificate
            })
        {
            return ApplyReply::err(BindClusterNodeResult::AdmissionRefused);
        }
        let Some(candidate) = self.admissions.get(&request.operation_id) else {
            return ApplyReply::err(BindClusterNodeResult::OperationNotFound);
        };
        if self.static_binding(candidate.slot.get()) == Some(incarnation)
            || self
                .released_disks
                .contains(&(candidate.slot.get(), incarnation))
            || self.placements.values().any(|receipt| {
                receipt.phase == PlacementPhase::Completed
                    && receipt.kind.leaving_disk() == Some((candidate.slot.get(), incarnation))
            })
        {
            return ApplyReply::err(BindClusterNodeResult::AdmissionRefused);
        }
        let Some(admission) = self.admissions.get_mut(&request.operation_id) else {
            return ApplyReply::err(BindClusterNodeResult::OperationNotFound);
        };
        match admission.state_at(timestamp.as_micros()) {
            ClusterOperationState::Bound
                if admission.bound_incarnation == incarnation
                    && admission.certificate == request.certificate =>
            {
                return self.operation_reply(request.operation_id, true);
            }
            ClusterOperationState::Pending if incarnation.is_bound() => {}
            ClusterOperationState::Pending
            | ClusterOperationState::Bound
            | ClusterOperationState::Cancelled
            | ClusterOperationState::Expired
            | ClusterOperationState::InProgress
            | ClusterOperationState::Completed
            | ClusterOperationState::Abandoned => {
                return ApplyReply::err(BindClusterNodeResult::AdmissionRefused);
            }
        }
        if self.activation.active().is_some() {
            return ApplyReply::err(BindClusterNodeResult::ActivationActive);
        }
        admission.state = AdmissionState::Bound;
        admission.bound_incarnation = incarnation;
        admission.certificate = request.certificate;
        admission.updated_op = context.metadata_op;
        self.revision = context.metadata_op;
        self.operation_reply(request.operation_id, false)
    }

    /// Whether `disk` left the admitted `slot` for good. An admission reserves
    /// a static slot only after its first disk was released.
    #[must_use]
    pub fn is_released_disk(&self, slot: u8, disk: StorageIncarnation) -> bool {
        self.released_disks.contains(&(slot, disk))
            || self.static_binding(slot) == Some(disk)
            || self
                .released_in_history()
                .any(|released| released == (slot, disk))
    }

    /// The disk that only the histories name as released, which the metadata
    /// primary records before they drop it.
    pub(super) fn unrecorded_released_disk(&self) -> Option<(u8, StorageIncarnation)> {
        self.released_in_history()
            .find(|&(slot, disk)| self.records_released_disk(slot, disk))
    }

    pub(super) fn record_released_disk(
        &mut self,
        slot: u8,
        disk: StorageIncarnation,
    ) -> Result<(), ReportClusterTransitionResult> {
        if self.released_disks.contains(&(slot, disk)) {
            return Ok(());
        }
        if !self.records_released_disk(slot, disk)
            || !self
                .released_in_history()
                .any(|released| released == (slot, disk))
        {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        let _: bool = self.released_disks.insert((slot, disk));
        Ok(())
    }

    /// Whether the released `disk` needs a record of its own. An older build
    /// could bind it to `slot` again, and then it is in use.
    fn records_released_disk(&self, slot: u8, disk: StorageIncarnation) -> bool {
        !self.released_disks.contains(&(slot, disk))
            && self.static_binding(slot) != Some(disk)
            && self.node_disk(slot) != Some(disk)
    }

    /// The disks that the placement and admission histories name as released.
    fn released_in_history(&self) -> impl Iterator<Item = (u8, StorageIncarnation)> {
        self.placements
            .values()
            .filter(|receipt| receipt.phase == PlacementPhase::Completed)
            .filter_map(|receipt| receipt.kind.leaving_disk())
            .chain(
                self.admissions
                    .values()
                    .filter(|admission| admission.state == AdmissionState::Released)
                    .map(|admission| (admission.slot.get(), admission.bound_incarnation)),
            )
    }

    pub(crate) fn release_admission(&mut self, node: u8, disk: StorageIncarnation, op: u64) {
        if let Some(admission) = self.admissions.values_mut().find(|admission| {
            admission.slot.get() == node
                && admission.bound_incarnation == disk
                && admission.state == AdmissionState::Bound
        }) {
            admission.state = AdmissionState::Released;
            admission.verifier = None;
            admission.updated_op = op;
        }
    }

    /// Record the disk static node `slot` runs on, once. The same disk again
    /// changes nothing.
    fn bind_static_disk(
        &mut self,
        slot: u8,
        incarnation: u128,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let incarnation = StorageIncarnation::from(incarnation);
        if slot >= CLUSTER_NODE_SLOTS || !incarnation.is_bound() {
            return Err(ReportClusterTransitionResult::InvalidCommand);
        }
        match self.static_bindings.get(&slot) {
            Some(bound) if *bound == incarnation => return Ok(()),
            Some(_) => return Err(ReportClusterTransitionResult::StaticDiskConflict),
            None => {}
        }
        if self.activation.active().is_some() {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        if self
            .bound_nodes()
            .any(|admission| admission.slot.get() == slot)
        {
            return Err(ReportClusterTransitionResult::StaticDiskConflict);
        }
        let _: Option<StorageIncarnation> = self.static_bindings.insert(slot, incarnation);
        self.revision = metadata_op;
        Ok(())
    }

    /// Record that the source configuration of move `operation_id` committed
    /// its last op. The same cut again changes nothing.
    fn commit_cut(
        &mut self,
        operation_id: u64,
        namespace: u64,
        partition_incarnation: u64,
        source_epoch: u64,
        cut: Cut,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let target = &self
            .moves
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?
            .target;
        let targets_vote = target.members.len() == target.incarnations.len()
            && target
                .members
                .iter()
                .zip(&target.incarnations)
                .all(|(&node, &disk)| self.target_voter_eligible(node, disk).is_ok());
        let record = self
            .moves
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if record.namespace != namespace
            || record.partition_incarnation != partition_incarnation
            || record.source.epoch != source_epoch
        {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        // The confirm op follows the cut op, so the cut cannot be the last op.
        let target_view = target_view_after(cut.view, &record.target.members, record.primary_node)
            .filter(|_| cut.op.checked_add(1).is_some())
            .ok_or(ReportClusterTransitionResult::InvalidCommand)?;
        match record.phase {
            // A target enters once the cut commits, and only a metadata voter
            // may vote in a partition group. If a cut won the source partition
            // log race against cancellation (`Cancelling`), the cut prevails.
            MovePhase::Staging | MovePhase::Cancelling if !targets_vote => {
                return Err(ReportClusterTransitionResult::MoveTargetNotMetadataVoter);
            }
            MovePhase::Staging | MovePhase::Cancelling => {}
            MovePhase::CutCommitted {
                cut_op,
                cut_checksum,
                cut_view,
                ..
            } if (cut_op, cut_checksum, cut_view) == (cut.op, cut.checksum, cut.view) => {
                return Ok(());
            }
            MovePhase::Confirmed {
                cut_op,
                cut_checksum,
                target_view: confirmed_view,
                ..
            } if (cut_op, cut_checksum, confirmed_view) == (cut.op, cut.checksum, target_view) => {
                return Ok(());
            }
            MovePhase::CutCommitted { .. } | MovePhase::Confirmed { .. } => {
                return Err(ReportClusterTransitionResult::TransitionMismatch);
            }
            MovePhase::Completed | MovePhase::Abandoned => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
        }
        record.phase = MovePhase::CutCommitted {
            cut_op: cut.op,
            cut_checksum: cut.checksum,
            cut_view: cut.view,
            target_view,
        };
        record.updated_op = metadata_op;
        self.revision = metadata_op;
        Ok(())
    }

    /// Record which incoming nodes of the move `operation_id` the source
    /// primary staged, for its status.
    fn stage_move(
        &mut self,
        operation_id: u64,
        (namespace, partition_incarnation, source_epoch): (u64, u64, u64),
        staged_nodes: u32,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let record = self
            .moves
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if (
            record.namespace,
            record.partition_incarnation,
            record.source.epoch,
        ) != (namespace, partition_incarnation, source_epoch)
            || staged_nodes & !record.incoming_nodes() != 0
        {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        if record.phase != MovePhase::Staging {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        if record.staged_nodes != staged_nodes {
            record.staged_nodes = staged_nodes;
            record.updated_op = metadata_op;
            self.revision = metadata_op;
        }
        Ok(())
    }

    fn record_partition_store(
        &mut self,
        operation_id: u64,
        expected_revision: u64,
        node: u8,
        blocker: Option<PartitionStoreBlocker>,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let record = self
            .moves
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if !record.source.members.contains(&node) && !record.target.members.contains(&node) {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        if !record.is_active() || record.updated_op != expected_revision {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        if record.store_checks.insert(node, blocker) != Some(blocker) {
            record.updated_op = metadata_op;
            self.revision = metadata_op;
        }
        Ok(())
    }

    /// Mark the move in progress `operation_id` abandoned, because its
    /// partition was deleted. Donors it retains stay until the metadata
    /// primary proposes their release, so a logged delete replays unchanged.
    pub(crate) fn abandon_move(&mut self, operation_id: u64, metadata_op: u64) {
        if let Some(record) = self
            .moves
            .get_mut(&operation_id)
            .filter(|record| record.is_active())
        {
            record.phase = MovePhase::Abandoned;
            record.updated_op = metadata_op;
            self.revision = metadata_op;
        }
    }

    /// Record that promoted node `node` stored the authorization of metadata
    /// transition `operation_id` on the disk `incarnation`. The same step
    /// again changes nothing.
    fn stage_metadata_voter(
        &mut self,
        operation_id: u64,
        node: u8,
        incarnation: u128,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let record = self
            .metadata_transitions
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        let staged = node_mask(&[node]);
        if record.promoted_nodes() & staged == 0
            || record.target_incarnation(node) != Some(StorageIncarnation::from(incarnation))
        {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        if record.phase != BootstrapPhase::Authorized {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        if record.staged_nodes & staged != 0 {
            return Ok(());
        }
        record.staged_nodes |= staged;
        record.updated_op = metadata_op;
        self.revision = metadata_op;
        Ok(())
    }

    /// Commit the last op of the metadata group's source configuration, the
    /// op this report is. It binds the exact target by `target_digest`.
    fn cut_metadata_group(
        &mut self,
        operation_id: u64,
        source_epoch: u64,
        target_digest: u128,
        cut_view: u32,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let record = self
            .metadata_transitions
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if record.source.epoch != source_epoch || record.target_digest() != target_digest {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        if record.phase != BootstrapPhase::Authorized
            || record.staged_nodes != record.promoted_nodes()
        {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        // The confirmation follows the cut, so the cut cannot be the last op.
        let target_view = target_view_after(cut_view, &record.target.members, record.primary_node)
            .filter(|_| metadata_op.checked_add(1).is_some())
            .ok_or(ReportClusterTransitionResult::InvalidCommand)?;
        record.phase = BootstrapPhase::Cut {
            cut_op: metadata_op,
            cut_view,
            target_view,
        };
        record.updated_op = metadata_op;
        self.revision = metadata_op;
        Ok(())
    }

    /// Commit the first op of the metadata group's target configuration, the
    /// op this report is, and publish the target as the group's voters.
    fn confirm_metadata_group(
        &mut self,
        operation_id: u64,
        target_epoch: u64,
        cut_op: u64,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let record = self
            .metadata_transitions
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if record.target.epoch != target_epoch {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        let target_view = match record.phase {
            BootstrapPhase::Cut {
                cut_op: committed,
                target_view,
                ..
            } if committed == cut_op && cut_op.checked_add(1) == Some(metadata_op) => target_view,
            BootstrapPhase::Confirmed {
                cut_op: committed, ..
            } if committed == cut_op => return Ok(()),
            BootstrapPhase::Authorized | BootstrapPhase::Cancelled => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
            BootstrapPhase::Cut { .. } | BootstrapPhase::Confirmed { .. } => {
                return Err(ReportClusterTransitionResult::TransitionMismatch);
            }
        };
        record.phase = BootstrapPhase::Confirmed {
            cut_op,
            target_view,
            confirm_op: metadata_op,
        };
        record.updated_op = metadata_op;
        self.metadata_configuration = Some(record.target.clone());
        self.revision = metadata_op;
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<(), SnapshotError> {
        if self.admissions.len() > MAX_CLUSTER_OPERATIONS
            || self.moves.len() > MAX_CLUSTER_OPERATIONS
            || self.metadata_transitions.len() > MAX_CLUSTER_OPERATIONS
            || self.placements.len() > MAX_CLUSTER_OPERATIONS
            || self.requests.len() > MAX_CLUSTER_REQUESTS
        {
            return Err(SnapshotError::InvalidState(
                "cluster history above its limit",
            ));
        }
        let consistent = self.admissions.iter().all(|(operation_id, admission)| {
            *operation_id == admission.operation_id
                && admission.operation_id <= self.revision
                && matches!(
                    admission.state,
                    AdmissionState::Bound | AdmissionState::Released
                ) == admission.bound_incarnation.is_bound()
                && matches!(
                    admission.state,
                    AdmissionState::Cancelled | AdmissionState::Released
                ) == admission.verifier.is_none()
        }) && self.requests.values().all(|record| {
            [
                self.admissions.contains_key(&record.operation_id),
                self.moves.contains_key(&record.operation_id),
                self.metadata_transitions.contains_key(&record.operation_id),
                self.placements.contains_key(&record.operation_id),
            ]
            .into_iter()
            .filter(|held| *held)
            .count()
                == 1
        });
        if !consistent {
            return Err(SnapshotError::InvalidState(
                "cluster admission record contradicts itself",
            ));
        }
        self.validate_moves()?;
        self.validate_metadata_transitions()?;
        self.validate_placements()?;
        self.activation.validate(self.revision)?;
        self.migration.validate(self.revision)?;
        if self.requests.keys().any(|&id| {
            self.activation.operation_of_request(id).is_some()
                || self.migration.operation_of_request(id).is_some()
        }) || self.migration.operations().any(|operation| {
            self.activation
                .operation_of_request(operation.request.request_id)
                .is_some()
        }) {
            return Err(SnapshotError::InvalidState(
                "duplicate activation request identity",
            ));
        }
        let mut bound_slots = 0u32;
        let mut bound_endpoints = BTreeSet::new();
        let mut certificates = BTreeSet::new();
        for admission in self.admissions.values() {
            let Some(endpoint) = admission.endpoint.replica_target() else {
                return Err(SnapshotError::InvalidState(
                    "invalid admission replica endpoint",
                ));
            };
            if admission.certificate.is_some_and(|pin| {
                admission.state != AdmissionState::Released
                    && (admission.state != AdmissionState::Bound || !certificates.insert(pin))
            }) {
                return Err(SnapshotError::InvalidState(
                    "invalid bound replica certificate",
                ));
            }
            if admission.state == AdmissionState::Bound {
                let slot = 1u32 << admission.slot.get();
                if bound_slots & slot != 0 || !bound_endpoints.insert(endpoint) {
                    return Err(SnapshotError::InvalidState(
                        "bound admissions share a slot or replica endpoint",
                    ));
                }
                bound_slots |= slot;
            }
        }
        if self.released_disks.iter().any(|&(slot, disk)| {
            slot >= CLUSTER_NODE_SLOTS || !disk.is_bound() || self.node_disk(slot) == Some(disk)
        }) {
            return Err(SnapshotError::InvalidState(
                "a released disk still holds its slot",
            ));
        }
        Ok(())
    }

    fn admit(
        &mut self,
        request_id: u128,
        admission: &WireAdmitNode,
        static_roster: u32,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        if self.active_operation(now_us).is_some() {
            return Err(ManageClusterResult::OperationActive);
        }
        if admission.expires_at_us <= now_us
            || admission.expires_at_us > now_us.saturating_add(MAX_ADMISSION_TTL_US)
        {
            return Err(ManageClusterResult::InvalidAdmissionExpiry);
        }
        let taken = self.taken_slots(static_roster, now_us);
        let slot = match admission.requested_slot {
            Some(slot) => slot,
            None => (0..CLUSTER_NODE_SLOTS)
                .find(|slot| taken & (1 << slot) == 0)
                .ok_or(ManageClusterResult::NodeConflict)?,
        };
        let slot =
            ClusterNodeId::try_from(slot).map_err(|_| ManageClusterResult::InvalidCommand)?;
        if taken & (1 << slot.get()) != 0 {
            return Err(ManageClusterResult::NodeConflict);
        }
        let mut endpoint = ClusterNodeEndpoint::from(admission.endpoint.clone());
        let address = endpoint
            .replica_target()
            .ok_or(ManageClusterResult::InvalidCommand)?;
        if self
            .admitted_nodes(now_us)
            .any(|admitted| admitted.endpoint.replica_target().as_ref() == Some(&address))
        {
            return Err(ManageClusterResult::NodeConflict);
        }
        if self.admissions.len() >= MAX_CLUSTER_OPERATIONS {
            let oldest = self
                .admissions
                .values()
                .find(|record| record.is_prunable(now_us))
                .map(|record| record.operation_id)
                .ok_or(ManageClusterResult::HistoryFull)?;
            let _: Option<AdmissionRecord> = self.admissions.remove(&oldest);
            self.requests
                .retain(|_, record| record.operation_id != oldest);
        }
        endpoint.ip = address.host().to_string();
        let record = AdmissionRecord {
            operation_id: metadata_op,
            request_id,
            slot,
            endpoint,
            rack: admission.rack.as_ref().map(ToString::to_string),
            verifier: Some(JoinGrantVerifier::from(admission.grant_verifier)),
            bound_incarnation: StorageIncarnation::UNBOUND,
            created_at_us: now_us,
            expires_at_op_timestamp: admission.expires_at_us,
            updated_op: metadata_op,
            state: AdmissionState::Pending,
            certificate: None,
        };
        let _: Option<AdmissionRecord> = self.admissions.insert(metadata_op, record);
        Ok(metadata_op)
    }

    fn cancel_admission(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        if self.placements.contains_key(&operation_id) {
            return self.cancel_placement(operation_id, metadata_op);
        }
        self.cancel_pending_admission(operation_id, metadata_op, now_us)
    }

    fn cancel_operation(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        if self.placements.contains_key(&operation_id) {
            return self.cancel_placement(operation_id, metadata_op);
        }
        if self.metadata_transitions.contains_key(&operation_id) {
            return self.cancel_metadata_transition(operation_id, metadata_op);
        }
        if self.moves.contains_key(&operation_id) {
            return self.cancel_move(operation_id, metadata_op);
        }
        self.cancel_pending_admission(operation_id, metadata_op, now_us)
    }

    fn cancel_pending_admission(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        let admission = self
            .admissions
            .get_mut(&operation_id)
            .ok_or(ManageClusterResult::OperationNotFound)?;
        if !matches!(
            admission.state_at(now_us),
            ClusterOperationState::Pending | ClusterOperationState::Expired
        ) {
            return Err(ManageClusterResult::AdmissionRefused);
        }
        admission.state = AdmissionState::Cancelled;
        admission.verifier = None;
        admission.updated_op = metadata_op;
        Ok(operation_id)
    }

    /// Whether `request` already committed under its exact legacy action encoding.
    #[must_use]
    pub(crate) fn matches_legacy_request(&self, request: &ManageClusterRequest) -> bool {
        self.requests
            .get(&request.request_id)
            .is_some_and(|record| record.fingerprint == request_fingerprint(request))
    }

    /// Whether `request_id` was already recorded by an admission, placement,
    /// move, metadata transition, activation, or migration operation.
    #[must_use]
    pub fn has_request(&self, request_id: u128) -> bool {
        self.requests.contains_key(&request_id)
            || self.activation.operation_of_request(request_id).is_some()
            || self.migration.operation_of_request(request_id).is_some()
    }

    pub(crate) fn admit_placement(
        &self,
        resolved: &ManageClusterResolvedRequest,
        partitions: &StreamsInner,
    ) -> Result<(), IggyError> {
        let request = &resolved.request;
        if request.expected_revision != self.revision || self.has_request(request.request_id) {
            return Ok(());
        }
        match &request.action {
            WireClusterAction::EvacuateNode { node }
            | WireClusterAction::ReplaceNode { node, .. } => {
                self.admit_store_writer(*node)?;
                let bit = node_mask(&[*node]);
                let promoting = self
                    .metadata_transition()
                    .is_some_and(|transition| transition.promoted_nodes() & bit != 0);
                if promoting
                    || (self.metadata_voters(resolved.static_roster) & bit == 0
                        && self.moves.values().any(|movement| {
                            movement.phase == MovePhase::Staging
                                && movement.incoming_nodes() & bit != 0
                        }))
                {
                    return Err(IggyError::ClusterOperationActive);
                }
                if let WireClusterAction::ReplaceNode { spare, .. } = request.action
                    && *node != spare
                {
                    self.admit_spare(*node, spare, resolved.static_roster, partitions)?;
                }
            }
            WireClusterAction::PromoteMetadataVoters(promotion) => {
                if node_mask(&promotion.nodes) & self.leaving_nodes() != 0 {
                    return Err(IggyError::ClusterOperationActive);
                }
                if !promotion.nodes.is_empty()
                    && node_mask(&promotion.nodes).count_ones() as usize == promotion.nodes.len()
                {
                    for &node in &promotion.nodes {
                        if !self
                            .bound_nodes()
                            .any(|admission| admission.slot.get() == node)
                        {
                            break;
                        }
                        if self.removed_metadata_voter(node).is_some() {
                            return Err(IggyError::ClusterMetadataVoterRemoved);
                        }
                    }
                }
                self.admit_metadata_transition()?;
            }
            WireClusterAction::RemoveMetadataVoter { node, .. } => {
                self.admit_store_writer(*node)?;
                if self.is_metadata_voter(*node)
                    && self.sweeps_for_another(*node, resolved.static_roster)
                {
                    return Err(IggyError::ClusterStoreObjectsHeld);
                }
                self.admit_metadata_transition()?;
            }
            WireClusterAction::RedistributeNodes { nodes } => {
                if node_mask(nodes) & self.retired_static_slots() != 0 {
                    return Err(IggyError::ClusterNodeStorageUnknown);
                }
                if !nodes.is_empty() && nodes.windows(2).all(|pair| pair[0] < pair[1]) {
                    for &node in nodes {
                        if !self.is_member(node, resolved.static_roster)
                            || self
                                .storage_incarnation(node, resolved.static_roster)
                                .is_none()
                        {
                            break;
                        }
                        if self.removed_metadata_voter(node).is_some() {
                            return Err(IggyError::ClusterMetadataVoterRemoved);
                        }
                    }
                }
            }
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::CancelAdmission { .. }
            | WireClusterAction::CancelOperation { .. }
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::MaintainNode { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::ImportCatalog(_)
            | WireClusterAction::ActivateRelease { .. } => {}
        }
        Ok(())
    }

    /// Refuse a maintenance window on a voter of the next group of the open
    /// metadata voter change. The cut probe counts no node in a window, but a
    /// window opened after that probe lets a voter stop that the next group
    /// needs, and once the cut commits the change cannot be cancelled.
    pub(crate) fn admit_maintenance(
        &self,
        request: &ManageClusterRequest,
    ) -> Result<(), IggyError> {
        let WireClusterAction::MaintainNode { node } = request.action else {
            return Ok(());
        };
        let next_group = self.metadata_transition().map(|open| &open.target.members);
        if request.expected_revision == self.revision
            && !self.has_request(request.request_id)
            && next_group.is_some_and(|members| members.contains(&node))
        {
            return Err(IggyError::ClusterOperationActive);
        }
        Ok(())
    }

    /// Check that `spare` can replace `node`.
    fn admit_spare(
        &self,
        node: u8,
        spare: u8,
        static_roster: u32,
        partitions: &StreamsInner,
    ) -> Result<(), IggyError> {
        if self.retired_static_slots() & node_mask(&[spare]) != 0 {
            return Err(IggyError::ClusterNodeStorageUnknown);
        }
        if self.is_member(node, static_roster)
            && self.storage_incarnation(node, static_roster).is_some()
            && self.is_member(spare, static_roster)
            && self.storage_incarnation(spare, static_roster).is_some()
            && self.removed_metadata_voter(spare).is_some()
        {
            return Err(IggyError::ClusterMetadataVoterRemoved);
        }
        if self.stores_copies(spare, static_roster, partitions) {
            return Err(IggyError::ClusterSpareInUse);
        }
        Ok(())
    }

    pub(crate) fn admit_move(
        &self,
        resolved: &ManageClusterResolvedRequest,
        movement: &WireMovePartition,
        partitions: &StreamsInner,
    ) -> Result<(), IggyError> {
        let request = &resolved.request;
        if self.has_request(request.request_id) || request.expected_revision != self.revision {
            return Ok(());
        }
        let Ok(subject) = partitions.move_subject(movement, resolved.static_roster) else {
            return Ok(());
        };
        let target = node_mask(&movement.target_nodes);
        let incoming = target & !node_mask(&subject.source.members);
        let excluded = self.draining_nodes();
        if excluded & (incoming | node_mask(&[movement.primary_node])) != 0 {
            return Err(IggyError::ClusterOperationActive);
        }
        if self.active_placements().any(|placement| {
            matches!(placement.kind, PlacementKind::Replace { node, spare, .. }
                if target & node_mask(&[node]) != 0 && incoming & node_mask(&[spare]) != 0)
        }) {
            return Err(IggyError::ClusterSpareInUse);
        }
        if target & self.retired_static_slots() != 0
            || movement.target_nodes.iter().any(|&node| {
                let bit = node_mask(&[node]);
                incoming & bit != 0
                    && (self.removed_metadata_voter(node).is_some()
                        || (resolved.static_roster & bit != 0
                            && !self.is_metadata_voter(node)
                            && !self
                                .bound_nodes()
                                .any(|admission| admission.slot.get() == node)))
            })
        {
            return Err(IggyError::ClusterNodeStorageUnknown);
        }
        Ok(())
    }

    pub(crate) fn retired_static_slots(&self) -> u32 {
        self.bound_nodes()
            .fold(self.released_slots(), |slots, admission| {
                slots & !node_mask(&[admission.slot.get()])
            })
    }

    /// Start moving the partition `movement` names to its target nodes, each
    /// check in the order of its own result.
    pub(crate) fn start_move(
        &mut self,
        request_id: u128,
        movement: &WireMovePartition,
        static_roster: u32,
        partitions: &StreamsInner,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        self.start_move_with_donors(
            request_id,
            movement,
            static_roster,
            partitions,
            metadata_op,
            now_us,
            None,
            BTreeMap::new(),
        )
    }

    /// Start moving a partition while optionally superseding a confirmed move
    /// whose target had a waived node, carrying forward its unreleased source
    /// donors so they stay held until the replacement move's targets settle.
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper shared by direct moves and waived-target replacements"
    )]
    pub(crate) fn start_move_with_donors(
        &mut self,
        request_id: u128,
        movement: &WireMovePartition,
        static_roster: u32,
        partitions: &StreamsInner,
        metadata_op: u64,
        now_us: u64,
        superseding: Option<u64>,
        retained_donors: BTreeMap<u8, StorageIncarnation>,
    ) -> Result<u64, ManageClusterResult> {
        let subject = partitions.move_subject(movement, static_roster)?;
        if subject.transition != superseding {
            return Err(ManageClusterResult::OperationActive);
        }
        // A source no group can run, such as an unsorted static member list,
        // has no cut to report.
        let _: GroupConfiguration = GroupConfiguration::try_from(&subject.source)
            .map_err(|_| ManageClusterResult::InvalidCommand)?;
        if movement.target_nodes.len() != subject.source.members.len() {
            return Err(ManageClusterResult::InvalidReplicationFactor);
        }
        let target_members = ReplicaSet::new(&movement.target_nodes)
            .map_err(|_| ManageClusterResult::InvalidCommand)?;
        if movement.target_nodes == subject.source.members {
            return Err(ManageClusterResult::MoveTargetUnchanged);
        }
        if target_members.member(movement.primary_node).is_none() {
            return Err(ManageClusterResult::MovePrimaryNotInTarget);
        }
        if self.metadata_transition().is_some_and(|change| {
            change.source.members.iter().any(|node| {
                movement.target_nodes.contains(node) && !change.target.members.contains(node)
            })
        }) {
            return Err(ManageClusterResult::OperationActive);
        }
        let incarnations = movement
            .target_nodes
            .iter()
            .map(|node| {
                self.storage_incarnation(*node, static_roster)
                    .ok_or(ManageClusterResult::NodeStorageUnknown)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let target = StoredConfiguration {
            epoch: subject
                .source
                .epoch
                .checked_add(1)
                .ok_or(ManageClusterResult::ConfigurationEpochExhausted)?,
            members: movement.target_nodes.clone(),
            incarnations,
        };
        let _: GroupConfiguration =
            GroupConfiguration::try_from(&target).map_err(|error| match error {
                ConfigurationError::EpochExhausted => {
                    ManageClusterResult::ConfigurationEpochExhausted
                }
                ConfigurationError::NotStaticDerivation
                | ConfigurationError::Members(_)
                | ConfigurationError::IncarnationCount { .. }
                | ConfigurationError::Incarnation { .. }
                | ConfigurationError::UnboundLearner { .. }
                | ConfigurationError::LearnerConflict { .. }
                | ConfigurationError::TooManyNodes { .. } => ManageClusterResult::InvalidCommand,
            })?;
        if self.moves.len() >= MAX_CLUSTER_OPERATIONS {
            let oldest = self
                .oldest_prunable_move()
                .ok_or(ManageClusterResult::HistoryFull)?;
            let _: Option<MoveRecord> = self.moves.remove(&oldest);
            self.requests
                .retain(|_, record| record.operation_id != oldest);
        }
        if let Some(superseded_id) = superseding
            && let Some(superseded) = self.moves.get_mut(&superseded_id)
        {
            if superseded.phase != MovePhase::Abandoned {
                superseded.phase = MovePhase::Completed;
            }
            superseded.superseded_by = Some(metadata_op);
            superseded.updated_op = metadata_op;
        }
        let record = MoveRecord {
            operation_id: metadata_op,
            request_id,
            namespace: subject.namespace.inner(),
            partition_incarnation: subject.partition_incarnation,
            source: subject.source,
            target,
            primary_node: movement.primary_node,
            phase: MovePhase::Staging,
            acked_nodes: 0,
            released_nodes: 0,
            store_checks: BTreeMap::new(),
            waived_nodes: 0,
            abandonment: None,
            retained_donors,
            superseded_by: None,
            created_at_us: now_us,
            updated_op: metadata_op,
            staged_nodes: 0,
        };
        let _: Option<MoveRecord> = self.moves.insert(metadata_op, record);
        Ok(metadata_op)
    }

    /// Authorize bound learners `promotion` names as voters of the metadata
    /// group, after the voters it has, each check in the order of its own result.
    pub(crate) fn promote_metadata_voters(
        &mut self,
        request_id: u128,
        promotion: &WirePromoteMetadataVoters,
        static_roster: u32,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        let source = self.metadata_source(static_roster)?;
        if promotion.nodes.is_empty()
            || node_mask(&promotion.nodes).count_ones() as usize != promotion.nodes.len()
        {
            return Err(ManageClusterResult::InvalidCommand);
        }
        for node in &promotion.nodes {
            if source.members.contains(node) {
                return Err(ManageClusterResult::NodeConflict);
            }
            if !self
                .bound_nodes()
                .any(|admission| admission.slot.get() == *node)
            {
                return Err(ManageClusterResult::NotBoundLearner);
            }
        }
        let mut members = source.members.clone();
        members.extend_from_slice(&promotion.nodes);
        self.authorize_metadata_transition(
            request_id,
            source,
            members,
            promotion.primary_node,
            metadata_op,
            now_us,
        )
    }

    /// Whether `node` stores a copy, or is a member of a move that may still run.
    pub(crate) fn stores_copies(
        &self,
        node: u8,
        static_roster: u32,
        partitions: &StreamsInner,
    ) -> bool {
        let bit = node_mask(&[node]);
        partitions
            .copies_per_node(static_roster)
            .get(usize::from(node))
            .is_some_and(|copies| *copies > 0)
            || self.moves.values().any(|record| {
                (record.is_active()
                    && (node_mask(&record.source.members) | node_mask(&record.target.members))
                        & bit
                        != 0)
                    || (record.holds_retained_donors()
                        && record.retained_donors.contains_key(&node))
            })
    }

    /// Authorize the metadata group without voter `node`, the others keeping
    /// their order, once the node stores no copy and holds no store duty.
    pub(crate) fn remove_metadata_voter(
        &mut self,
        request_id: u128,
        (node, primary_node): (u8, u8),
        static_roster: u32,
        partitions: &StreamsInner,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        let source = self.metadata_source(static_roster)?;
        if !source.members.contains(&node) {
            return Err(ManageClusterResult::NotMetadataVoter);
        }
        if self.stores_copies(node, static_roster, partitions) {
            return Err(ManageClusterResult::NodeHoldsCopies);
        }
        if let Some(duty) = self.store_duty(node, static_roster, partitions) {
            return Err(duty.into());
        }
        let members: Vec<u8> = source
            .members
            .iter()
            .copied()
            .filter(|member| *member != node)
            .collect();
        if members.is_empty() {
            return Err(ManageClusterResult::MetadataGroupTooSmall);
        }
        self.authorize_metadata_transition(
            request_id,
            source,
            members,
            primary_node,
            metadata_op,
            now_us,
        )
    }

    /// The metadata group's voters a transition starts from. The static roster
    /// stands for them until the first transition confirms.
    fn metadata_source(
        &self,
        static_roster: u32,
    ) -> Result<StoredConfiguration, ManageClusterResult> {
        if self.metadata_transition().is_some() {
            return Err(ManageClusterResult::OperationActive);
        }
        Ok(self
            .metadata_configuration
            .clone()
            .unwrap_or_else(|| StoredConfiguration {
                epoch: 0,
                members: (0..CLUSTER_NODE_SLOTS)
                    .filter(|node| static_roster & (1 << node) != 0)
                    .collect(),
                incarnations: Vec::new(),
            }))
    }

    /// Record the transition of the metadata group from `source` to `members`
    /// at the next epoch, each voter bound to the disk it runs on.
    fn authorize_metadata_transition(
        &mut self,
        request_id: u128,
        source: StoredConfiguration,
        members: Vec<u8>,
        primary_node: u8,
        metadata_op: u64,
        now_us: u64,
    ) -> Result<u64, ManageClusterResult> {
        if !members.contains(&primary_node) {
            return Err(ManageClusterResult::MetadataPrimaryNotInTarget);
        }
        // The bound static disks count the roster the cluster formed with.
        if source.epoch == 0
            && source
                .members
                .iter()
                .any(|node| self.static_binding(*node).is_none())
        {
            return Err(ManageClusterResult::NodeStorageUnknown);
        }
        let incarnations = members
            .iter()
            .map(|node| self.metadata_voter_incarnation(*node, &source))
            .collect::<Option<Vec<_>>>()
            .ok_or(ManageClusterResult::NodeStorageUnknown)?;
        let target = StoredConfiguration {
            epoch: source
                .epoch
                .checked_add(1)
                .ok_or(ManageClusterResult::ConfigurationEpochExhausted)?,
            members,
            incarnations,
        };
        let _: GroupConfiguration =
            GroupConfiguration::try_from(&target).map_err(|error| match error {
                ConfigurationError::EpochExhausted => {
                    ManageClusterResult::ConfigurationEpochExhausted
                }
                ConfigurationError::NotStaticDerivation
                | ConfigurationError::Members(_)
                | ConfigurationError::IncarnationCount { .. }
                | ConfigurationError::Incarnation { .. }
                | ConfigurationError::UnboundLearner { .. }
                | ConfigurationError::LearnerConflict { .. }
                | ConfigurationError::TooManyNodes { .. } => ManageClusterResult::InvalidCommand,
            })?;
        if self.metadata_transitions.len() >= cluster_history_limit() {
            let oldest = self
                .oldest_prunable_transition_legacy()
                .ok_or(ManageClusterResult::HistoryFull)?;
            self.drop_metadata_transition(oldest);
        }
        let _: Option<MetadataTransitionRecord> = self.metadata_transitions.insert(
            metadata_op,
            MetadataTransitionRecord {
                operation_id: metadata_op,
                request_id,
                source,
                target,
                primary_node,
                staged_nodes: 0,
                phase: BootstrapPhase::Authorized,
                created_at_us: now_us,
                updated_op: metadata_op,
            },
        );
        Ok(metadata_op)
    }

    /// The disk metadata voter `node` runs on in a target of `source`: the
    /// disk the source binds to a member, the disk a static member recorded,
    /// or the disk a promoted node's admission bound.
    fn metadata_voter_incarnation(
        &self,
        node: u8,
        source: &StoredConfiguration,
    ) -> Option<StorageIncarnation> {
        if let Some(member) = source.members.iter().position(|member| *member == node) {
            if source.epoch == 0 {
                return self.static_binding(node);
            }
            return source.incarnations.get(member).copied();
        }
        self.bound_nodes()
            .find(|admission| admission.slot.get() == node)
            .map(|admission| admission.bound_incarnation)
    }

    fn validate_metadata_transitions(&self) -> Result<(), SnapshotError> {
        let open = self
            .metadata_transitions
            .values()
            .filter(|record| record.is_open())
            .count();
        let consistent = open <= 1
            && self
                .metadata_transitions
                .iter()
                .all(|(operation_id, record)| {
                    *operation_id == record.operation_id
                        && record.operation_id <= self.revision
                        && record.updated_op <= self.revision
                        && !self.admissions.contains_key(operation_id)
                        && !self.moves.contains_key(operation_id)
                        && record.is_consistent()
                })
            && self
                .metadata_configuration
                .as_ref()
                .is_none_or(|configuration| {
                    configuration.epoch != 0 && GroupConfiguration::try_from(configuration).is_ok()
                });
        if !consistent {
            return Err(SnapshotError::InvalidState(
                "metadata transition record contradicts itself",
            ));
        }
        Ok(())
    }

    /// The disk `node` runs on: its static binding when the static roster
    /// holds it, otherwise its bound admission.
    pub(crate) fn storage_incarnation(
        &self,
        node: u8,
        static_roster: u32,
    ) -> Option<StorageIncarnation> {
        self.bound_nodes()
            .find(|admission| admission.slot.get() == node)
            .map(|admission| admission.bound_incarnation)
            .or_else(|| {
                if static_roster & node_mask(&[node]) != 0 {
                    self.static_binding(node)
                } else {
                    None
                }
            })
    }

    /// A finished move stays until the active placement that started it settles it,
    /// and an abandoned replacement stays until a newer move takes over its retained donors.
    pub(crate) fn oldest_prunable_move(&self) -> Option<u64> {
        self.moves
            .values()
            .find(|record| {
                !record.is_active()
                    && !record.holds_retained_donors()
                    && !self.placements.values().any(|placement| {
                        placement.is_active() && placement.inflight.contains(&record.operation_id)
                    })
            })
            .map(|record| record.operation_id)
    }

    fn validate_moves(&self) -> Result<(), SnapshotError> {
        let mut active = BTreeSet::new();
        for (operation_id, record) in &self.moves {
            if *operation_id != record.operation_id
                || record.operation_id > self.revision
                || record.updated_op > self.revision
                || self.admissions.contains_key(operation_id)
                || !record.is_consistent()
                || (record.is_active() && !active.insert(record.namespace))
            {
                return Err(SnapshotError::InvalidState(
                    "cluster move record contradicts itself",
                ));
            }
        }
        let bound = self
            .static_bindings
            .iter()
            .all(|(slot, incarnation)| *slot < CLUSTER_NODE_SLOTS && incarnation.is_bound());
        if !bound {
            return Err(SnapshotError::InvalidState(
                "static disk binding names no disk or no slot",
            ));
        }
        Ok(())
    }

    /// Bit `n` for each slot the static roster or a live admission holds.
    fn taken_slots(&self, static_roster: u32, now_us: u64) -> u32 {
        let static_roster = static_roster & !self.released_slots();
        let reserved = self
            .store
            .releases
            .iter()
            .fold(static_roster, |mask, (&slot, release)| {
                release
                    .successor
                    .map_or(mask, |heir| mask | node_mask(&[slot, heir]))
            });
        self.admitted_nodes(now_us)
            .fold(reserved, |taken, admission| {
                taken | (1 << admission.slot.get())
            })
    }

    fn in_slot_order(
        &self,
        keep: impl Fn(&AdmissionRecord) -> bool,
    ) -> impl Iterator<Item = &AdmissionRecord> {
        let mut nodes: Vec<&AdmissionRecord> = self
            .admissions
            .values()
            .filter(|admission| keep(admission))
            .collect();
        nodes.sort_by_key(|admission| admission.slot);
        nodes.into_iter()
    }

    pub(crate) fn operation_reply(&self, operation_id: u64, existing: bool) -> ApplyReply {
        let node = self
            .admissions
            .get(&operation_id)
            .map(|admission| admission.slot.get())
            .or_else(|| {
                self.metadata_transitions
                    .get(&operation_id)
                    .map(|record| record.primary_node)
            })
            .or_else(|| {
                self.placements
                    .get(&operation_id)
                    .map(|record| record.kind.subject_node())
            })
            .or_else(|| {
                self.moves
                    .get(&operation_id)
                    .map(|record| record.primary_node)
            })
            .or_else(|| {
                self.activation
                    .operation(operation_id)
                    .and_then(ActivationOperation::subject_node)
            })
            .or_else(|| {
                self.migration
                    .operation(operation_id)
                    .map(|operation| operation.subject_node)
            });
        let Some(node_id) = node else {
            return ApplyReply::err(ManageClusterResult::OperationNotFound);
        };
        ApplyReply::ok(
            ManageClusterResponse {
                operation_id,
                revision: self.revision,
                node_id,
                existing,
            }
            .to_bytes(),
        )
    }
}

impl MetadataTransitionRecord {
    /// The digest a cut binds this record's exact target with: its epoch, its
    /// members in order with their disks, and its first primary.
    #[must_use]
    pub fn target_digest(&self) -> u128 {
        metadata_target_digest(
            self.target.epoch,
            &self.target.members,
            &self.target.incarnations,
            self.primary_node,
        )
    }

    /// Whether the target confirmed, which ends the transition.
    #[must_use]
    pub const fn is_confirmed(&self) -> bool {
        matches!(self.phase, BootstrapPhase::Confirmed { .. })
    }

    /// Whether the source voters handed over to the target.
    #[must_use]
    pub const fn is_cut(&self) -> bool {
        matches!(
            self.phase,
            BootstrapPhase::Cut { .. } | BootstrapPhase::Confirmed { .. }
        )
    }

    /// Whether the transition was cancelled before cutting.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self.phase, BootstrapPhase::Cancelled)
    }

    /// Whether the transition is still active (authorized or cut, not terminal).
    #[must_use]
    pub const fn is_open(&self) -> bool {
        matches!(
            self.phase,
            BootstrapPhase::Authorized | BootstrapPhase::Cut { .. }
        )
    }

    /// Bit `n` for each node the target holds and the source does not.
    #[must_use]
    pub fn promoted_nodes(&self) -> u32 {
        node_mask(&self.target.members) & !node_mask(&self.source.members)
    }

    /// Bit `n` for each node the source holds and the target does not.
    #[must_use]
    pub fn removed_nodes(&self) -> u32 {
        node_mask(&self.source.members) & !node_mask(&self.target.members)
    }

    /// The disk the target binds to `node`.
    #[must_use]
    pub fn target_incarnation(&self, node: u8) -> Option<StorageIncarnation> {
        let member = self
            .target
            .members
            .iter()
            .position(|member| *member == node)?;
        self.target.incarnations.get(member).copied()
    }

    fn is_consistent(&self) -> bool {
        let (Ok(_), Ok(target)) = (
            GroupConfiguration::try_from(&self.source),
            GroupConfiguration::try_from(&self.target),
        ) else {
            return false;
        };
        let promoted = self.promoted_nodes();
        let configured = self.source.epoch.checked_add(1) == Some(self.target.epoch)
            && self.source.members != self.target.members
            && target.members().member(self.primary_node).is_some()
            && self.staged_nodes & !promoted == 0;
        configured
            && match self.phase {
                BootstrapPhase::Authorized | BootstrapPhase::Cancelled => true,
                BootstrapPhase::Cut {
                    cut_op,
                    cut_view,
                    target_view,
                } => {
                    self.staged_nodes == promoted
                        && cut_op.checked_add(1).is_some()
                        && target_view_after(cut_view, &self.target.members, self.primary_node)
                            == Some(target_view)
                }
                BootstrapPhase::Confirmed {
                    cut_op, confirm_op, ..
                } => self.staged_nodes == promoted && cut_op.checked_add(1) == Some(confirm_op),
            }
    }
}

/// Converts the stored form back, refusing what no group can run.
impl TryFrom<&StoredConfiguration> for GroupConfiguration {
    type Error = ConfigurationError;

    fn try_from(stored: &StoredConfiguration) -> Result<Self, Self::Error> {
        let members = ReplicaSet::new(&stored.members).map_err(ConfigurationError::Members)?;
        group_configuration(stored.epoch, members, &stored.incarnations)
    }
}

/// The report of a source configuration's last op.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cut {
    op: u64,
    checksum: u128,
    view: u32,
}

/// The report of a target configuration's first op.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Confirmation {
    op: u64,
    acked_nodes: u32,
}

impl AdmissionRecord {
    /// The state at the prepare or wall clock time `now_us`.
    #[must_use]
    pub const fn state_at(&self, now_us: u64) -> ClusterOperationState {
        match self.state {
            AdmissionState::Pending if now_us > self.expires_at_op_timestamp => {
                ClusterOperationState::Expired
            }
            AdmissionState::Pending => ClusterOperationState::Pending,
            AdmissionState::Bound => ClusterOperationState::Bound,
            AdmissionState::Released => ClusterOperationState::Completed,
            AdmissionState::Cancelled => ClusterOperationState::Cancelled,
        }
    }

    const fn holds_slot(&self, now_us: u64) -> bool {
        matches!(
            self.state_at(now_us),
            ClusterOperationState::Pending | ClusterOperationState::Bound
        )
    }

    /// Not bound and past its expiry, so no disk binds it and no retry recreates it.
    const fn is_prunable(&self, now_us: u64) -> bool {
        match self.state_at(now_us) {
            ClusterOperationState::Expired => true,
            ClusterOperationState::Cancelled | ClusterOperationState::Completed => {
                self.expires_at_op_timestamp <= now_us
            }
            ClusterOperationState::Pending
            | ClusterOperationState::Bound
            | ClusterOperationState::InProgress
            | ClusterOperationState::Abandoned => false,
        }
    }
}

/// Reads a committed reply body: the result section, then the payload.
impl TryFrom<&[u8]> for NodeBinding {
    type Error = ();

    fn try_from(body: &[u8]) -> Result<Self, Self::Error> {
        match result_code(body).ok_or(())? {
            0 => body
                .get(RESULT_COUNT_LEN..)
                .and_then(|payload| ManageClusterResponse::decode_from(payload).ok())
                .map(Self::Bound)
                .ok_or(()),
            code => Ok(Self::Refused(IggyError::from_code(code))),
        }
    }
}

impl StateHandler for ManageClusterResolvedRequest {
    type State = StreamsInner;

    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        if let WireClusterAction::ImportCatalog(import) = &self.request.action {
            return apply_import_catalog(state, import);
        }
        let context = state.apply_context;
        // A move reads the partition tree while it changes the cluster state.
        let mut cluster = mem::take(&mut state.cluster);
        let reply = cluster.manage(self, state, &context, timestamp);
        state.cluster = cluster;
        let started = state
            .cluster
            .moves
            .get(&context.metadata_op)
            .map(|record| (record.namespace, record.partition_incarnation));
        if let Some((namespace, partition_incarnation)) = started {
            state.set_partition_transition(
                IggyNamespace::from_raw(namespace),
                partition_incarnation,
                Some(context.metadata_op),
            );
        }
        reply
    }
}

impl From<ActivationError> for ManageClusterResult {
    fn from(error: ActivationError) -> Self {
        match error {
            ActivationError::LevelMismatch => Self::ActivationLevelMismatch,
            ActivationError::InvalidLevels
            | ActivationError::InvalidInventory
            | ActivationError::InventoryMismatch
            | ActivationError::ReceiptMismatch
            | ActivationError::Incomplete => Self::InvalidCommand,
            ActivationError::OperationActive | ActivationError::Membership(_) => {
                Self::OperationActive
            }
            ActivationError::DispatchAuthorized => Self::ActivationCancellationClosed,
            ActivationError::Lifecycle(_) => Self::LifecycleBusy,
            ActivationError::StoreTransfer(_) => Self::StoreClaimHeld,
            ActivationError::StoreAuthorityUnknown => Self::StoreAuthorityUnknown,
            ActivationError::MissingDisk(_) => Self::NodeStorageUnknown,
            ActivationError::HistoryFull => Self::HistoryFull,
            ActivationError::OperationNotFound => Self::OperationNotFound,
            ActivationError::OutOfOrder => Self::OperationFinished,
        }
    }
}

impl From<ActivationError> for ReportClusterTransitionResult {
    fn from(error: ActivationError) -> Self {
        match error {
            ActivationError::OperationNotFound => Self::OperationNotFound,
            ActivationError::DispatchAuthorized
            | ActivationError::OperationActive
            | ActivationError::Membership(_)
            | ActivationError::Lifecycle(_)
            | ActivationError::StoreTransfer(_)
            | ActivationError::StoreAuthorityUnknown
            | ActivationError::OutOfOrder
            | ActivationError::Incomplete => Self::TransitionOutOfOrder,
            ActivationError::InvalidLevels
            | ActivationError::InvalidInventory
            | ActivationError::LevelMismatch
            | ActivationError::MissingDisk(_)
            | ActivationError::InventoryMismatch
            | ActivationError::ReceiptMismatch
            | ActivationError::HistoryFull => Self::TransitionMismatch,
        }
    }
}

impl StateHandler for BindClusterNodeRequest {
    type State = StreamsInner;

    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let context = state.apply_context;
        state.cluster.bind(self, &context, timestamp)
    }
}

impl StateHandler for ReportClusterTransitionRequest {
    type State = StreamsInner;

    #[expect(
        clippy::too_many_lines,
        reason = "one flat dispatch over the report kinds, and each arm makes one call"
    )]
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let context = state.apply_context;
        // The operation class keeps clients out, this keeps out any other
        // in-process proposer.
        if context.client_id != RESERVED_CLIENT_ID || context.user_id != 0 {
            return ApplyReply::err(ReportClusterTransitionResult::Unauthorized);
        }
        if state.cluster.activation.active().is_some()
            && !matches!(
                self,
                Self::BindStaticDisk { .. }
                    | Self::AuthorizeActivation { .. }
                    | Self::OrderMetadataActivationBarrier { .. }
                    | Self::ActivationCrossed { .. }
                    | Self::FinishActivation { .. }
            )
        {
            return ApplyReply::err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        let metadata_op = context.metadata_op;
        // Between the metadata cut and the target's first op the group takes
        // nothing else.
        if state.cluster.metadata_sealed() && !matches!(self, Self::MetadataConfirmed { .. }) {
            return ApplyReply::err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        let applied = match *self {
            Self::BindStaticDisk { slot, incarnation } => {
                state
                    .cluster
                    .bind_static_disk(slot, incarnation, metadata_op)
            }
            Self::CutCommitted {
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch,
                cut_op,
                cut_checksum,
                cut_view,
            } => state.cluster.commit_cut(
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch,
                Cut {
                    op: cut_op,
                    checksum: cut_checksum,
                    view: cut_view,
                },
                metadata_op,
            ),
            Self::MoveAbandoned {
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch,
                abandon_op,
                abandon_checksum,
            } => state.report_move_abandoned(
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch,
                (abandon_op, abandon_checksum),
                metadata_op,
            ),
            Self::Confirmed {
                operation_id,
                namespace,
                partition_incarnation,
                target_epoch,
                confirm_op,
                acked_nodes,
            } => state.confirm_move(
                operation_id,
                namespace,
                partition_incarnation,
                target_epoch,
                Confirmation {
                    op: confirm_op,
                    acked_nodes,
                },
                metadata_op,
            ),
            Self::Released {
                operation_id,
                node,
                incarnation,
            }
            | Self::BoundSourceReleased {
                operation_id,
                node,
                incarnation,
            } => {
                state.release_source_node(operation_id, node, incarnation, self.kind(), metadata_op)
            }
            Self::Staged {
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch,
                staged_nodes,
            } => state.cluster.stage_move(
                operation_id,
                (namespace, partition_incarnation, source_epoch),
                staged_nodes,
                metadata_op,
            ),
            Self::MetadataStaged {
                operation_id,
                node,
                incarnation,
            } => state
                .cluster
                .stage_metadata_voter(operation_id, node, incarnation, metadata_op),
            Self::MetadataCut {
                operation_id,
                source_epoch,
                target_digest,
                cut_view,
            } => state.cluster.cut_metadata_group(
                operation_id,
                source_epoch,
                target_digest,
                cut_view,
                metadata_op,
            ),
            Self::MetadataConfirmed {
                operation_id,
                target_epoch,
                cut_op,
            } => state.cluster.confirm_metadata_group(
                operation_id,
                target_epoch,
                cut_op,
                metadata_op,
            ),
            Self::PartitionStoreChecked {
                operation_id,
                expected_revision,
                node,
                blocker,
            } => state.cluster.record_partition_store(
                operation_id,
                expected_revision,
                node,
                blocker,
                metadata_op,
            ),
            Self::StoreDuty { node, duty } => state.record_store_duty(node, duty, metadata_op),
            Self::AdvancePlacement {
                operation_id,
                expected_revision,
                step,
            } => state.advance_placement(
                operation_id,
                expected_revision,
                step,
                metadata_op,
                timestamp.as_micros(),
            ),
            Self::AuthorizeActivation {
                generation,
                inventory_digest,
            } => {
                let result = state.cluster.activation.authorize_dispatch(
                    generation,
                    inventory_digest,
                    metadata_op,
                );
                state
                    .cluster
                    .activation_report(generation, metadata_op, result)
            }
            Self::OrderMetadataActivationBarrier { generation } => {
                let result = state.cluster.activation.order_metadata_barrier(
                    generation,
                    metadata_op,
                    context.prepare_checksum,
                );
                state
                    .cluster
                    .activation_report(generation, metadata_op, result)
            }
            Self::ActivationCrossed {
                generation,
                namespace,
                incarnation,
                configuration_epoch,
                node,
                disk,
                barrier_op,
                barrier_checksum,
            } => {
                let result = state.cluster.activation.record_crossing(
                    generation,
                    ActivationReceipt {
                        group: ActivationGroupKey {
                            namespace,
                            incarnation,
                            configuration_epoch,
                        },
                        slot: node,
                        disk: StorageIncarnation::from(disk),
                        barrier_op,
                        barrier_checksum,
                    },
                    metadata_op,
                );
                state
                    .cluster
                    .activation_report(generation, metadata_op, result)
            }
            Self::FinishActivation { generation } => {
                let result = state.cluster.activation.finish(generation, metadata_op);
                state
                    .cluster
                    .activation_report(generation, metadata_op, result)
            }
            Self::AbandonedDonorsReleased { operation_id } => {
                state.release_abandoned_donors(operation_id, metadata_op)
            }
            Self::MetadataTransitionPruned { operation_id } => {
                state.cluster.prune_metadata_transition(operation_id)
            }
            Self::ReleasedDiskRecorded { node, incarnation } => state
                .cluster
                .record_released_disk(node, StorageIncarnation::from(incarnation)),
            Self::StoreReleaseDropped { node, incarnation } => state
                .cluster
                .drop_stale_store_release(node, StorageIncarnation::from(incarnation)),
            Self::MigrationExpired { .. } => {
                state
                    .cluster
                    .expire_migration(self, &context, timestamp.as_micros())
            }
            Self::RetentionStart {
                namespace,
                incarnation,
                configuration_epoch,
                node,
                start_offset,
                ..
            } => state.record_retention_start(
                namespace,
                incarnation,
                configuration_epoch,
                node,
                start_offset,
            ),
            Self::MigrationSealed { .. }
            | Self::MigrationUnsealed { .. }
            | Self::MigrationProducerState { .. } => {
                state.cluster.migration_report(self, metadata_op)
            }
        };
        match applied {
            Ok(()) => ApplyReply::ok(Bytes::new()),
            Err(result) => ApplyReply::err(result),
        }
    }
}

impl ClusterState {
    fn activation_report(
        &mut self,
        generation: u64,
        metadata_op: u64,
        result: Result<(), ActivationError>,
    ) -> Result<(), ReportClusterTransitionResult> {
        result?;
        if self
            .activation
            .operation(generation)
            .is_some_and(|operation| operation.updated_op == metadata_op)
        {
            self.revision = metadata_op;
        }
        Ok(())
    }
}

impl StreamsInner {
    /// Record that the target configuration of move `operation_id` committed
    /// its first op, and name it as the partition's configuration. A later
    /// report of the same op adds the target nodes it knows to store it.
    fn confirm_move(
        &mut self,
        operation_id: u64,
        namespace: u64,
        partition_incarnation: u64,
        target_epoch: u64,
        confirmation: Confirmation,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let movement = self
            .cluster
            .moves
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if movement.namespace != namespace
            || movement.partition_incarnation != partition_incarnation
            || movement.target.epoch != target_epoch
        {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        if confirmation.acked_nodes & !node_mask(&movement.target.members) != 0 {
            return Err(ReportClusterTransitionResult::InvalidCommand);
        }
        let (cut_op, cut_checksum, target_view) = match movement.phase {
            MovePhase::CutCommitted {
                cut_op,
                cut_checksum,
                target_view,
                ..
            } => (cut_op, cut_checksum, target_view),
            MovePhase::Confirmed { confirm_op, .. } if confirm_op == confirmation.op => {
                let acked_nodes = movement.acked_nodes | confirmation.acked_nodes;
                let waived_nodes = movement.waived_nodes & !acked_nodes;
                if (acked_nodes != movement.acked_nodes || waived_nodes != movement.waived_nodes)
                    && let Some(record) = self.cluster.moves.get_mut(&operation_id)
                {
                    record.acked_nodes = acked_nodes;
                    record.waived_nodes = waived_nodes;
                    let completed = record.targets_settled() && record.sources_settled();
                    if completed {
                        record.phase = MovePhase::Completed;
                    }
                    record.updated_op = metadata_op;
                    let partition = (
                        IggyNamespace::from_raw(record.namespace),
                        record.partition_incarnation,
                    );
                    self.cluster.revision = metadata_op;
                    if completed {
                        self.set_partition_transition(partition.0, partition.1, None);
                    }
                }
                return Ok(());
            }
            MovePhase::Confirmed { .. } => {
                return Err(ReportClusterTransitionResult::TransitionMismatch);
            }
            MovePhase::Staging
            | MovePhase::Cancelling
            | MovePhase::Completed
            | MovePhase::Abandoned => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
        };
        if confirmation.acked_nodes == 0 {
            return Err(ReportClusterTransitionResult::InvalidCommand);
        }
        let namespace = IggyNamespace::from_raw(namespace);
        if cut_op.checked_add(1) != Some(confirmation.op)
            || self.partition_transition(namespace, partition_incarnation) != Some(operation_id)
        {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        // Each target node witnesses only its own copy, so the confirmation
        // publishes once the witnesses form a target write quorum.
        let acked_nodes = movement.acked_nodes | confirmation.acked_nodes;
        if !is_quorum(acked_nodes, &movement.target.members) {
            if acked_nodes != movement.acked_nodes
                && let Some(record) = self.cluster.moves.get_mut(&operation_id)
            {
                record.acked_nodes = acked_nodes;
                record.updated_op = metadata_op;
                self.cluster.revision = metadata_op;
            }
            return Ok(());
        }
        let completed = movement.source_only_nodes() == 0;
        let target = movement.target.clone();
        if let Some(record) = self.cluster.moves.get_mut(&operation_id) {
            record.phase = if completed {
                MovePhase::Completed
            } else {
                MovePhase::Confirmed {
                    cut_op,
                    cut_checksum,
                    target_view,
                    confirm_op: confirmation.op,
                }
            };
            record.acked_nodes = acked_nodes;
            record.updated_op = metadata_op;
        }
        self.cluster.revision = metadata_op;
        self.reconfigure_partition(
            namespace,
            partition_incarnation,
            &target,
            target_view,
            (!completed).then_some(operation_id),
        );
        Ok(())
    }
}

/// Bit `n` for each node id `n` in `nodes`.
#[must_use]
pub fn node_mask(nodes: &[u8]) -> u32 {
    nodes
        .iter()
        .filter_map(|node| 1u32.checked_shl(u32::from(*node)))
        .fold(0, |mask, node| mask | node)
}

/// The configuration `members` runs at `epoch`. An empty `incarnations` at
/// epoch 0 stands for the unbound disks a static roster derives.
///
/// # Errors
/// What [`GroupConfiguration::new`] refuses.
pub fn group_configuration(
    epoch: u64,
    members: ReplicaSet,
    incarnations: &[StorageIncarnation],
) -> Result<GroupConfiguration, ConfigurationError> {
    let epoch = ConfigurationEpoch::from(epoch);
    if epoch == ConfigurationEpoch::STATIC && incarnations.is_empty() {
        let unbound = [StorageIncarnation::UNBOUND; REPLICAS_MAX];
        let unbound = unbound
            .get(..usize::from(members.len()))
            .unwrap_or_default();
        return GroupConfiguration::new(epoch, members, unbound);
    }
    GroupConfiguration::new(epoch, members, incarnations)
}

/// Whether the nodes of `acked_nodes` form a majority of `members`.
fn is_quorum(acked_nodes: u32, members: &[u8]) -> bool {
    let acked = node_mask(members) & acked_nodes;
    acked.count_ones() as usize * 2 > members.len()
}

/// `blake3::derive_key` over the request with a zero identity and expected
/// revision: what a retry with the same identity must ask for again.
fn request_fingerprint(request: &ManageClusterRequest) -> [u8; 32] {
    let bytes = ManageClusterRequest {
        request_id: 0,
        expected_revision: 0,
        action: request.action.clone(),
    }
    .to_bytes();
    blake3::derive_key(REQUEST_FINGERPRINT_CONTEXT, &bytes)
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    reason = "test code discards the results that it does not assert on, reuses names for \
              each step, and ignores the result of a `write!` to a `String`, which cannot fail"
)]
pub(crate) mod tests;

#[cfg(test)]
mod membership_tests;

#[cfg(test)]
mod refinement_tests;
