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

use crate::WireError;
use crate::codec::{WireDecode, WireEncode, read_u8, read_u32_le, read_u64_le, read_u128_le};
use crate::primitives::cluster::{
    CLUSTER_OBSERVATION_SIZE, MIGRATION_DIGEST_SIZE, NO_NODE, PartitionStoreBlocker,
    WireClusterBlocker, WireClusterObservation, WireClusterOperationKind,
    WireClusterOperationState, WireGroupMovePhase, WireMigrationPhase, WireNodeStopKind,
    WirePlacementPhase, check_node_id, choices, read_digest,
};
use crate::primitives::metadata_changes::{put_flag, read_flag};
use crate::responses::page::PageResponse;
use crate::version::{
    MIGRATION_PROTOCOL, PLACEMENT_STATUS_PROTOCOL, RELEASE_ACTIVATION_PROTOCOL, ROUTES_BY_EPOCH,
    SUPERVISED_MIGRATION_PROTOCOL,
};
use bytes::{BufMut, Bytes, BytesMut};
use std::borrow::Cow;

/// `GetClusterOperation` response: the durable record of one operation and
/// who observed its groups when.
///
/// Then the placement progress of a placement operation, the transition of a
/// metadata voter change and one page of group progress.
///
/// Wire format:
/// ```text
/// [operation_id:8][request_id:16][kind:1][state:1][revision:8][node_id:1]
/// [created_at_us:8][expires_at_us:8][updated_op:8][bound_incarnation:16]
/// [blocker:1][observation][has_placement:1][placement]
/// [has_metadata:1][metadata][activation][migration][page of ClusterGroupProgressResponse]
/// ```
///
/// The activation section is present only for a release activation and the
/// migration section only for a migration export or import.
///
/// No grant, verifier or secret is part of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterOperationResponse {
    /// Id of the operation.
    pub operation_id: u64,
    /// `request_id` of the `ManageCluster` request that started the operation.
    pub request_id: u128,
    /// What the operation does.
    pub kind: WireClusterOperationKind,
    /// Where the operation stands at the time of the read.
    pub state: WireClusterOperationState,
    /// The membership revision now.
    pub revision: u64,
    /// Node id of the slot that the operation admits.
    pub node_id: u8,
    /// Prepare timestamp in microseconds of the commit that started the operation.
    pub created_at_us: u64,
    /// Prepare timestamp in microseconds after which no disk binds: the end of the join grant.
    pub expires_at_us: u64,
    /// The metadata op of the operation's last change.
    pub updated_op: u64,
    /// 0 until a disk is bound.
    pub bound_incarnation: u128,
    /// The first thing the operation waits for.
    pub blocker: WireClusterBlocker,
    /// Who observed the groups, in which metadata view, and when.
    pub observation: WireClusterObservation,
    /// Present for an evacuation, redistribution, replacement or maintenance.
    pub placement: Option<WirePlacementStatus>,
    /// Present for a change of the metadata voters.
    pub metadata: Option<WireMetadataTransitionStatus>,
    /// Present for a release activation operation.
    pub activation: Option<WireActivationStatus>,
    /// Present for a migration export or import.
    pub migration: Option<WireMigrationStatus>,
    /// One page of partition group progress, in ascending namespace order.
    pub groups: PageResponse<WireOperationGroup>,
}

/// Durable release activation status. The enclosing operation state indicates
/// whether dispatch is pending, authorized, completed or cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireActivationStatus {
    /// Behavior level before activation.
    pub source_level: u32,
    /// Behavior level requested for the frozen inventory.
    pub target_level: u32,
    /// Number of groups in the durable inventory.
    pub groups_total: u64,
    /// Groups with all required durable receipts.
    pub groups_crossed: u64,
    /// Activation history entries in use.
    pub used_entries: u64,
    /// Entries reserved to complete active work.
    pub reserved_entries: u64,
    /// Entries still available to reserve.
    pub remaining_entries: u64,
    /// Upper bound on bytes used by activation history.
    pub used_bytes: u64,
    /// Upper bound on bytes reserved to finish activation.
    pub reserved_bytes: u64,
    /// Bytes of unreserved activation capacity.
    pub remaining_bytes: u64,
    /// The participant whose evidence is still required.
    pub blocker: Option<WireActivationBlocker>,
}

/// Durable migration status of one export or import.
///
/// Wire format:
/// ```text
/// [migration_id:16][generation:8][peer_cluster:16][phase:1][catalog_revision:8]
/// [groups_total:8][groups_sealed:8][groups_unsealed:8][receipts_total:8][receipts_present:8]
/// [manifest:32][target_root:32][evidence:32]
/// [has_decision:1][decision:1][decision_op:8][decision_checksum:16][decision_digest:32]
/// [has_blocker:1][reason:1][namespace:8][incarnation:8][configuration_epoch:8][node_id:1][disk:16]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireMigrationStatus {
    /// Identity of the migration.
    pub migration_id: u128,
    /// Attempt of the migration.
    pub generation: u64,
    /// Destination of an export or source of an import.
    pub peer_cluster: u128,
    /// Where the operation stands.
    pub phase: WireMigrationPhase,
    /// Catalog revision the export froze, zero for an import.
    pub catalog_revision: u64,
    /// Partition groups in the frozen inventory.
    pub groups_total: u64,
    /// Groups with every durable seal receipt.
    pub groups_sealed: u64,
    /// Groups that reported their unseal after an abort.
    pub groups_unsealed: u64,
    /// Seal receipts the frozen inventory needs.
    pub receipts_total: u64,
    /// Seal receipts recorded.
    pub receipts_present: u64,
    /// Final manifest digest of an export, zero until sealed. Transfer manifest of an import.
    pub manifest: [u8; MIGRATION_DIGEST_SIZE],
    /// Target root of a grant or a prepared import, zero when none.
    pub target_root: [u8; MIGRATION_DIGEST_SIZE],
    /// Evidence digest of a grant or an opened import, zero when none.
    pub evidence: [u8; MIGRATION_DIGEST_SIZE],
    /// The committed decision of an export.
    pub decision: Option<WireMigrationDecisionRecord>,
    /// The participant whose receipt is still required.
    pub blocker: Option<WireMigrationBlocker>,
}

/// The committed decision of an export.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireMigrationDecisionRecord {
    /// Whether the export granted or aborted.
    pub grant: bool,
    /// Metadata op that committed the decision.
    pub op: u64,
    /// Checksum of the decision prepare.
    pub checksum: u128,
    /// Digest of the decision record.
    pub digest: [u8; MIGRATION_DIGEST_SIZE],
}

/// A participant receipt a migration still waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireMigrationBlocker {
    /// Why the participant cannot finish the export.
    pub reason: WireMigrationBlockerReason,
    /// Partition group of the participant.
    pub namespace: u64,
    /// Creation revision of the group.
    pub incarnation: u64,
    /// Frozen configuration epoch of the group.
    pub configuration_epoch: u64,
    /// Slot of the participant.
    pub node_id: u8,
    /// Disk bound to the slot.
    pub disk: u128,
}

/// The receipt a migration participant still owes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireMigrationBlockerReason {
    /// A durable seal receipt.
    Seal,
    /// The unseal of the group after an abort.
    Unseal,
    /// Producer history on this copy cannot cross the migration.
    ProducerState,
    /// Participants reported conflicting retained offset ranges for the same seal.
    RangeConflict,
}

const MIGRATION_HEAD_SIZE: usize = 16 + 8 + 16 + 1 + 8 + 8 * 5 + 3 * MIGRATION_DIGEST_SIZE;
const MIGRATION_DECISION_SIZE: usize = 1 + 8 + 16 + MIGRATION_DIGEST_SIZE;
const MIGRATION_BLOCKER_SIZE: usize = 1 + 8 + 8 + 8 + 1 + 16;

/// Evidence that still blocks release activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireActivationBlocker {
    /// Whether the coordinator waits for readiness or for a durable crossing.
    pub reason: WireActivationBlockerReason,
    /// Consensus group the participant must cross.
    pub namespace: u64,
    /// Creation revision of the affected group.
    pub incarnation: u64,
    /// Frozen configuration epoch of the group.
    pub configuration_epoch: u64,
    /// Slot of the required participant.
    pub node_id: u8,
    /// Disk identity bound to the slot.
    pub storage_incarnation: u128,
}

/// The evidence still required from an activation participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireActivationBlockerReason {
    /// Awaiting authenticated per-boot readiness.
    Readiness,
    /// Awaiting a durable receipt for the ordered barrier.
    DurableCrossing,
}

/// Where a change of the metadata group's own voters stands.
///
/// Wire format:
/// ```text
/// [phase:1][target_epoch:8][source_voters:4][target_voters:4][primary_node:1]
/// [staged_nodes:4][cut_op:8][confirm_op:8][required_voters:1][missing_voters:4]
/// ```
///
/// Protocols before 0.12.7 end at `confirm_op` and read both voter fields as zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireMetadataTransitionStatus {
    /// Current phase of the configuration change.
    pub phase: WireGroupMovePhase,
    /// Configuration epoch the change installs.
    pub target_epoch: u64,
    /// Bit `n` for each voter before the change.
    pub source_voters: u32,
    /// Bit `n` for each voter after the change.
    pub target_voters: u32,
    /// The target voter that leads the target configuration first.
    pub primary_node: u8,
    /// Bit `n` for each promoted node that stored the authorization.
    pub staged_nodes: u32,
    /// The last op of the source, 0 before the cut commits.
    pub cut_op: u64,
    /// The first op of the target, 0 before it is confirmed.
    pub confirm_op: u64,
    /// Live target voters the change needs to commit and elect, 0 when the
    /// metadata primary finds enough of them.
    pub required_voters: u8,
    /// Bit `n` for each target voter the metadata primary has not freshly
    /// confirmed, and for the target primary when it is not ready.
    pub missing_voters: u32,
}

/// Where a placement operation stands, what it waits for and what the
/// operator can do about it.
///
/// Wire format:
/// ```text
/// [phase:1][operation_revision:8][subject_nodes:4][awaiting_voters:4]
/// [groups_remaining:8][moves_in_flight:4][moves_started:8][moves_completed:8]
/// [moves_abandoned:8][last_progress_op:8][has_blocked_group:1][blocked_group:8]
/// [blocked_node:1][choices:1][cancellable:1][stop]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WirePlacementStatus {
    /// Current phase of the placement operation.
    pub phase: WirePlacementPhase,
    /// The metadata op of the record's last change. Every coordinator step
    /// names it.
    pub operation_revision: u64,
    /// Bit `n` for each node the operation acts on.
    pub subject_nodes: u32,
    /// Bit `n` for each node the metadata voters must hold, 0 when the
    /// operation does not wait for them.
    pub awaiting_voters: u32,
    /// Groups that still hold a copy the operation must move, counted from
    /// committed state.
    pub groups_remaining: u64,
    /// Started moves that have yet to finish.
    pub moves_in_flight: u32,
    /// Total moves this placement operation started.
    pub moves_started: u64,
    /// Started moves that completed.
    pub moves_completed: u64,
    /// Started moves abandoned before completion.
    pub moves_abandoned: u64,
    /// The metadata op of the last step the operation took.
    pub last_progress_op: u64,
    /// The namespace of the group the blocker names.
    pub blocked_group: Option<u64>,
    /// The node the blocker names, [`NO_NODE`] for none.
    pub blocked_node: u8,
    /// Bits of [`choices`].
    pub choices: u8,
    /// Whether a cancellation still stops work the operation has not
    /// started.
    pub cancellable: bool,
    /// Stop verdict for the node affected by the operation.
    pub stop: WireNodeStop,
}

/// Whether a node may stop, and on what the verdict rests.
///
/// Wire format:
/// ```text
/// [kind:1][node:1][safe:1][incarnation:16][primaries:4][decided_op:8]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireNodeStop {
    /// Basis of the verdict, or `None` when no verdict is available.
    pub kind: WireNodeStopKind,
    /// Slot of the assessed or removed node, or [`NO_NODE`].
    pub node: u8,
    /// A removal is always safe. An assessment is safe only for the
    /// observation the response names.
    pub safe: bool,
    /// The disk a removal released, 0 for an assessment.
    pub incarnation: u128,
    /// Partitions the node still led when assessed.
    pub primaries: u32,
    /// The metadata op that completed a removal, or the membership revision
    /// an assessment read.
    pub decided_op: u64,
}

/// What the observer last heard of one partition group, and where its move
/// stands.
///
/// Wire format:
/// ```text
/// [namespace:8][created_revision:8][view:4][commit:8][age_us:8][stale:1]
/// [move_phase:1][move_operation:8][target_epoch:8][target_nodes:4]
/// [primary_node:1][cut_op:8][confirm_op:8][witnesses_needed:1]
/// [witnesses_present:4][missing_nodes:4][released_nodes:4]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterGroupProgressResponse {
    /// Packed stream, topic and partition key of [`crate::namespace`].
    pub namespace: u64,
    /// Metadata creation revision of the partition. It changes when a partition id is reused.
    pub created_revision: u64,
    /// View that the reporting primary leads in the partition group.
    pub view: u32,
    /// Commit op of the partition group on the primary.
    pub commit: u64,
    /// How long ago the observer received the report, in microseconds.
    pub age_us: u64,
    /// The metadata primary found no copy newer than its stale cutoff, so the report lists no
    /// member in sync until the primary reports again.
    pub stale: bool,
    /// Progress of the partition group's move.
    pub movement: WireGroupMovement,
}

/// Group progress in the layout selected by the enclosing operation kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireOperationGroup {
    /// The observer's partition progress.
    Partition(ClusterGroupProgressResponse),
    /// The frozen group's checkpoint receipts and the observer's partition progress.
    Activation {
        /// Latest observation for this incarnation.
        progress: ClusterGroupProgressResponse,
        /// Committed barrier op, zero until recorded.
        barrier_op: u64,
        /// Every participant reported a durable checkpoint at the barrier.
        crossed: bool,
    },
}

/// The move of one group, all zero for a group that is not moving.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireGroupMovement {
    /// Current phase of the configuration change.
    pub phase: WireGroupMovePhase,
    /// The move's operation id, 0 before it starts.
    pub operation_id: u64,
    /// Configuration epoch the change installs.
    pub target_epoch: u64,
    /// Bit `n` for each target node.
    pub target_nodes: u32,
    /// [`NO_NODE`] before the target is chosen.
    pub primary_node: u8,
    /// The last op of the source, 0 before the cut commits.
    pub cut_op: u64,
    /// The first op of the target, 0 before it is confirmed.
    pub confirm_op: u64,
    /// Target witnesses the next step needs.
    pub witnesses_needed: u8,
    /// Bit `n` for each target node that witnessed the target.
    pub witnesses_present: u32,
    /// Bit `n` for each target node the next step still waits for.
    pub missing_nodes: u32,
    /// Bit `n` for each source-only node that released its copy.
    pub released_nodes: u32,
    /// Node and store check preventing the group from moving, when present.
    pub store_blocker: Option<(u8, PartitionStoreBlocker)>,
}

impl WireGroupMovement {
    /// Progress reported for a partition without a move.
    pub const NONE: Self = Self {
        phase: WireGroupMovePhase::None,
        operation_id: 0,
        target_epoch: 0,
        target_nodes: 0,
        primary_node: NO_NODE,
        cut_op: 0,
        confirm_op: 0,
        witnesses_needed: 0,
        witnesses_present: 0,
        missing_nodes: 0,
        released_nodes: 0,
        store_blocker: None,
    };
}

impl WireNodeStop {
    /// An operation with no stop verdict.
    pub const NONE: Self = Self {
        kind: WireNodeStopKind::None,
        node: NO_NODE,
        safe: false,
        incarnation: 0,
        primaries: 0,
        decided_op: 0,
    };
}

const HEAD_SIZE: usize = 8 + 16 + 1 + 1 + 8 + 1 + 8 + 8 + 8 + 16 + 1 + CLUSTER_OBSERVATION_SIZE;
const MOVEMENT_SIZE: usize = 1 + 8 + 8 + 4 + 1 + 8 + 8 + 1 + 4 + 4 + 4 + 10;
const GROUP_SIZE: usize = 8 + 8 + 4 + 8 + 8 + 1 + MOVEMENT_SIZE;
const STOP_SIZE: usize = 1 + 1 + 1 + 16 + 4 + 8;
const PLACEMENT_SIZE: usize = 1 + 8 + 4 + 4 + 8 + 4 + 8 + 8 + 8 + 8 + 1 + 8 + 1 + 1 + 1 + STOP_SIZE;
const METADATA_SIZE: usize = 1 + 8 + 4 + 4 + 1 + 4 + 8 + 8;
const METADATA_QUORUM_SIZE: usize = 1 + 4;

/// Refuses a node id that is neither a node nor [`NO_NODE`].
fn optional_node(node: u8, offset: usize) -> Result<u8, WireError> {
    if node == NO_NODE {
        return Ok(node);
    }
    check_node_id(node, offset)
}

impl WireEncode for WireGroupMovement {
    fn encoded_size(&self) -> usize {
        MOVEMENT_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.phase.as_u8());
        buf.put_u64_le(self.operation_id);
        buf.put_u64_le(self.target_epoch);
        buf.put_u32_le(self.target_nodes);
        buf.put_u8(self.primary_node);
        buf.put_u64_le(self.cut_op);
        buf.put_u64_le(self.confirm_op);
        buf.put_u8(self.witnesses_needed);
        buf.put_u32_le(self.witnesses_present);
        buf.put_u32_le(self.missing_nodes);
        buf.put_u32_le(self.released_nodes);
        buf.put_u8(self.store_blocker.map_or(NO_NODE, |(node, _)| node));
        PartitionStoreBlocker::put(self.store_blocker.map(|(_, reason)| reason), buf);
    }
}

impl WireDecode for WireGroupMovement {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let node = optional_node(read_u8(buf, 51)?, 51)?;
        let reason = PartitionStoreBlocker::read(buf, 52)?;
        if (node == NO_NODE) != reason.is_none() {
            return Err(WireError::Validation(Cow::Borrowed(
                "store blocker and reporting node disagree",
            )));
        }
        Ok((
            Self {
                phase: WireGroupMovePhase::from_code(read_u8(buf, 0)?)?,
                operation_id: read_u64_le(buf, 1)?,
                target_epoch: read_u64_le(buf, 9)?,
                target_nodes: read_u32_le(buf, 17)?,
                primary_node: optional_node(read_u8(buf, 21)?, 21)?,
                cut_op: read_u64_le(buf, 22)?,
                confirm_op: read_u64_le(buf, 30)?,
                witnesses_needed: read_u8(buf, 38)?,
                witnesses_present: read_u32_le(buf, 39)?,
                missing_nodes: read_u32_le(buf, 43)?,
                released_nodes: read_u32_le(buf, 47)?,
                store_blocker: reason.map(|reason| (node, reason)),
            },
            MOVEMENT_SIZE,
        ))
    }
}

impl WireEncode for WireNodeStop {
    fn encoded_size(&self) -> usize {
        STOP_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.kind.as_u8());
        buf.put_u8(self.node);
        put_flag(buf, self.safe);
        buf.put_u128_le(self.incarnation);
        buf.put_u32_le(self.primaries);
        buf.put_u64_le(self.decided_op);
    }
}

impl WireDecode for WireNodeStop {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((
            Self {
                kind: WireNodeStopKind::from_code(read_u8(buf, 0)?)?,
                node: optional_node(read_u8(buf, 1)?, 1)?,
                safe: read_flag(buf, 2)?,
                incarnation: read_u128_le(buf, 3)?,
                primaries: read_u32_le(buf, 19)?,
                decided_op: read_u64_le(buf, 23)?,
            },
            STOP_SIZE,
        ))
    }
}

impl WireEncode for WirePlacementStatus {
    fn encoded_size(&self) -> usize {
        PLACEMENT_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.phase.as_u8());
        buf.put_u64_le(self.operation_revision);
        buf.put_u32_le(self.subject_nodes);
        buf.put_u32_le(self.awaiting_voters);
        buf.put_u64_le(self.groups_remaining);
        buf.put_u32_le(self.moves_in_flight);
        buf.put_u64_le(self.moves_started);
        buf.put_u64_le(self.moves_completed);
        buf.put_u64_le(self.moves_abandoned);
        buf.put_u64_le(self.last_progress_op);
        put_flag(buf, self.blocked_group.is_some());
        buf.put_u64_le(self.blocked_group.unwrap_or_default());
        buf.put_u8(self.blocked_node);
        buf.put_u8(self.choices);
        put_flag(buf, self.cancellable);
        self.stop.encode(buf);
    }
}

impl WireDecode for WirePlacementStatus {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let choices = read_u8(buf, 71)?;
        if choices & !choices::ALL != 0 {
            return Err(WireError::Validation(Cow::Owned(format!(
                "unknown cluster operation choices {choices:#04x}"
            ))));
        }
        let (stop, _) = WireNodeStop::decode(buf.get(73..).unwrap_or_default())?;
        Ok((
            Self {
                phase: WirePlacementPhase::from_code(read_u8(buf, 0)?)?,
                operation_revision: read_u64_le(buf, 1)?,
                subject_nodes: read_u32_le(buf, 9)?,
                awaiting_voters: read_u32_le(buf, 13)?,
                groups_remaining: read_u64_le(buf, 17)?,
                moves_in_flight: read_u32_le(buf, 25)?,
                moves_started: read_u64_le(buf, 29)?,
                moves_completed: read_u64_le(buf, 37)?,
                moves_abandoned: read_u64_le(buf, 45)?,
                last_progress_op: read_u64_le(buf, 53)?,
                blocked_group: read_flag(buf, 61)?
                    .then(|| read_u64_le(buf, 62))
                    .transpose()?,
                blocked_node: optional_node(read_u8(buf, 70)?, 70)?,
                choices,
                cancellable: read_flag(buf, 72)?,
                stop,
            },
            PLACEMENT_SIZE,
        ))
    }
}

impl WireEncode for WireMetadataTransitionStatus {
    fn encoded_size(&self) -> usize {
        METADATA_SIZE + METADATA_QUORUM_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.encode_with_quorum(buf, true);
    }
}

impl WireDecode for WireMetadataTransitionStatus {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Self::decode_with_quorum(buf, true)
    }
}

impl WireMetadataTransitionStatus {
    fn encode_with_quorum(&self, buf: &mut BytesMut, quorum: bool) {
        buf.put_u8(self.phase.as_u8());
        buf.put_u64_le(self.target_epoch);
        buf.put_u32_le(self.source_voters);
        buf.put_u32_le(self.target_voters);
        buf.put_u8(self.primary_node);
        buf.put_u32_le(self.staged_nodes);
        buf.put_u64_le(self.cut_op);
        buf.put_u64_le(self.confirm_op);
        if quorum {
            buf.put_u8(self.required_voters);
            buf.put_u32_le(self.missing_voters);
        }
    }

    fn decode_with_quorum(buf: &[u8], quorum: bool) -> Result<(Self, usize), WireError> {
        let (required_voters, missing_voters, length) = if quorum {
            (
                read_u8(buf, METADATA_SIZE)?,
                read_u32_le(buf, METADATA_SIZE + 1)?,
                METADATA_QUORUM_SIZE,
            )
        } else {
            (0, 0, 0)
        };
        Ok((
            Self {
                phase: WireGroupMovePhase::from_code(read_u8(buf, 0)?)?,
                target_epoch: read_u64_le(buf, 1)?,
                source_voters: read_u32_le(buf, 9)?,
                target_voters: read_u32_le(buf, 13)?,
                primary_node: check_node_id(read_u8(buf, 17)?, 17)?,
                staged_nodes: read_u32_le(buf, 18)?,
                cut_op: read_u64_le(buf, 22)?,
                confirm_op: read_u64_le(buf, 30)?,
                required_voters,
                missing_voters,
            },
            METADATA_SIZE + length,
        ))
    }
}

impl WireEncode for WireOperationGroup {
    fn encoded_size(&self) -> usize {
        match self {
            Self::Partition(_) => GROUP_SIZE,
            Self::Activation { .. } => GROUP_SIZE + 9,
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::Partition(progress) => progress.encode(buf),
            Self::Activation {
                progress,
                barrier_op,
                crossed,
            } => {
                progress.encode(buf);
                buf.put_u64_le(*barrier_op);
                put_flag(buf, *crossed);
            }
        }
    }
}

impl WireEncode for ClusterGroupProgressResponse {
    fn encoded_size(&self) -> usize {
        GROUP_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.encode_with_movement(buf, true);
    }
}

impl WireDecode for ClusterGroupProgressResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Self::decode_with_movement(buf, true)
    }
}

impl ClusterGroupProgressResponse {
    fn encode_with_movement(&self, buf: &mut BytesMut, extended: bool) {
        buf.put_u64_le(self.namespace);
        buf.put_u64_le(self.created_revision);
        buf.put_u32_le(self.view);
        buf.put_u64_le(self.commit);
        buf.put_u64_le(self.age_us);
        put_flag(buf, self.stale);
        if extended {
            self.movement.encode(buf);
        }
    }

    fn decode_with_movement(buf: &[u8], extended: bool) -> Result<(Self, usize), WireError> {
        let (movement, length) = if extended {
            WireGroupMovement::decode(buf.get(37..).unwrap_or_default())?
        } else {
            (WireGroupMovement::NONE, 0)
        };
        Ok((
            Self {
                namespace: read_u64_le(buf, 0)?,
                created_revision: read_u64_le(buf, 8)?,
                view: read_u32_le(buf, 16)?,
                commit: read_u64_le(buf, 20)?,
                age_us: read_u64_le(buf, 28)?,
                stale: read_flag(buf, 36)?,
                movement,
            },
            37 + length,
        ))
    }
}

impl WireEncode for WireActivationStatus {
    fn encoded_size(&self) -> usize {
        73 + usize::from(self.blocker.is_some()) * 42
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.source_level);
        buf.put_u32_le(self.target_level);
        buf.put_u64_le(self.groups_total);
        buf.put_u64_le(self.groups_crossed);
        buf.put_u64_le(self.used_entries);
        buf.put_u64_le(self.reserved_entries);
        buf.put_u64_le(self.remaining_entries);
        buf.put_u64_le(self.used_bytes);
        buf.put_u64_le(self.reserved_bytes);
        buf.put_u64_le(self.remaining_bytes);
        put_flag(buf, self.blocker.is_some());
        if let Some(blocker) = &self.blocker {
            buf.put_u8(match blocker.reason {
                WireActivationBlockerReason::Readiness => 1,
                WireActivationBlockerReason::DurableCrossing => 2,
            });
            buf.put_u64_le(blocker.namespace);
            buf.put_u64_le(blocker.incarnation);
            buf.put_u64_le(blocker.configuration_epoch);
            buf.put_u8(blocker.node_id);
            buf.put_u128_le(blocker.storage_incarnation);
        }
    }
}

impl WireDecode for WireActivationStatus {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let blocker = if read_flag(buf, 72)? {
            let reason = match read_u8(buf, 73)? {
                1 => WireActivationBlockerReason::Readiness,
                2 => WireActivationBlockerReason::DurableCrossing,
                value => {
                    return Err(WireError::UnknownDiscriminant {
                        type_name: "WireActivationBlockerReason",
                        value,
                        offset: 73,
                    });
                }
            };
            let blocker = WireActivationBlocker {
                reason,
                namespace: read_u64_le(buf, 74)?,
                incarnation: read_u64_le(buf, 82)?,
                configuration_epoch: read_u64_le(buf, 90)?,
                node_id: check_node_id(read_u8(buf, 98)?, 98)?,
                storage_incarnation: read_u128_le(buf, 99)?,
            };
            if blocker.storage_incarnation == 0 {
                return Err(WireError::Validation(Cow::Borrowed(
                    "activation blocker disk is unbound",
                )));
            }
            Some(blocker)
        } else {
            None
        };
        let status = Self {
            source_level: read_u32_le(buf, 0)?,
            target_level: read_u32_le(buf, 4)?,
            groups_total: read_u64_le(buf, 8)?,
            groups_crossed: read_u64_le(buf, 16)?,
            used_entries: read_u64_le(buf, 24)?,
            reserved_entries: read_u64_le(buf, 32)?,
            remaining_entries: read_u64_le(buf, 40)?,
            used_bytes: read_u64_le(buf, 48)?,
            reserved_bytes: read_u64_le(buf, 56)?,
            remaining_bytes: read_u64_le(buf, 64)?,
            blocker,
        };
        if status.groups_total == 0
            || status.groups_crossed > status.groups_total
            || status.source_level == 0
            || status.source_level >= status.target_level
            || (status.groups_crossed == status.groups_total && status.blocker.is_some())
        {
            return Err(WireError::Validation(Cow::Borrowed(
                "invalid release activation status",
            )));
        }
        Ok((status, status.encoded_size()))
    }
}

impl WireEncode for WireMigrationStatus {
    fn encoded_size(&self) -> usize {
        MIGRATION_HEAD_SIZE
            + 1
            + self.decision.map_or(0, |_| MIGRATION_DECISION_SIZE)
            + 1
            + self.blocker.map_or(0, |_| MIGRATION_BLOCKER_SIZE)
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u128_le(self.migration_id);
        buf.put_u64_le(self.generation);
        buf.put_u128_le(self.peer_cluster);
        buf.put_u8(self.phase.as_u8());
        buf.put_u64_le(self.catalog_revision);
        buf.put_u64_le(self.groups_total);
        buf.put_u64_le(self.groups_sealed);
        buf.put_u64_le(self.groups_unsealed);
        buf.put_u64_le(self.receipts_total);
        buf.put_u64_le(self.receipts_present);
        buf.put_slice(&self.manifest);
        buf.put_slice(&self.target_root);
        buf.put_slice(&self.evidence);
        put_flag(buf, self.decision.is_some());
        if let Some(decision) = &self.decision {
            buf.put_u8(if decision.grant { 1 } else { 2 });
            buf.put_u64_le(decision.op);
            buf.put_u128_le(decision.checksum);
            buf.put_slice(&decision.digest);
        }
        put_flag(buf, self.blocker.is_some());
        if let Some(blocker) = &self.blocker {
            buf.put_u8(match blocker.reason {
                WireMigrationBlockerReason::Seal => 1,
                WireMigrationBlockerReason::Unseal => 2,
                WireMigrationBlockerReason::ProducerState => 3,
                WireMigrationBlockerReason::RangeConflict => 4,
            });
            buf.put_u64_le(blocker.namespace);
            buf.put_u64_le(blocker.incarnation);
            buf.put_u64_le(blocker.configuration_epoch);
            buf.put_u8(blocker.node_id);
            buf.put_u128_le(blocker.disk);
        }
    }
}

impl WireMigrationStatus {
    fn decode_for_kind(
        buf: &[u8],
        kind: WireClusterOperationKind,
    ) -> Result<(Option<Self>, usize), WireError> {
        if !kind.is_migration() {
            return Ok((None, 0));
        }
        let (migration, size) = Self::decode(buf)?;
        let import = matches!(
            migration.phase,
            WireMigrationPhase::Closed | WireMigrationPhase::Prepared | WireMigrationPhase::Opened
        );
        let revoked = kind == WireClusterOperationKind::MigrationImport
            && migration.phase == WireMigrationPhase::Aborted
            && migration.decision.is_none();
        if !revoked && import != (kind == WireClusterOperationKind::MigrationImport) {
            return Err(WireError::Validation(Cow::Borrowed(
                "migration phase belongs to another operation kind",
            )));
        }
        Ok((Some(migration), size))
    }
}

impl WireDecode for WireMigrationStatus {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let mut position = MIGRATION_HEAD_SIZE;
        let decision = if read_flag(buf, position)? {
            let at = position + 1;
            let grant = match read_u8(buf, at)? {
                1 => true,
                2 => false,
                value => {
                    return Err(WireError::UnknownDiscriminant {
                        type_name: "WireMigrationDecisionRecord",
                        value,
                        offset: at,
                    });
                }
            };
            position += 1 + MIGRATION_DECISION_SIZE;
            Some(WireMigrationDecisionRecord {
                grant,
                op: read_u64_le(buf, at + 1)?,
                checksum: read_u128_le(buf, at + 9)?,
                digest: read_digest(buf, at + 25)?,
            })
        } else {
            position += 1;
            None
        };
        let blocker = if read_flag(buf, position)? {
            let at = position + 1;
            let reason = match read_u8(buf, at)? {
                1 => WireMigrationBlockerReason::Seal,
                2 => WireMigrationBlockerReason::Unseal,
                3 => WireMigrationBlockerReason::ProducerState,
                4 => WireMigrationBlockerReason::RangeConflict,
                value => {
                    return Err(WireError::UnknownDiscriminant {
                        type_name: "WireMigrationBlockerReason",
                        value,
                        offset: at,
                    });
                }
            };
            position += 1 + MIGRATION_BLOCKER_SIZE;
            Some(WireMigrationBlocker {
                reason,
                namespace: read_u64_le(buf, at + 1)?,
                incarnation: read_u64_le(buf, at + 9)?,
                configuration_epoch: read_u64_le(buf, at + 17)?,
                node_id: check_node_id(read_u8(buf, at + 25)?, at + 25)?,
                disk: read_u128_le(buf, at + 26)?,
            })
        } else {
            position += 1;
            None
        };
        let status = Self {
            migration_id: read_u128_le(buf, 0)?,
            generation: read_u64_le(buf, 16)?,
            peer_cluster: read_u128_le(buf, 24)?,
            phase: WireMigrationPhase::from_code(read_u8(buf, 40)?)?,
            catalog_revision: read_u64_le(buf, 41)?,
            groups_total: read_u64_le(buf, 49)?,
            groups_sealed: read_u64_le(buf, 57)?,
            groups_unsealed: read_u64_le(buf, 65)?,
            receipts_total: read_u64_le(buf, 73)?,
            receipts_present: read_u64_le(buf, 81)?,
            manifest: read_digest(buf, 89)?,
            target_root: read_digest(buf, 121)?,
            evidence: read_digest(buf, 153)?,
            decision,
            blocker,
        };
        if status.migration_id == 0
            || status.generation == 0
            || status.groups_sealed > status.groups_total
            || status.groups_unsealed > status.groups_total
            || status.receipts_present > status.receipts_total
            || status.decision.is_some_and(|record| record.op == 0)
            || status
                .blocker
                .is_some_and(|participant| participant.disk == 0)
        {
            return Err(WireError::Validation(Cow::Borrowed(
                "invalid migration status",
            )));
        }
        Ok((status, position))
    }
}

impl WireEncode for ClusterOperationResponse {
    fn encoded_size(&self) -> usize {
        HEAD_SIZE
            + 2
            + self.placement.as_ref().map_or(0, WireEncode::encoded_size)
            + self.metadata.as_ref().map_or(0, WireEncode::encoded_size)
            + self.activation.as_ref().map_or(0, WireEncode::encoded_size)
            + self.migration.as_ref().map_or(0, WireEncode::encoded_size)
            + self.groups.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.encode_status(buf, true, true);
    }
}

impl WireDecode for ClusterOperationResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Self::decode_status(buf, true, true)
    }
}

impl ClusterOperationResponse {
    fn needs_supervised_migration(&self) -> bool {
        (self.kind == WireClusterOperationKind::MigrationImport
            && self
                .migration
                .is_some_and(|status| status.phase == WireMigrationPhase::Aborted))
            || self
                .migration
                .and_then(|status| status.blocker)
                .is_some_and(|blocker| blocker.reason == WireMigrationBlockerReason::RangeConflict)
    }

    /// Encode the negotiated layout, returning `None` if it cannot represent this operation.
    #[must_use]
    pub fn to_bytes_for_protocol(&self, version: u32) -> Option<Bytes> {
        let extended = version & !ROUTES_BY_EPOCH >= PLACEMENT_STATUS_PROTOCOL;
        if (!extended && !self.legacy_admission())
            || (self.kind == WireClusterOperationKind::ReleaseActivation
                && version & !ROUTES_BY_EPOCH < RELEASE_ACTIVATION_PROTOCOL)
            || (self.kind.is_migration() && version & !ROUTES_BY_EPOCH < MIGRATION_PROTOCOL)
            || (self.needs_supervised_migration()
                && version & !ROUTES_BY_EPOCH < SUPERVISED_MIGRATION_PROTOCOL)
        {
            return None;
        }
        let quorum = version & !ROUTES_BY_EPOCH >= SUPERVISED_MIGRATION_PROTOCOL;
        let mut bytes = BytesMut::with_capacity(self.encoded_size());
        self.encode_status(&mut bytes, extended, quorum);
        Some(bytes.freeze())
    }

    /// # Errors
    /// Returns a wire error for an invalid response in the negotiated layout.
    pub fn decode_for_protocol(buf: &[u8], version: u32) -> Result<Self, WireError> {
        let extended = version & !ROUTES_BY_EPOCH >= PLACEMENT_STATUS_PROTOCOL;
        let quorum = version & !ROUTES_BY_EPOCH >= SUPERVISED_MIGRATION_PROTOCOL;
        let (status, _) = Self::decode_status(buf, extended, quorum)?;
        if !extended && !status.legacy_admission() {
            return Err(WireError::Validation(Cow::Borrowed(
                "unknown admission status for protocol 0.12.3",
            )));
        }
        if status.kind == WireClusterOperationKind::ReleaseActivation
            && version & !ROUTES_BY_EPOCH < RELEASE_ACTIVATION_PROTOCOL
        {
            return Err(WireError::Validation(Cow::Borrowed(
                "release activation status requires a newer protocol",
            )));
        }
        if (status.kind.is_migration() && version & !ROUTES_BY_EPOCH < MIGRATION_PROTOCOL)
            || (status.needs_supervised_migration()
                && version & !ROUTES_BY_EPOCH < SUPERVISED_MIGRATION_PROTOCOL)
        {
            return Err(WireError::Validation(Cow::Borrowed(
                "migration status requires a newer protocol",
            )));
        }
        Ok(status)
    }

    const fn legacy_admission(&self) -> bool {
        matches!(self.kind, WireClusterOperationKind::Admission)
            && matches!(
                self.state,
                WireClusterOperationState::Pending
                    | WireClusterOperationState::Bound
                    | WireClusterOperationState::Cancelled
                    | WireClusterOperationState::Expired
            )
            && matches!(
                self.blocker,
                WireClusterBlocker::None
                    | WireClusterBlocker::AwaitingJoiner
                    | WireClusterBlocker::Expired
            )
    }

    fn encode_status(&self, buf: &mut BytesMut, extended: bool, quorum: bool) {
        buf.put_u64_le(self.operation_id);
        buf.put_u128_le(self.request_id);
        buf.put_u8(self.kind.as_u8());
        buf.put_u8(self.state.as_u8());
        buf.put_u64_le(self.revision);
        buf.put_u8(self.node_id);
        buf.put_u64_le(self.created_at_us);
        buf.put_u64_le(self.expires_at_us);
        buf.put_u64_le(self.updated_op);
        buf.put_u128_le(self.bound_incarnation);
        buf.put_u8(self.blocker.as_u8());
        self.observation.encode(buf);
        if extended {
            put_flag(buf, self.placement.is_some());
            if let Some(placement) = &self.placement {
                placement.encode(buf);
            }
            put_flag(buf, self.metadata.is_some());
            if let Some(metadata) = &self.metadata {
                metadata.encode_with_quorum(buf, quorum);
            }
        }
        debug_assert_eq!(
            self.activation.is_some(),
            self.kind == WireClusterOperationKind::ReleaseActivation
        );
        if let Some(activation) = &self.activation {
            activation.encode(buf);
        }
        debug_assert_eq!(self.migration.is_some(), self.kind.is_migration());
        if let Some(migration) = &self.migration {
            migration.encode(buf);
        }
        self.groups.encode_with(buf, |group, buf| match group {
            WireOperationGroup::Partition(progress) => progress.encode_with_movement(buf, extended),
            WireOperationGroup::Activation { .. } => group.encode(buf),
        });
    }

    fn decode_status(buf: &[u8], extended: bool, quorum: bool) -> Result<(Self, usize), WireError> {
        let operation_id = read_u64_le(buf, 0)?;
        let request_id = read_u128_le(buf, 8)?;
        let kind = WireClusterOperationKind::from_code(read_u8(buf, 24)?)?;
        let state = WireClusterOperationState::from_code(read_u8(buf, 25)?)?;
        let revision = read_u64_le(buf, 26)?;
        let node_id = check_node_id(read_u8(buf, 34)?, 34)?;
        let created_at_us = read_u64_le(buf, 35)?;
        let expires_at_us = read_u64_le(buf, 43)?;
        let updated_op = read_u64_le(buf, 51)?;
        let bound_incarnation = read_u128_le(buf, 59)?;
        let blocker = WireClusterBlocker::from_code(read_u8(buf, 75)?)?;
        let (observation, _) = WireClusterObservation::decode(buf.get(76..).unwrap_or_default())?;
        let mut position = HEAD_SIZE;
        let read_flag_at = |cursor: &mut usize| -> Result<bool, WireError> {
            if !extended {
                return Ok(false);
            }
            let flag = read_flag(buf, *cursor)?;
            *cursor += 1;
            Ok(flag)
        };
        let placement = if read_flag_at(&mut position)? {
            let (placement, size) =
                WirePlacementStatus::decode(buf.get(position..).unwrap_or_default())?;
            position += size;
            Some(placement)
        } else {
            None
        };
        let metadata = if read_flag_at(&mut position)? {
            let (metadata, size) = WireMetadataTransitionStatus::decode_with_quorum(
                buf.get(position..).unwrap_or_default(),
                quorum,
            )?;
            position += size;
            Some(metadata)
        } else {
            None
        };
        let activation = if kind == WireClusterOperationKind::ReleaseActivation {
            let (activation, size) =
                WireActivationStatus::decode(buf.get(position..).unwrap_or_default())?;
            position += size;
            Some(activation)
        } else {
            None
        };
        let (migration, migration_size) =
            WireMigrationStatus::decode_for_kind(buf.get(position..).unwrap_or_default(), kind)?;
        position += migration_size;
        let (groups, consumed) =
            PageResponse::decode_with(buf.get(position..).unwrap_or_default(), |bytes| {
                let (progress, size) =
                    ClusterGroupProgressResponse::decode_with_movement(bytes, extended)?;
                if kind == WireClusterOperationKind::ReleaseActivation {
                    let barrier_op = read_u64_le(bytes, size)?;
                    let crossed = read_flag(bytes, size + 8)?;
                    if crossed && barrier_op == 0 {
                        return Err(WireError::Validation(Cow::Borrowed(
                            "crossed activation group has no barrier",
                        )));
                    }
                    Ok((
                        WireOperationGroup::Activation {
                            progress,
                            barrier_op,
                            crossed,
                        },
                        size + 9,
                    ))
                } else {
                    Ok((WireOperationGroup::Partition(progress), size))
                }
            })?;
        Ok((
            Self {
                operation_id,
                request_id,
                kind,
                state,
                revision,
                node_id,
                created_at_us,
                expires_at_us,
                updated_op,
                bound_incarnation,
                blocker,
                observation,
                placement,
                metadata,
                activation,
                migration,
                groups,
            },
            position + consumed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::cluster::WireObserverRole;
    use crate::primitives::page::WirePageCursor;

    fn group() -> ClusterGroupProgressResponse {
        ClusterGroupProgressResponse {
            namespace: 1,
            created_revision: 2,
            view: 4,
            commit: 5,
            age_us: 8,
            stale: true,
            movement: WireGroupMovement::NONE,
        }
    }

    fn moving_group() -> ClusterGroupProgressResponse {
        ClusterGroupProgressResponse {
            movement: WireGroupMovement {
                phase: WireGroupMovePhase::CutCommitted,
                operation_id: 41,
                target_epoch: 1,
                target_nodes: 0b1011,
                primary_node: 3,
                cut_op: 90,
                confirm_op: 0,
                witnesses_needed: 2,
                witnesses_present: 0b1000,
                missing_nodes: 0b0011,
                released_nodes: 0,
                store_blocker: Some((
                    3,
                    PartitionStoreBlocker::UnreadableSegment { start_offset: 10 },
                )),
            },
            ..group()
        }
    }

    fn placement() -> WirePlacementStatus {
        WirePlacementStatus {
            phase: WirePlacementPhase::Moving,
            operation_revision: 44,
            subject_nodes: 0b100,
            awaiting_voters: 0,
            groups_remaining: 7,
            moves_in_flight: 1,
            moves_started: 3,
            moves_completed: 2,
            moves_abandoned: 0,
            last_progress_op: 44,
            blocked_group: Some(0x0102),
            blocked_node: 4,
            choices: choices::CANCEL | choices::ADD_NODE,
            cancellable: true,
            stop: WireNodeStop {
                kind: WireNodeStopKind::Removed,
                node: 2,
                safe: true,
                incarnation: 0x12,
                primaries: 0,
                decided_op: 50,
            },
        }
    }

    fn response() -> ClusterOperationResponse {
        ClusterOperationResponse {
            operation_id: 40,
            request_id: 0x0102,
            kind: WireClusterOperationKind::Admission,
            state: WireClusterOperationState::Pending,
            revision: 40,
            node_id: 3,
            created_at_us: 11,
            expires_at_us: 12,
            updated_op: 40,
            bound_incarnation: 0,
            blocker: WireClusterBlocker::AwaitingJoiner,
            observation: WireClusterObservation {
                metadata_view: 2,
                configuration_epoch: 1,
                observer: 0,
                observer_role: WireObserverRole::Backup,
                served_at_us: 13,
            },
            placement: None,
            metadata: None,
            activation: None,
            migration: None,
            groups: PageResponse {
                items: vec![WireOperationGroup::Partition(group())],
                next: Some(WirePageCursor::Id(1)),
            },
        }
    }

    fn metadata_status() -> WireMetadataTransitionStatus {
        WireMetadataTransitionStatus {
            phase: WireGroupMovePhase::CutCommitted,
            target_epoch: 2,
            source_voters: 0b0111,
            target_voters: 0b1111,
            primary_node: 1,
            staged_nodes: 0b1000,
            cut_op: 90,
            confirm_op: 0,
            required_voters: 3,
            missing_voters: 0b1010,
        }
    }

    fn metadata_change() -> ClusterOperationResponse {
        ClusterOperationResponse {
            kind: WireClusterOperationKind::MetadataMembership,
            state: WireClusterOperationState::InProgress,
            blocker: WireClusterBlocker::None,
            metadata: Some(metadata_status()),
            groups: PageResponse {
                items: Vec::new(),
                next: None,
            },
            ..response()
        }
    }

    fn evacuation() -> ClusterOperationResponse {
        ClusterOperationResponse {
            kind: WireClusterOperationKind::Evacuation,
            state: WireClusterOperationState::InProgress,
            blocker: WireClusterBlocker::NoEligibleDestination,
            placement: Some(placement()),
            metadata: None,
            activation: None,
            migration: None,
            groups: PageResponse {
                items: vec![
                    WireOperationGroup::Partition(moving_group()),
                    WireOperationGroup::Partition(group()),
                ],
                next: None,
            },
            ..response()
        }
    }

    fn activation() -> ClusterOperationResponse {
        ClusterOperationResponse {
            kind: WireClusterOperationKind::ReleaseActivation,
            state: WireClusterOperationState::InProgress,
            blocker: WireClusterBlocker::None,
            placement: None,
            metadata: None,
            activation: Some(WireActivationStatus {
                source_level: 1,
                target_level: 2,
                groups_total: 3,
                groups_crossed: 1,
                used_entries: 4,
                reserved_entries: 5,
                remaining_entries: 6,
                used_bytes: 2048,
                reserved_bytes: 2560,
                remaining_bytes: 3072,
                blocker: Some(WireActivationBlocker {
                    reason: WireActivationBlockerReason::DurableCrossing,
                    namespace: 7,
                    incarnation: 8,
                    configuration_epoch: 9,
                    node_id: 31,
                    storage_incarnation: u128::MAX - 1,
                }),
            }),
            groups: PageResponse {
                items: vec![
                    WireOperationGroup::Activation {
                        progress: group(),
                        barrier_op: 17,
                        crossed: true,
                    },
                    WireOperationGroup::Activation {
                        progress: group(),
                        barrier_op: 0,
                        crossed: false,
                    },
                ],
                next: None,
            },
            ..response()
        }
    }

    fn export() -> ClusterOperationResponse {
        ClusterOperationResponse {
            kind: WireClusterOperationKind::MigrationExport,
            state: WireClusterOperationState::InProgress,
            blocker: WireClusterBlocker::None,
            placement: None,
            metadata: None,
            activation: None,
            migration: Some(WireMigrationStatus {
                migration_id: 0x11,
                generation: 2,
                peer_cluster: 0x33,
                phase: WireMigrationPhase::Granted,
                catalog_revision: 4,
                groups_total: 3,
                groups_sealed: 3,
                groups_unsealed: 0,
                receipts_total: 9,
                receipts_present: 9,
                manifest: [5; MIGRATION_DIGEST_SIZE],
                target_root: [6; MIGRATION_DIGEST_SIZE],
                evidence: [7; MIGRATION_DIGEST_SIZE],
                decision: Some(WireMigrationDecisionRecord {
                    grant: true,
                    op: 8,
                    checksum: u128::MAX - 1,
                    digest: [9; MIGRATION_DIGEST_SIZE],
                }),
                blocker: Some(WireMigrationBlocker {
                    reason: WireMigrationBlockerReason::Unseal,
                    namespace: 10,
                    incarnation: 11,
                    configuration_epoch: 12,
                    node_id: 31,
                    disk: u128::MAX - 2,
                }),
            }),
            groups: PageResponse {
                items: Vec::new(),
                next: None,
            },
            ..response()
        }
    }

    #[test]
    fn given_a_producer_state_blocker_when_reading_status_should_preserve_the_reporting_disk() {
        let mut status = export().migration.expect("migration");
        status.blocker.as_mut().expect("participant").reason =
            WireMigrationBlockerReason::ProducerState;
        let bytes = status.to_bytes();
        assert_eq!(bytes[bytes.len() - MIGRATION_BLOCKER_SIZE], 3);
        assert_eq!(
            WireMigrationStatus::decode_from(&bytes).expect("decode"),
            status
        );
    }

    #[test]
    fn given_a_migration_result_when_reading_status_should_require_the_migration_protocol() {
        let export = export();
        let encoded = export.to_bytes();
        let status = &encoded[HEAD_SIZE + 2..];
        assert_eq!(encoded[24], 19);
        assert_eq!(&status[..16], &0x11u128.to_le_bytes());
        assert_eq!(status[40], 4);
        assert_eq!(&status[89..121], &[5; MIGRATION_DIGEST_SIZE]);
        assert_eq!(&status[185..187], &[1, 1]);
        assert_eq!(&status[187..195], &8u64.to_le_bytes());
        assert_eq!(&status[243..245], &[1, 2]);
        assert_eq!(status[269], 31);
        for protocol in [PLACEMENT_STATUS_PROTOCOL, RELEASE_ACTIVATION_PROTOCOL] {
            assert!(export.to_bytes_for_protocol(protocol).is_none());
            assert!(ClusterOperationResponse::decode_for_protocol(&encoded, protocol).is_err());
        }
        let negotiated = MIGRATION_PROTOCOL | ROUTES_BY_EPOCH;
        assert_eq!(
            export.to_bytes_for_protocol(negotiated),
            Some(encoded.clone())
        );
        assert_eq!(
            ClusterOperationResponse::decode_for_protocol(&encoded, negotiated).unwrap(),
            export,
        );
        for length in 0..encoded.len() {
            assert!(ClusterOperationResponse::decode(&encoded[..length]).is_err());
        }
    }

    #[test]
    fn given_a_revoked_import_when_reading_status_should_require_the_new_layout() {
        let mut operation = export();
        operation.kind = WireClusterOperationKind::MigrationImport;
        operation.state = WireClusterOperationState::Cancelled;
        let status = operation.migration.as_mut().unwrap();
        status.phase = WireMigrationPhase::Aborted;
        status.decision = None;
        status.blocker = None;
        assert!(
            operation
                .to_bytes_for_protocol(MIGRATION_PROTOCOL)
                .is_none()
        );
        let bytes = operation
            .to_bytes_for_protocol(SUPERVISED_MIGRATION_PROTOCOL)
            .unwrap();
        assert_eq!(
            ClusterOperationResponse::decode_for_protocol(&bytes, SUPERVISED_MIGRATION_PROTOCOL)
                .unwrap(),
            operation
        );
        assert!(ClusterOperationResponse::decode_for_protocol(&bytes, MIGRATION_PROTOCOL).is_err());
    }

    #[test]
    fn given_an_uncommitted_decision_or_unbound_blocker_when_decoding_should_reject_the_status() {
        let status = export().migration.unwrap();
        let mut uncommitted = status;
        uncommitted.decision.as_mut().unwrap().op = 0;
        let mut unbound = status;
        unbound.blocker.as_mut().unwrap().disk = 0;
        for invalid in [uncommitted, unbound] {
            assert!(WireMigrationStatus::decode_from(&invalid.to_bytes()).is_err());
        }
    }

    #[test]
    fn given_an_unknown_migration_blocker_when_decoding_should_reject_the_status() {
        let mut bytes = export().migration.unwrap().to_bytes().to_vec();
        let reason = bytes.len() - MIGRATION_BLOCKER_SIZE;
        bytes[reason] = u8::MAX;
        assert!(WireMigrationStatus::decode_from(&bytes).is_err());
    }

    #[test]
    fn given_a_phase_from_the_other_migration_kind_when_decoding_should_reject_it() {
        let mut status = export();
        status.kind = WireClusterOperationKind::MigrationImport;
        assert!(ClusterOperationResponse::decode_from(&status.to_bytes()).is_err());
        status.kind = WireClusterOperationKind::MigrationExport;
        status.migration.as_mut().unwrap().phase = WireMigrationPhase::Opened;
        assert!(ClusterOperationResponse::decode_from(&status.to_bytes()).is_err());
    }

    #[test]
    fn given_a_migration_status_without_a_decision_or_blocker_when_round_tripping_should_keep_it() {
        let mut status = export().migration.expect("migration status");
        status.decision = None;
        status.blocker = None;
        status.phase = WireMigrationPhase::Closed;
        let bytes = status.to_bytes();
        assert_eq!(bytes.len(), MIGRATION_HEAD_SIZE + 2);
        assert_eq!(
            WireMigrationStatus::decode(&bytes).expect("decode"),
            (status, bytes.len())
        );
        let mut unknown_phase = bytes.to_vec();
        unknown_phase[40] = 7;
        assert!(WireMigrationStatus::decode(&unknown_phase).is_err());
    }

    #[test]
    fn given_an_activation_result_when_reading_status_should_require_the_new_client_protocol() {
        let activation = activation();
        let encoded = activation.to_bytes();
        let status = &encoded[HEAD_SIZE + 2..HEAD_SIZE + 2 + 115];
        assert_eq!(encoded[24], 18);
        assert_eq!(&status[..8], &[1, 0, 0, 0, 2, 0, 0, 0]);
        assert_eq!(&status[8..16], &3u64.to_le_bytes());
        assert_eq!(&status[16..24], &1u64.to_le_bytes());
        assert_eq!(&status[72..74], &[1, 2]);
        assert_eq!(&status[74..82], &7u64.to_le_bytes());
        assert_eq!(&status[82..90], &8u64.to_le_bytes());
        assert_eq!(&status[90..98], &9u64.to_le_bytes());
        assert_eq!(status[98], 31);
        assert_eq!(&status[99..], &(u128::MAX - 1).to_le_bytes());
        for protocol in [
            crate::version::IGGY_PROTOCOL_VERSION_MIN,
            PLACEMENT_STATUS_PROTOCOL,
        ] {
            assert!(activation.to_bytes_for_protocol(protocol).is_none());
            assert!(ClusterOperationResponse::decode_for_protocol(&encoded, protocol).is_err());
        }
        let negotiated = RELEASE_ACTIVATION_PROTOCOL | ROUTES_BY_EPOCH;
        assert_eq!(
            activation.to_bytes_for_protocol(negotiated),
            Some(encoded.clone())
        );
        assert_eq!(
            ClusterOperationResponse::decode_for_protocol(&encoded, negotiated).unwrap(),
            activation,
        );
    }

    #[test]
    fn given_an_activation_status_when_a_blocker_cannot_identify_an_outstanding_disk_should_refuse_it()
     {
        let status = activation().activation.unwrap();
        let blocker = status.blocker.unwrap();
        let mut unknown_reason = status.to_bytes().to_vec();
        unknown_reason[73] = 3;
        assert!(WireActivationStatus::decode_from(&unknown_reason).is_err());
        for inconsistent in [
            WireActivationStatus {
                blocker: Some(WireActivationBlocker {
                    storage_incarnation: 0,
                    ..blocker
                }),
                ..status
            },
            WireActivationStatus {
                groups_crossed: status.groups_total,
                ..status
            },
            WireActivationStatus {
                groups_crossed: status.groups_total + 1,
                blocker: None,
                ..status
            },
        ] {
            assert!(WireActivationStatus::decode_from(&inconsistent.to_bytes()).is_err());
        }
    }

    #[test]
    fn given_an_activation_group_when_decoding_should_require_a_valid_crossing_flag_and_barrier() {
        let bytes = activation().to_bytes();
        let mut malformed = bytes.to_vec();
        let last = malformed.last_mut().unwrap();
        *last = 1;
        assert!(ClusterOperationResponse::decode_from(&malformed).is_err());
        *malformed.last_mut().unwrap() = 2;
        assert!(ClusterOperationResponse::decode_from(&malformed).is_err());
    }

    #[test]
    fn given_a_legacy_protocol_when_reading_admission_should_use_the_original_paged_group_layout() {
        let admission = response();
        let legacy = crate::version::IGGY_PROTOCOL_VERSION_MIN;
        let current = PLACEMENT_STATUS_PROTOCOL;
        for version in [legacy, legacy | crate::ROUTES_BY_EPOCH] {
            let bytes = admission
                .to_bytes_for_protocol(version)
                .expect("legacy admission");
            assert_eq!(bytes.len(), HEAD_SIZE + 10 + 4 + 37);
            assert_eq!(
                ClusterOperationResponse::decode_for_protocol(&bytes, version)
                    .expect("decode admission"),
                admission
            );
            assert!(ClusterOperationResponse::decode_for_protocol(&bytes, current).is_err());
            assert!(evacuation().to_bytes_for_protocol(version).is_none());
        }
        assert_eq!(
            admission.to_bytes_for_protocol(current),
            Some(admission.to_bytes())
        );
    }

    #[test]
    fn given_a_group_when_encoding_should_pin_the_bytes() {
        let bytes = group().to_bytes();
        let mut expected = Vec::new();
        for (value, width) in [(1u64, 8), (2, 8), (4, 4), (5, 8), (8, 8)] {
            expected.extend_from_slice(&value.to_le_bytes()[..width]);
        }
        expected.push(1);
        expected.push(0);
        expected.extend_from_slice(&[0; 20]);
        expected.push(NO_NODE);
        expected.extend_from_slice(&[0; 29]);
        expected.push(NO_NODE);
        expected.extend_from_slice(&[0; 9]);
        assert_eq!(&bytes[..], &expected[..]);
    }

    #[test]
    fn given_a_reported_store_blocker_when_decoding_should_require_its_node_and_reason() {
        let movement = moving_group().movement;
        let encoded = movement.to_bytes();
        assert_eq!(&encoded[51..53], &[3, 2]);
        assert_eq!(&encoded[53..61], &10u64.to_le_bytes());
        for (index, invalid) in [(51, NO_NODE), (51, 32), (52, 0), (52, 1), (52, 3)] {
            let mut malformed = encoded.to_vec();
            malformed[index] = invalid;
            assert!(WireGroupMovement::decode(&malformed).is_err());
        }
    }

    #[test]
    fn given_a_placement_status_when_encoding_should_pin_the_offsets() {
        let bytes = placement().to_bytes();
        assert_eq!(bytes.len(), PLACEMENT_SIZE);
        assert_eq!(bytes[0], WirePlacementPhase::Moving.as_u8());
        assert_eq!(bytes[61], 1, "a blocked group");
        assert_eq!(&bytes[62..70], &0x0102u64.to_le_bytes());
        assert_eq!(bytes[70], 4);
        assert_eq!(bytes[71], choices::CANCEL | choices::ADD_NODE);
        assert_eq!(bytes[73], WireNodeStopKind::Removed.as_u8());
        assert_eq!(
            WirePlacementStatus::decode(&bytes).unwrap(),
            (placement(), PLACEMENT_SIZE)
        );
    }

    #[test]
    fn given_a_metadata_transition_status_when_encoding_should_pin_the_offsets() {
        let bytes = metadata_status().to_bytes();
        assert_eq!(bytes.len(), METADATA_SIZE + METADATA_QUORUM_SIZE);
        assert_eq!(bytes[0], WireGroupMovePhase::CutCommitted.as_u8());
        assert_eq!(&bytes[1..9], &2u64.to_le_bytes());
        assert_eq!(&bytes[9..13], &0b0111u32.to_le_bytes());
        assert_eq!(&bytes[13..17], &0b1111u32.to_le_bytes());
        assert_eq!(bytes[17], 1);
        assert_eq!(&bytes[18..22], &0b1000u32.to_le_bytes());
        assert_eq!(&bytes[22..30], &90u64.to_le_bytes());
        assert_eq!(&bytes[30..38], &0u64.to_le_bytes());
        assert_eq!(bytes[38], 3);
        assert_eq!(&bytes[39..43], &0b1010u32.to_le_bytes());
        assert_eq!(
            WireMetadataTransitionStatus::decode(&bytes).unwrap(),
            (metadata_status(), METADATA_SIZE + METADATA_QUORUM_SIZE)
        );
        let mut primary = bytes.to_vec();
        primary[17] = 32;
        assert!(WireMetadataTransitionStatus::decode(&primary).is_err());
        assert!(WireMetadataTransitionStatus::decode(&bytes[..METADATA_SIZE + 4]).is_err());
    }

    #[test]
    fn given_a_blocked_metadata_change_when_reading_status_should_carry_the_voters_only_from_0_12_7()
     {
        let blocked = ClusterOperationResponse {
            blocker: WireClusterBlocker::UnavailableVoter,
            ..metadata_change()
        };
        let metadata_at = HEAD_SIZE + 2;
        for routes in [0, ROUTES_BY_EPOCH] {
            let current = SUPERVISED_MIGRATION_PROTOCOL | routes;
            let bytes = blocked
                .to_bytes_for_protocol(current)
                .expect("0.12.7 status");
            assert_eq!(
                bytes.len(),
                metadata_at + METADATA_SIZE + METADATA_QUORUM_SIZE + 1 + 4
            );
            assert_eq!(bytes[metadata_at + METADATA_SIZE], 3);
            assert_eq!(
                &bytes[metadata_at + METADATA_SIZE + 1..metadata_at + METADATA_SIZE + 5],
                &0b1010u32.to_le_bytes()
            );
            assert_eq!(
                ClusterOperationResponse::decode_for_protocol(&bytes, current).unwrap(),
                blocked
            );

            let mut legacy_layout = bytes[..metadata_at + METADATA_SIZE].to_vec();
            legacy_layout
                .extend_from_slice(&bytes[metadata_at + METADATA_SIZE + METADATA_QUORUM_SIZE..]);
            let without_voters = ClusterOperationResponse {
                metadata: Some(WireMetadataTransitionStatus {
                    required_voters: 0,
                    missing_voters: 0,
                    ..metadata_status()
                }),
                ..blocked.clone()
            };
            for older in [
                PLACEMENT_STATUS_PROTOCOL,
                RELEASE_ACTIVATION_PROTOCOL,
                MIGRATION_PROTOCOL,
            ] {
                let older = older | routes;
                let encoded = blocked.to_bytes_for_protocol(older).expect("older status");
                assert_eq!(&encoded[..], &legacy_layout[..]);
                assert_eq!(
                    without_voters.to_bytes_for_protocol(older),
                    Some(encoded.clone())
                );
                assert_eq!(
                    ClusterOperationResponse::decode_for_protocol(&encoded, older).unwrap(),
                    without_voters
                );
            }
        }
    }

    #[test]
    fn given_an_operation_when_round_tripping_should_keep_every_field() {
        for response in [response(), evacuation(), metadata_change(), activation()] {
            let bytes = response.to_bytes();
            assert_eq!(bytes.len(), response.encoded_size());
            assert_eq!(bytes[24], response.kind.as_u8());
            assert_eq!(bytes[75], response.blocker.as_u8());
            assert_eq!(
                ClusterOperationResponse::decode(&bytes).unwrap(),
                (response, bytes.len())
            );
        }
        assert_eq!(
            response().to_bytes().len(),
            HEAD_SIZE + 2 + 10 + 4 + GROUP_SIZE
        );
        assert_eq!(
            metadata_change().to_bytes().len(),
            HEAD_SIZE + 2 + METADATA_SIZE + METADATA_QUORUM_SIZE + 1 + 4
        );
    }

    #[test]
    fn given_a_truncated_or_padded_operation_when_decoding_should_refuse() {
        for response in [response(), evacuation(), metadata_change(), activation()] {
            let mut bytes = response.to_bytes().to_vec();
            for length in 0..bytes.len() {
                assert!(ClusterOperationResponse::decode(&bytes[..length]).is_err());
            }
            bytes.push(0);
            assert!(ClusterOperationResponse::decode(&bytes).is_err());
        }
    }

    #[test]
    fn given_unknown_choices_or_a_node_of_32_when_decoding_should_refuse() {
        let mut choice = placement().to_bytes().to_vec();
        choice[71] = 1 << 7;
        assert!(WirePlacementStatus::decode(&choice).is_err());
        let mut node = placement().to_bytes().to_vec();
        node[70] = 32;
        assert!(WirePlacementStatus::decode(&node).is_err());
        let mut primary = moving_group().to_bytes().to_vec();
        primary[37 + 21] = 32;
        assert!(ClusterGroupProgressResponse::decode(&primary).is_err());
    }
}
