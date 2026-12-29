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
use crate::primitives::cluster::{PartitionStoreBlocker, WireClusterTransitionKind, check_node_id};
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// One step of a cluster operation that a node observed and the metadata
/// group records. The server proposes it, no client sends it.
///
/// Wire format:
/// ```text
/// [kind:1][step]
/// BindStaticDisk: [slot:1][incarnation:16]
/// CutCommitted:   [operation_id:8][namespace:8][partition_incarnation:8]
///                 [source_epoch:8][cut_op:8][cut_checksum:16][cut_view:4]
/// Confirmed:      [operation_id:8][namespace:8][partition_incarnation:8]
///                 [target_epoch:8][confirm_op:8][acked_nodes:4]
/// Released:       [operation_id:8][node:1][incarnation:16]
/// Staged:         [operation_id:8][namespace:8][partition_incarnation:8]
///                 [source_epoch:8][staged_nodes:4]
/// MetadataStaged: [operation_id:8][node:1][incarnation:16]
/// MetadataCut:    [operation_id:8][source_epoch:8][target_digest:16][cut_view:4]
/// MetadataConfirmed: [operation_id:8][target_epoch:8][cut_op:8]
/// StoreDuty:      [node:1][duty:1][successor:1]
///   FencedOwnerReleased: [incarnation:16] after the successor
/// AdvancePlacement: [operation_id:8][expected_revision:8][step_kind:1][step]
///   Settle: empty
///   Move:   [namespace:8][partition_incarnation:8][from:1][to:1][primary:1]
///   MetadataVoters: [primary:1]
/// MigrationSealed:   [operation_id:8][namespace:8][incarnation:8][configuration_epoch:8]
///                    [node:1][disk:16][seal_op:8][seal_checksum:16][start_offset:8][end_offset:8]
/// MigrationProducerState: [operation_id:8][namespace:8][incarnation:8][configuration_epoch:8]
///                         [node:1][disk:16]
/// MigrationUnsealed: [operation_id:8][namespace:8][incarnation:8][configuration_epoch:8]
///                    [node:1][unseal_op:8]
/// AbandonedDonorsReleased: [operation_id:8]
/// MetadataTransitionPruned: [operation_id:8]
/// ReleasedDiskRecorded: [node:1][incarnation:16]
/// StoreReleaseDropped:  [node:1][incarnation:16]
/// RetentionStart: [namespace:8][incarnation:8][configuration_epoch:8]
///                 [node:1][start_offset:8][metadata_op:8]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportClusterTransitionRequest {
    /// The primary requests an abort after the pause deadline.
    MigrationExpired {
        /// Export to resolve.
        operation_id: u64,
        /// Attempt that owns the seal.
        generation: u64,
        /// Original deadline in Unix microseconds.
        deadline_us: u64,
    },
    /// A static roster node records the disk it runs on, once.
    BindStaticDisk {
        /// Configured node slot whose disk is bound.
        slot: u8,
        /// Storage incarnation that identifies this disk.
        incarnation: u128,
    },
    /// The source configuration of a partition move committed its last op.
    CutCommitted {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Creation revision that distinguishes a recreated partition.
        partition_incarnation: u64,
        /// Configuration epoch of the group before the change.
        source_epoch: u64,
        /// Last committed op of the source configuration.
        cut_op: u64,
        /// Checksum of the entry at the cut.
        cut_checksum: u128,
        /// View in which the source primary proposed the cut.
        cut_view: u32,
    },
    /// The source configuration of a partition move committed an explicit
    /// abandonment before any cut committed.
    MoveAbandoned {
        /// Id of the cluster operation this report settles.
        operation_id: u64,
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Creation revision that distinguishes a recreated partition.
        partition_incarnation: u64,
        /// Configuration epoch of the group in which abandonment committed.
        source_epoch: u64,
        /// Committed op of the abandonment command in the source log.
        abandon_op: u64,
        /// Checksum of the abandonment prepare header, or 0 after state transfer.
        abandon_checksum: u128,
    },
    /// The target configuration committed its first op. `acked_nodes` holds
    /// bit `n` for each target node known to store it.
    Confirmed {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Creation revision that distinguishes a recreated partition.
        partition_incarnation: u64,
        /// Configuration epoch of the group after the change.
        target_epoch: u64,
        /// First committed op of the target configuration.
        confirm_op: u64,
        /// Bit mask of target nodes known to store the confirmation.
        acked_nodes: u32,
    },
    /// A node that only the source configuration held dropped its copy.
    Released {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Node slot named by this report or placement step.
        node: u8,
        /// Storage incarnation that identifies this disk.
        incarnation: u128,
    },
    /// An epoch-zero source released its copy from the disk bound to this slot.
    BoundSourceReleased {
        /// The move that dropped the copy.
        operation_id: u64,
        /// Source node that released its copy.
        node: u8,
        /// Disk that held the copy.
        incarnation: u128,
    },
    /// The source primary served history to the incoming nodes in bit mask
    /// `staged_nodes`, for the move's status.
    Staged {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Creation revision that distinguishes a recreated partition.
        partition_incarnation: u64,
        /// Configuration epoch of the group before the change.
        source_epoch: u64,
        /// Bit mask of incoming nodes to which the source served history.
        staged_nodes: u32,
    },
    /// A node the metadata transition promotes stored the authorization on
    /// the disk `incarnation`.
    MetadataStaged {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Node slot named by this report or placement step.
        node: u8,
        /// Storage incarnation that identifies this disk.
        incarnation: u128,
    },
    /// The last op of the metadata group's source configuration. It binds
    /// the exact target by its digest, and `cut_view` is the view its
    /// primary proposed it in.
    MetadataCut {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Configuration epoch of the group before the change.
        source_epoch: u64,
        /// Digest that binds the cut to the proposed target configuration.
        target_digest: u128,
        /// View in which the source primary proposed the cut.
        cut_view: u32,
    },
    /// The first op of the metadata group's target configuration.
    MetadataConfirmed {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Configuration epoch of the group after the change.
        target_epoch: u64,
        /// Last committed op of the source configuration.
        cut_op: u64,
    },
    /// A store duty of `node` changed.
    StoreDuty {
        /// Node slot named by this report or placement step.
        node: u8,
        /// Change to the named node's store responsibilities.
        duty: WireStoreDuty,
    },
    /// Result of checking a partition store for a placement operation.
    PartitionStoreChecked {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Operation revision against which the step was planned.
        expected_revision: u64,
        /// Node slot named by this report or placement step.
        node: u8,
        /// Reason the store check failed, or `None` if it passed.
        blocker: Option<PartitionStoreBlocker>,
    },
    /// The placement coordinator on the metadata primary takes one step of
    /// placement operation `operation_id`, planned against its revision
    /// `expected_revision`. Never relayed.
    AdvancePlacement {
        /// Id of the cluster operation this report advances.
        operation_id: u64,
        /// Operation revision against which the step was planned.
        expected_revision: u64,
        /// Placement action chosen by the coordinator.
        step: WirePlacementStep,
    },
    /// Authorize dispatch for exactly one frozen release activation inventory.
    AuthorizeActivation {
        /// Metadata op that created the activation.
        generation: u64,
        /// Digest of the ordered inventory checked before dispatch.
        inventory_digest: [u8; 32],
    },
    /// A participant persisted a group's release activation crossing.
    ActivationCrossed {
        /// Metadata op that created the activation.
        generation: u64,
        /// Namespace, including the metadata namespace.
        namespace: u64,
        /// Group creation revision.
        incarnation: u64,
        /// Configuration under which the barrier was ordered.
        configuration_epoch: u64,
        /// Node reporting its own durable crossing.
        node: u8,
        /// Storage incarnation that persisted the crossing.
        disk: u128,
        /// Committed operation of the barrier.
        barrier_op: u64,
        /// Checksum of the original barrier prepare.
        barrier_checksum: u128,
    },
    /// Publish the activated behavior after all groups durably crossed.
    FinishActivation {
        /// Metadata op that created the activation.
        generation: u64,
    },
    /// Order the metadata group's barrier after dispatch authorization.
    OrderMetadataActivationBarrier {
        /// Metadata op that created the activation.
        generation: u64,
    },
    /// A participant persisted its migration seal of a frozen partition.
    MigrationSealed {
        /// Id of the export operation.
        operation_id: u64,
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Group creation revision.
        incarnation: u64,
        /// Configuration under which the seal was ordered.
        configuration_epoch: u64,
        /// Node reporting its own durable seal.
        node: u8,
        /// Storage incarnation that persisted the seal.
        disk: u128,
        /// Committed operation of the seal.
        seal_op: u64,
        /// Checksum of the seal prepare.
        seal_checksum: u128,
        /// First retained offset at the seal.
        start_offset: u64,
        /// Next offset the partition would have assigned at the seal.
        end_offset: u64,
    },
    /// One frozen participant still holds producer history.
    MigrationProducerState {
        /// Export operation.
        operation_id: u64,
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Group creation revision.
        incarnation: u64,
        /// Frozen configuration epoch.
        configuration_epoch: u64,
        /// Participant reporting its own copy.
        node: u8,
        /// Disk that holds the producer history.
        disk: u128,
    },
    /// A frozen partition committed its migration unseal after an abort.
    MigrationUnsealed {
        /// Id of the export operation.
        operation_id: u64,
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Group creation revision.
        incarnation: u64,
        /// Configuration under which the unseal was ordered.
        configuration_epoch: u64,
        /// Primary that committed the unseal.
        node: u8,
        /// Committed operation of the unseal.
        unseal_op: u64,
    },
    /// The metadata primary releases the donors of an abandoned move whose
    /// partition is gone. Never relayed.
    AbandonedDonorsReleased {
        /// Abandoned move that retains the donors.
        operation_id: u64,
    },
    /// The metadata primary drops a closed metadata voter change from a full
    /// history. Never relayed.
    MetadataTransitionPruned {
        /// Closed metadata voter change to drop.
        operation_id: u64,
    },
    /// The metadata primary records that a completed evacuation or replacement
    /// released a disk, before the histories that name it drop it. Never
    /// relayed.
    ReleasedDiskRecorded {
        /// Node slot that the disk left.
        node: u8,
        /// Storage incarnation that identifies this disk.
        incarnation: u128,
    },
    /// The metadata primary drops the settled objects record of a voter that
    /// stays, which a cancelled evacuation left behind. Never relayed.
    StoreReleaseDropped {
        /// Node slot that writes to the store again.
        node: u8,
        /// Disk that settled its objects.
        incarnation: u128,
    },
    /// A voter reports the first offset it still holds after local retention
    /// trimmed its prefix, so the metadata primary can raise the deletion
    /// floor to the offset every voter has already dropped. A start at or
    /// below the first offset that the committed floor keeps retracts the
    /// voter's earlier report.
    RetentionStart {
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Group creation revision.
        incarnation: u64,
        /// Configuration under which the voter reports.
        configuration_epoch: u64,
        /// Voter reporting its own retained start.
        node: u8,
        /// First offset the voter still retains locally. A voter sends 0
        /// before each state transfer installs its history. Zero, or any
        /// start up to the first offset that the committed floor keeps,
        /// retracts the report.
        start_offset: u64,
        /// Metadata op the voter had applied when it read `start_offset`.
        /// The metadata primary counts the report as a repeat of a floor only
        /// when the voter had applied the op that opened the floor's
        /// candidate, so a report sent before the voter's history changed
        /// confirms no floor that opened after the change.
        metadata_op: u64,
    },
}

/// How a store duty of a node changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireStoreDuty {
    /// The node verified the store root as its claimer.
    Claimed,
    /// The metadata primary names the node as the next claimer. Never relayed.
    TransferClaim,
    /// The claimer stopped claiming, so the named successor owns the claim.
    ClaimReleased,
    /// The node settled its store objects, handing what is left to `successor`.
    ObjectsSettled {
        /// Node slot taking over the remaining objects, when one is needed.
        successor: Option<u8>,
    },
    /// The node found no object left in the namespace that retired node
    /// `replica` handed to it.
    NamespaceSwept {
        /// Retired node whose store namespace was checked.
        replica: u8,
    },
    /// The metadata primary proved a departing store owner is fenced and
    /// transferred its claim and/or object sweep duties to `successor`.
    /// Never relayed.
    FencedOwnerReleased {
        /// Surviving node taking over the claim and/or remaining objects.
        successor: Option<u8>,
        /// Disk of the owner whose fence the metadata primary checked.
        incarnation: u128,
    },
    /// The current metadata primary replaces an existing claim successor while
    /// the leaving claim owner is sustained unreachable. Never relayed.
    ReplaceClaimSuccessor,
}

/// One step of a placement operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WirePlacementStep {
    /// Count the moves that ended and advance the phase when it is done.
    Settle,
    /// Move the copy of a partition on node `from` to node `to`, at the same
    /// member position, with `primary` leading the target.
    Move {
        /// Packed namespace of the partition group.
        namespace: u64,
        /// Creation revision that distinguishes a recreated partition.
        partition_incarnation: u64,
        /// Node slot that relinquishes the copy.
        from: u8,
        /// Node slot that receives the copy.
        to: u8,
        /// Node slot that leads the target configuration first.
        primary: u8,
    },
    /// Promote the nodes the operation waits to see voting, or remove the
    /// node it waits to see leave, with `primary` leading the metadata target.
    MetadataVoters {
        /// Node slot that leads the target configuration first.
        primary: u8,
    },
    /// Legacy waiver step preserved for deterministic replay of pre-revision-20 WAL entries.
    WaiveLeavingNode {
        /// Id of the confirmed move whose witness can be waived.
        move_id: u64,
        /// Node slot named by this report or placement step.
        node: u8,
    },
    /// Waive the wait for a sustained-unreachable leaving node on confirmed move `move_id`
    /// without fabricating target acks or disk release proofs.
    WaiveMoveWait {
        /// Id of the confirmed move whose wait is waived.
        move_id: u64,
        /// Node slot named by this placement step.
        node: u8,
    },
    /// Supersede a confirmed move whose target has a waived leaving node by
    /// starting a replacement move that preserves the unreleased source donors.
    ReplaceWaivedTarget {
        /// Id of the confirmed move whose waived target is being replaced.
        move_id: u64,
        /// Waived leaving target node slot being replaced.
        from: u8,
        /// Replacement target node slot.
        to: u8,
        /// Node slot that leads the replacement target configuration first.
        primary: u8,
    },
    /// Cancel a staged replacement move whose incoming target is sustained
    /// unreachable so it can abandon on the source log before another target
    /// supersedes it while preserving retained donors.
    CancelStagedMove {
        /// Id of the staged replacement move to cancel.
        move_id: u64,
        /// Sustained-unreachable incoming target node slot.
        node: u8,
    },
}

const SETTLE_STEP: u8 = 0;
const MOVE_STEP: u8 = 1;
const METADATA_VOTERS_STEP: u8 = 2;
const WAIVE_LEAVING_NODE_STEP: u8 = 3;
const WAIVE_MOVE_WAIT_STEP: u8 = 4;
const REPLACE_WAIVED_TARGET_STEP: u8 = 5;
const CANCEL_STAGED_MOVE_STEP: u8 = 6;
const ADVANCE_PLACEMENT_HEAD_SIZE: usize = 8 + 8 + 1;
const MOVE_STEP_SIZE: usize = 8 + 8 + 1 + 1 + 1;
const CLAIMED_DUTY: u8 = 1;
const TRANSFER_CLAIM_DUTY: u8 = 2;
const CLAIM_RELEASED_DUTY: u8 = 3;
const OBJECTS_SETTLED_DUTY: u8 = 4;
const NAMESPACE_SWEPT_DUTY: u8 = 5;
const FENCED_OWNER_RELEASED_DUTY: u8 = 6;
const REPLACE_CLAIM_SUCCESSOR_DUTY: u8 = 7;
const NO_SUCCESSOR: u8 = u8::MAX;

const KIND_SIZE: usize = 1;
const BIND_STATIC_DISK_SIZE: usize = 1 + 16;
const CUT_COMMITTED_SIZE: usize = 8 + 8 + 8 + 8 + 8 + 16 + 4;
const MOVE_ABANDONED_SIZE: usize = 8 + 8 + 8 + 8 + 8 + 16;
const CONFIRMED_SIZE: usize = 8 + 8 + 8 + 8 + 8 + 4;
const RELEASED_SIZE: usize = 8 + 1 + 16;
const STAGED_SIZE: usize = 8 + 8 + 8 + 8 + 4;
const _: () = assert!(STAGED_SIZE == METADATA_CUT_SIZE);
const METADATA_STAGED_SIZE: usize = 8 + 1 + 16;
const METADATA_CUT_SIZE: usize = 8 + 8 + 16 + 4;
const METADATA_CONFIRMED_SIZE: usize = 8 + 8 + 8;
const PARTITION_STORE_CHECKED_SIZE: usize = 8 + 8 + 1 + 1 + 8;
const STORE_DUTY_SIZE: usize = 1 + 1 + 1;
const FENCED_OWNER_RELEASED_SIZE: usize = STORE_DUTY_SIZE + 16;
const AUTHORIZE_ACTIVATION_SIZE: usize = 8 + 32;
const ACTIVATION_CROSSED_SIZE: usize = 8 * 5 + 1 + 16 * 2;
const FINISH_ACTIVATION_SIZE: usize = 8;
const MIGRATION_PRODUCER_STATE_SIZE: usize = 8 * 4 + 1 + 16;
const MIGRATION_SEALED_SIZE: usize = 8 * 7 + 1 + 16 * 2;
const MIGRATION_UNSEALED_SIZE: usize = 8 * 5 + 1;
const CLEANUP_SIZE: usize = 8;
const DISK_CLEANUP_SIZE: usize = 1 + 16;
const RETENTION_START_SIZE: usize = 8 * 3 + 1 + 8 * 2;

impl ReportClusterTransitionRequest {
    /// Discriminant that precedes the report on the wire.
    #[must_use]
    pub const fn kind(&self) -> WireClusterTransitionKind {
        match self {
            Self::BindStaticDisk { .. } => WireClusterTransitionKind::BindStaticDisk,
            Self::CutCommitted { .. } => WireClusterTransitionKind::CutCommitted,
            Self::MoveAbandoned { .. } => WireClusterTransitionKind::MoveAbandoned,
            Self::MigrationExpired { .. } => WireClusterTransitionKind::MigrationExpired,
            Self::Confirmed { .. } => WireClusterTransitionKind::Confirmed,
            Self::Released { .. } => WireClusterTransitionKind::Released,
            Self::BoundSourceReleased { .. } => WireClusterTransitionKind::BoundSourceReleased,
            Self::Staged { .. } => WireClusterTransitionKind::Staged,
            Self::PartitionStoreChecked { .. } => WireClusterTransitionKind::PartitionStoreChecked,
            Self::MetadataStaged { .. } => WireClusterTransitionKind::MetadataStaged,
            Self::MetadataCut { .. } => WireClusterTransitionKind::MetadataCut,
            Self::MetadataConfirmed { .. } => WireClusterTransitionKind::MetadataConfirmed,
            Self::AdvancePlacement { .. } => WireClusterTransitionKind::AdvancePlacement,
            Self::StoreDuty { .. } => WireClusterTransitionKind::StoreDuty,
            Self::AuthorizeActivation { .. } => WireClusterTransitionKind::AuthorizeActivation,
            Self::ActivationCrossed { .. } => WireClusterTransitionKind::ActivationCrossed,
            Self::FinishActivation { .. } => WireClusterTransitionKind::FinishActivation,
            Self::OrderMetadataActivationBarrier { .. } => {
                WireClusterTransitionKind::OrderMetadataActivationBarrier
            }
            Self::MigrationSealed { .. } => WireClusterTransitionKind::MigrationSealed,
            Self::MigrationProducerState { .. } => {
                WireClusterTransitionKind::MigrationProducerState
            }
            Self::MigrationUnsealed { .. } => WireClusterTransitionKind::MigrationUnsealed,
            Self::AbandonedDonorsReleased { .. } => {
                WireClusterTransitionKind::AbandonedDonorsReleased
            }
            Self::MetadataTransitionPruned { .. } => {
                WireClusterTransitionKind::MetadataTransitionPruned
            }
            Self::ReleasedDiskRecorded { .. } => WireClusterTransitionKind::ReleasedDiskRecorded,
            Self::StoreReleaseDropped { .. } => WireClusterTransitionKind::StoreReleaseDropped,
            Self::RetentionStart { .. } => WireClusterTransitionKind::RetentionStart,
        }
    }

    /// Whether `size` bytes can hold one encoded report of a kind a node
    /// relays. A placement step or a fenced owner release is never relayed.
    #[must_use]
    pub const fn is_encoded_size(size: usize) -> bool {
        matches!(
            size.checked_sub(KIND_SIZE),
            Some(
                BIND_STATIC_DISK_SIZE
                    | CUT_COMMITTED_SIZE
                    | MOVE_ABANDONED_SIZE
                    | CONFIRMED_SIZE
                    | RELEASED_SIZE
                    // Also `STAGED_SIZE`, which has the same length.
                    | METADATA_CUT_SIZE
                    | METADATA_CONFIRMED_SIZE
                    | PARTITION_STORE_CHECKED_SIZE
                    | STORE_DUTY_SIZE
                    | ACTIVATION_CROSSED_SIZE
                    | MIGRATION_PRODUCER_STATE_SIZE
                    | MIGRATION_SEALED_SIZE
                    // Also `RETENTION_START_SIZE`, which has the same length.
                    | MIGRATION_UNSEALED_SIZE
            )
        )
    }

    const fn move_header(&self) -> Option<(u64, u64, u64, u64)> {
        match *self {
            Self::CutCommitted {
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch: epoch,
                ..
            }
            | Self::MoveAbandoned {
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch: epoch,
                ..
            }
            | Self::Staged {
                operation_id,
                namespace,
                partition_incarnation,
                source_epoch: epoch,
                ..
            }
            | Self::Confirmed {
                operation_id,
                namespace,
                partition_incarnation,
                target_epoch: epoch,
                ..
            } => Some((operation_id, namespace, partition_incarnation, epoch)),
            Self::BindStaticDisk { .. }
            | Self::Released { .. }
            | Self::BoundSourceReleased { .. }
            | Self::MetadataStaged { .. }
            | Self::MetadataCut { .. }
            | Self::MetadataConfirmed { .. }
            | Self::StoreDuty { .. }
            | Self::PartitionStoreChecked { .. }
            | Self::AuthorizeActivation { .. }
            | Self::ActivationCrossed { .. }
            | Self::FinishActivation { .. }
            | Self::OrderMetadataActivationBarrier { .. }
            | Self::MigrationExpired { .. }
            | Self::MigrationProducerState { .. }
            | Self::MigrationSealed { .. }
            | Self::MigrationUnsealed { .. }
            | Self::AbandonedDonorsReleased { .. }
            | Self::MetadataTransitionPruned { .. }
            | Self::ReleasedDiskRecorded { .. }
            | Self::StoreReleaseDropped { .. }
            | Self::RetentionStart { .. }
            | Self::AdvancePlacement { .. } => None,
        }
    }

    const fn step_size(&self) -> usize {
        match self {
            Self::BindStaticDisk { .. } => BIND_STATIC_DISK_SIZE,
            Self::CutCommitted { .. } => CUT_COMMITTED_SIZE,
            Self::MoveAbandoned { .. } => MOVE_ABANDONED_SIZE,
            Self::Confirmed { .. } => CONFIRMED_SIZE,
            Self::Released { .. } | Self::BoundSourceReleased { .. } => RELEASED_SIZE,
            Self::Staged { .. } => STAGED_SIZE,
            Self::PartitionStoreChecked { .. } => PARTITION_STORE_CHECKED_SIZE,
            Self::AdvancePlacement {
                step: WirePlacementStep::Settle,
                ..
            } => ADVANCE_PLACEMENT_HEAD_SIZE,
            Self::AdvancePlacement {
                step: WirePlacementStep::Move { .. },
                ..
            } => ADVANCE_PLACEMENT_HEAD_SIZE + MOVE_STEP_SIZE,
            Self::AdvancePlacement {
                step: WirePlacementStep::MetadataVoters { .. },
                ..
            } => ADVANCE_PLACEMENT_HEAD_SIZE + 1,
            Self::AdvancePlacement {
                step:
                    WirePlacementStep::WaiveLeavingNode { .. }
                    | WirePlacementStep::WaiveMoveWait { .. }
                    | WirePlacementStep::CancelStagedMove { .. },
                ..
            } => ADVANCE_PLACEMENT_HEAD_SIZE + 8 + 1,
            Self::AdvancePlacement {
                step: WirePlacementStep::ReplaceWaivedTarget { .. },
                ..
            } => ADVANCE_PLACEMENT_HEAD_SIZE + 8 + 3,
            Self::MetadataStaged { .. } => METADATA_STAGED_SIZE,
            Self::MetadataCut { .. } => METADATA_CUT_SIZE,
            Self::MetadataConfirmed { .. } => METADATA_CONFIRMED_SIZE,
            Self::StoreDuty {
                duty: WireStoreDuty::FencedOwnerReleased { .. },
                ..
            } => FENCED_OWNER_RELEASED_SIZE,
            Self::StoreDuty { .. } => STORE_DUTY_SIZE,
            Self::AuthorizeActivation { .. } => AUTHORIZE_ACTIVATION_SIZE,
            Self::ActivationCrossed { .. } => ACTIVATION_CROSSED_SIZE,
            Self::FinishActivation { .. } | Self::OrderMetadataActivationBarrier { .. } => {
                FINISH_ACTIVATION_SIZE
            }
            Self::MigrationExpired { .. } => 24,
            Self::MigrationProducerState { .. } => MIGRATION_PRODUCER_STATE_SIZE,
            Self::MigrationSealed { .. } => MIGRATION_SEALED_SIZE,
            Self::MigrationUnsealed { .. } => MIGRATION_UNSEALED_SIZE,
            Self::AbandonedDonorsReleased { .. } | Self::MetadataTransitionPruned { .. } => {
                CLEANUP_SIZE
            }
            Self::ReleasedDiskRecorded { .. } | Self::StoreReleaseDropped { .. } => {
                DISK_CLEANUP_SIZE
            }
            Self::RetentionStart { .. } => RETENTION_START_SIZE,
        }
    }
}

fn decode_store_duty(buf: &[u8], at: usize) -> Result<WireStoreDuty, WireError> {
    match read_u8(buf, at)? {
        CLAIMED_DUTY => Ok(WireStoreDuty::Claimed),
        TRANSFER_CLAIM_DUTY => Ok(WireStoreDuty::TransferClaim),
        CLAIM_RELEASED_DUTY => Ok(WireStoreDuty::ClaimReleased),
        OBJECTS_SETTLED_DUTY => Ok(WireStoreDuty::ObjectsSettled {
            successor: match read_u8(buf, at + 1)? {
                NO_SUCCESSOR => None,
                node => Some(check_node_id(node, at + 1)?),
            },
        }),
        NAMESPACE_SWEPT_DUTY => Ok(WireStoreDuty::NamespaceSwept {
            replica: check_node_id(read_u8(buf, at + 1)?, at + 1)?,
        }),
        FENCED_OWNER_RELEASED_DUTY => Ok(WireStoreDuty::FencedOwnerReleased {
            successor: match read_u8(buf, at + 1)? {
                NO_SUCCESSOR => None,
                node => Some(check_node_id(node, at + 1)?),
            },
            incarnation: read_u128_le(buf, at + 2)?,
        }),
        REPLACE_CLAIM_SUCCESSOR_DUTY => Ok(WireStoreDuty::ReplaceClaimSuccessor),
        value => Err(WireError::UnknownDiscriminant {
            type_name: "WireStoreDuty",
            value,
            offset: at,
        }),
    }
}

fn decode_placement_step(buf: &[u8], at: usize) -> Result<WirePlacementStep, WireError> {
    match read_u8(buf, at)? {
        SETTLE_STEP => Ok(WirePlacementStep::Settle),
        MOVE_STEP => Ok(WirePlacementStep::Move {
            namespace: read_u64_le(buf, at + 1)?,
            partition_incarnation: read_u64_le(buf, at + 9)?,
            from: check_node_id(read_u8(buf, at + 17)?, at + 17)?,
            to: check_node_id(read_u8(buf, at + 18)?, at + 18)?,
            primary: check_node_id(read_u8(buf, at + 19)?, at + 19)?,
        }),
        METADATA_VOTERS_STEP => Ok(WirePlacementStep::MetadataVoters {
            primary: check_node_id(read_u8(buf, at + 1)?, at + 1)?,
        }),
        WAIVE_LEAVING_NODE_STEP => Ok(WirePlacementStep::WaiveLeavingNode {
            move_id: read_u64_le(buf, at + 1)?,
            node: check_node_id(read_u8(buf, at + 9)?, at + 9)?,
        }),
        WAIVE_MOVE_WAIT_STEP => Ok(WirePlacementStep::WaiveMoveWait {
            move_id: read_u64_le(buf, at + 1)?,
            node: check_node_id(read_u8(buf, at + 9)?, at + 9)?,
        }),
        REPLACE_WAIVED_TARGET_STEP => Ok(WirePlacementStep::ReplaceWaivedTarget {
            move_id: read_u64_le(buf, at + 1)?,
            from: check_node_id(read_u8(buf, at + 9)?, at + 9)?,
            to: check_node_id(read_u8(buf, at + 10)?, at + 10)?,
            primary: check_node_id(read_u8(buf, at + 11)?, at + 11)?,
        }),
        CANCEL_STAGED_MOVE_STEP => Ok(WirePlacementStep::CancelStagedMove {
            move_id: read_u64_le(buf, at + 1)?,
            node: check_node_id(read_u8(buf, at + 9)?, at + 9)?,
        }),
        value => Err(WireError::UnknownDiscriminant {
            type_name: "WirePlacementStep",
            value,
            offset: at,
        }),
    }
}

impl WireEncode for ReportClusterTransitionRequest {
    fn encoded_size(&self) -> usize {
        KIND_SIZE + self.step_size()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "The wire discriminants are enumerated together to preserve the existing encodings"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.kind().as_u8());
        if let Some((operation, namespace, incarnation, epoch)) = self.move_header() {
            buf.put_u64_le(operation);
            buf.put_u64_le(namespace);
            buf.put_u64_le(incarnation);
            buf.put_u64_le(epoch);
        }
        match *self {
            Self::BindStaticDisk { slot, incarnation } => {
                buf.put_u8(slot);
                buf.put_u128_le(incarnation);
            }
            Self::CutCommitted {
                cut_op,
                cut_checksum,
                cut_view,
                ..
            } => {
                buf.put_u64_le(cut_op);
                buf.put_u128_le(cut_checksum);
                buf.put_u32_le(cut_view);
            }
            Self::MoveAbandoned {
                abandon_op,
                abandon_checksum,
                ..
            } => {
                buf.put_u64_le(abandon_op);
                buf.put_u128_le(abandon_checksum);
            }
            Self::Confirmed {
                confirm_op,
                acked_nodes,
                ..
            } => {
                buf.put_u64_le(confirm_op);
                buf.put_u32_le(acked_nodes);
            }
            Self::PartitionStoreChecked {
                operation_id,
                expected_revision,
                node,
                blocker,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(expected_revision);
                buf.put_u8(node);
                PartitionStoreBlocker::put(blocker, buf);
            }
            Self::Staged { staged_nodes, .. } => {
                buf.put_u32_le(staged_nodes);
            }
            Self::Released {
                operation_id,
                node,
                incarnation,
            }
            | Self::BoundSourceReleased {
                operation_id,
                node,
                incarnation,
            }
            | Self::MetadataStaged {
                operation_id,
                node,
                incarnation,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u8(node);
                buf.put_u128_le(incarnation);
            }
            Self::MetadataCut {
                operation_id,
                source_epoch,
                target_digest,
                cut_view,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(source_epoch);
                buf.put_u128_le(target_digest);
                buf.put_u32_le(cut_view);
            }
            Self::MetadataConfirmed {
                operation_id,
                target_epoch,
                cut_op,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(target_epoch);
                buf.put_u64_le(cut_op);
            }
            Self::StoreDuty { node, duty } => {
                buf.put_u8(node);
                duty.encode(buf);
            }
            Self::AdvancePlacement {
                operation_id,
                expected_revision,
                step,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(expected_revision);
                encode_placement_step(step, buf);
            }
            Self::AuthorizeActivation {
                generation,
                inventory_digest,
            } => {
                buf.put_u64_le(generation);
                buf.put_slice(&inventory_digest);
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
                buf.put_u64_le(generation);
                buf.put_u64_le(namespace);
                buf.put_u64_le(incarnation);
                buf.put_u64_le(configuration_epoch);
                buf.put_u8(node);
                buf.put_u128_le(disk);
                buf.put_u64_le(barrier_op);
                buf.put_u128_le(barrier_checksum);
            }
            Self::FinishActivation { generation }
            | Self::OrderMetadataActivationBarrier { generation } => {
                buf.put_u64_le(generation);
            }
            Self::MigrationExpired {
                operation_id,
                generation,
                deadline_us,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(generation);
                buf.put_u64_le(deadline_us);
            }
            Self::MigrationProducerState {
                operation_id,
                namespace,
                incarnation,
                configuration_epoch,
                node,
                disk,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(namespace);
                buf.put_u64_le(incarnation);
                buf.put_u64_le(configuration_epoch);
                buf.put_u8(node);
                buf.put_u128_le(disk);
            }
            Self::MigrationSealed {
                operation_id,
                namespace,
                incarnation,
                configuration_epoch,
                node,
                disk,
                seal_op,
                seal_checksum,
                start_offset,
                end_offset,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(namespace);
                buf.put_u64_le(incarnation);
                buf.put_u64_le(configuration_epoch);
                buf.put_u8(node);
                buf.put_u128_le(disk);
                buf.put_u64_le(seal_op);
                buf.put_u128_le(seal_checksum);
                buf.put_u64_le(start_offset);
                buf.put_u64_le(end_offset);
            }
            Self::MigrationUnsealed {
                operation_id,
                namespace,
                incarnation,
                configuration_epoch,
                node,
                unseal_op,
            } => {
                buf.put_u64_le(operation_id);
                buf.put_u64_le(namespace);
                buf.put_u64_le(incarnation);
                buf.put_u64_le(configuration_epoch);
                buf.put_u8(node);
                buf.put_u64_le(unseal_op);
            }
            Self::AbandonedDonorsReleased { operation_id }
            | Self::MetadataTransitionPruned { operation_id } => {
                buf.put_u64_le(operation_id);
            }
            Self::ReleasedDiskRecorded { node, incarnation }
            | Self::StoreReleaseDropped { node, incarnation } => {
                buf.put_u8(node);
                buf.put_u128_le(incarnation);
            }
            Self::RetentionStart {
                namespace,
                incarnation,
                configuration_epoch,
                node,
                start_offset,
                metadata_op,
            } => {
                buf.put_u64_le(namespace);
                buf.put_u64_le(incarnation);
                buf.put_u64_le(configuration_epoch);
                buf.put_u8(node);
                buf.put_u64_le(start_offset);
                buf.put_u64_le(metadata_op);
            }
        }
    }
}

impl WireStoreDuty {
    fn encode(self, buf: &mut BytesMut) {
        let (code, successor) = match self {
            Self::Claimed => (CLAIMED_DUTY, None),
            Self::TransferClaim => (TRANSFER_CLAIM_DUTY, None),
            Self::ClaimReleased => (CLAIM_RELEASED_DUTY, None),
            Self::ObjectsSettled { successor } => (OBJECTS_SETTLED_DUTY, successor),
            Self::NamespaceSwept { replica } => (NAMESPACE_SWEPT_DUTY, Some(replica)),
            Self::FencedOwnerReleased { successor, .. } => (FENCED_OWNER_RELEASED_DUTY, successor),
            Self::ReplaceClaimSuccessor => (REPLACE_CLAIM_SUCCESSOR_DUTY, None),
        };
        buf.put_u8(code);
        buf.put_u8(successor.unwrap_or(NO_SUCCESSOR));
        if let Self::FencedOwnerReleased { incarnation, .. } = self {
            buf.put_u128_le(incarnation);
        }
    }
}

fn encode_placement_step(step: WirePlacementStep, buf: &mut BytesMut) {
    match step {
        WirePlacementStep::Settle => buf.put_u8(SETTLE_STEP),
        WirePlacementStep::Move {
            namespace,
            partition_incarnation,
            from,
            to,
            primary,
        } => {
            buf.put_u8(MOVE_STEP);
            buf.put_u64_le(namespace);
            buf.put_u64_le(partition_incarnation);
            buf.put_u8(from);
            buf.put_u8(to);
            buf.put_u8(primary);
        }
        WirePlacementStep::MetadataVoters { primary } => {
            buf.put_u8(METADATA_VOTERS_STEP);
            buf.put_u8(primary);
        }
        WirePlacementStep::WaiveLeavingNode { move_id, node } => {
            buf.put_u8(WAIVE_LEAVING_NODE_STEP);
            buf.put_u64_le(move_id);
            buf.put_u8(node);
        }
        WirePlacementStep::WaiveMoveWait { move_id, node } => {
            buf.put_u8(WAIVE_MOVE_WAIT_STEP);
            buf.put_u64_le(move_id);
            buf.put_u8(node);
        }
        WirePlacementStep::ReplaceWaivedTarget {
            move_id,
            from,
            to,
            primary,
        } => {
            buf.put_u8(REPLACE_WAIVED_TARGET_STEP);
            buf.put_u64_le(move_id);
            buf.put_u8(from);
            buf.put_u8(to);
            buf.put_u8(primary);
        }
        WirePlacementStep::CancelStagedMove { move_id, node } => {
            buf.put_u8(CANCEL_STAGED_MOVE_STEP);
            buf.put_u64_le(move_id);
            buf.put_u8(node);
        }
    }
}

impl WireDecode for ReportClusterTransitionRequest {
    #[expect(
        clippy::too_many_lines,
        reason = "The wire discriminants are decoded in one exhaustive table"
    )]
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let code = read_u8(buf, 0)?;
        let kind = WireClusterTransitionKind::from_code(code).map_err(|_| {
            WireError::UnknownDiscriminant {
                type_name: "WireClusterTransitionKind",
                value: code,
                offset: 0,
            }
        })?;
        let at = KIND_SIZE;
        let report = match kind {
            WireClusterTransitionKind::BindStaticDisk => Self::BindStaticDisk {
                slot: check_node_id(read_u8(buf, at)?, at)?,
                incarnation: read_u128_le(buf, at + 1)?,
            },
            WireClusterTransitionKind::CutCommitted => Self::CutCommitted {
                operation_id: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                partition_incarnation: read_u64_le(buf, at + 16)?,
                source_epoch: read_u64_le(buf, at + 24)?,
                cut_op: read_u64_le(buf, at + 32)?,
                cut_checksum: read_u128_le(buf, at + 40)?,
                cut_view: read_u32_le(buf, at + 56)?,
            },
            WireClusterTransitionKind::MoveAbandoned => Self::MoveAbandoned {
                operation_id: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                partition_incarnation: read_u64_le(buf, at + 16)?,
                source_epoch: read_u64_le(buf, at + 24)?,
                abandon_op: read_u64_le(buf, at + 32)?,
                abandon_checksum: read_u128_le(buf, at + 40)?,
            },
            WireClusterTransitionKind::Confirmed => Self::Confirmed {
                operation_id: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                partition_incarnation: read_u64_le(buf, at + 16)?,
                target_epoch: read_u64_le(buf, at + 24)?,
                confirm_op: read_u64_le(buf, at + 32)?,
                acked_nodes: read_u32_le(buf, at + 40)?,
            },
            WireClusterTransitionKind::PartitionStoreChecked => Self::PartitionStoreChecked {
                operation_id: read_u64_le(buf, at)?,
                expected_revision: read_u64_le(buf, at + 8)?,
                node: check_node_id(read_u8(buf, at + 16)?, at + 16)?,
                blocker: PartitionStoreBlocker::read(buf, at + 17)?,
            },
            WireClusterTransitionKind::Staged => Self::Staged {
                operation_id: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                partition_incarnation: read_u64_le(buf, at + 16)?,
                source_epoch: read_u64_le(buf, at + 24)?,
                staged_nodes: read_u32_le(buf, at + 32)?,
            },
            WireClusterTransitionKind::BoundSourceReleased => Self::BoundSourceReleased {
                operation_id: read_u64_le(buf, at)?,
                node: check_node_id(read_u8(buf, at + 8)?, at + 8)?,
                incarnation: read_u128_le(buf, at + 9)?,
            },
            WireClusterTransitionKind::Released => Self::Released {
                operation_id: read_u64_le(buf, at)?,
                node: check_node_id(read_u8(buf, at + 8)?, at + 8)?,
                incarnation: read_u128_le(buf, at + 9)?,
            },
            WireClusterTransitionKind::MetadataStaged => Self::MetadataStaged {
                operation_id: read_u64_le(buf, at)?,
                node: check_node_id(read_u8(buf, at + 8)?, at + 8)?,
                incarnation: read_u128_le(buf, at + 9)?,
            },
            WireClusterTransitionKind::MetadataCut => Self::MetadataCut {
                operation_id: read_u64_le(buf, at)?,
                source_epoch: read_u64_le(buf, at + 8)?,
                target_digest: read_u128_le(buf, at + 16)?,
                cut_view: read_u32_le(buf, at + 32)?,
            },
            WireClusterTransitionKind::MetadataConfirmed => Self::MetadataConfirmed {
                operation_id: read_u64_le(buf, at)?,
                target_epoch: read_u64_le(buf, at + 8)?,
                cut_op: read_u64_le(buf, at + 16)?,
            },
            WireClusterTransitionKind::StoreDuty => Self::StoreDuty {
                node: check_node_id(read_u8(buf, at)?, at)?,
                duty: decode_store_duty(buf, at + 1)?,
            },
            WireClusterTransitionKind::AdvancePlacement => Self::AdvancePlacement {
                operation_id: read_u64_le(buf, at)?,
                expected_revision: read_u64_le(buf, at + 8)?,
                step: decode_placement_step(buf, at + 16)?,
            },
            WireClusterTransitionKind::AuthorizeActivation => Self::AuthorizeActivation {
                generation: read_u64_le(buf, at)?,
                inventory_digest: buf
                    .get(at + 8..at + 40)
                    .and_then(|bytes| bytes.try_into().ok())
                    .ok_or_else(|| WireError::UnexpectedEof {
                        offset: at + 8,
                        need: 32,
                        have: buf.len().saturating_sub(at + 8),
                    })?,
            },
            WireClusterTransitionKind::ActivationCrossed => Self::ActivationCrossed {
                generation: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                incarnation: read_u64_le(buf, at + 16)?,
                configuration_epoch: read_u64_le(buf, at + 24)?,
                node: check_node_id(read_u8(buf, at + 32)?, at + 32)?,
                disk: read_u128_le(buf, at + 33)?,
                barrier_op: read_u64_le(buf, at + 49)?,
                barrier_checksum: read_u128_le(buf, at + 57)?,
            },
            WireClusterTransitionKind::FinishActivation => Self::FinishActivation {
                generation: read_u64_le(buf, at)?,
            },
            WireClusterTransitionKind::OrderMetadataActivationBarrier => {
                Self::OrderMetadataActivationBarrier {
                    generation: read_u64_le(buf, at)?,
                }
            }
            WireClusterTransitionKind::MigrationExpired => Self::MigrationExpired {
                operation_id: read_u64_le(buf, at)?,
                generation: read_u64_le(buf, at + 8)?,
                deadline_us: read_u64_le(buf, at + 16)?,
            },
            WireClusterTransitionKind::MigrationProducerState => Self::MigrationProducerState {
                operation_id: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                incarnation: read_u64_le(buf, at + 16)?,
                configuration_epoch: read_u64_le(buf, at + 24)?,
                node: check_node_id(read_u8(buf, at + 32)?, at + 32)?,
                disk: read_u128_le(buf, at + 33)?,
            },
            WireClusterTransitionKind::MigrationSealed => Self::MigrationSealed {
                operation_id: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                incarnation: read_u64_le(buf, at + 16)?,
                configuration_epoch: read_u64_le(buf, at + 24)?,
                node: check_node_id(read_u8(buf, at + 32)?, at + 32)?,
                disk: read_u128_le(buf, at + 33)?,
                seal_op: read_u64_le(buf, at + 49)?,
                seal_checksum: read_u128_le(buf, at + 57)?,
                start_offset: read_u64_le(buf, at + 73)?,
                end_offset: read_u64_le(buf, at + 81)?,
            },
            WireClusterTransitionKind::MigrationUnsealed => Self::MigrationUnsealed {
                operation_id: read_u64_le(buf, at)?,
                namespace: read_u64_le(buf, at + 8)?,
                incarnation: read_u64_le(buf, at + 16)?,
                configuration_epoch: read_u64_le(buf, at + 24)?,
                node: check_node_id(read_u8(buf, at + 32)?, at + 32)?,
                unseal_op: read_u64_le(buf, at + 33)?,
            },
            WireClusterTransitionKind::AbandonedDonorsReleased => Self::AbandonedDonorsReleased {
                operation_id: read_u64_le(buf, at)?,
            },
            WireClusterTransitionKind::MetadataTransitionPruned => Self::MetadataTransitionPruned {
                operation_id: read_u64_le(buf, at)?,
            },
            WireClusterTransitionKind::ReleasedDiskRecorded => Self::ReleasedDiskRecorded {
                node: check_node_id(read_u8(buf, at)?, at)?,
                incarnation: read_u128_le(buf, at + 1)?,
            },
            WireClusterTransitionKind::StoreReleaseDropped => Self::StoreReleaseDropped {
                node: check_node_id(read_u8(buf, at)?, at)?,
                incarnation: read_u128_le(buf, at + 1)?,
            },
            WireClusterTransitionKind::RetentionStart => Self::RetentionStart {
                namespace: read_u64_le(buf, at)?,
                incarnation: read_u64_le(buf, at + 8)?,
                configuration_epoch: read_u64_le(buf, at + 16)?,
                node: check_node_id(read_u8(buf, at + 24)?, at + 24)?,
                start_offset: read_u64_le(buf, at + 25)?,
                metadata_op: read_u64_le(buf, at + 33)?,
            },
        };
        if let Self::MigrationSealed {
            start_offset,
            end_offset,
            ..
        } = report
            && start_offset > end_offset
        {
            return Err(WireError::Validation(
                "inverted migration seal range".into(),
            ));
        }
        let end = KIND_SIZE + report.step_size();
        if buf.len() != end {
            return Err(WireError::Validation(Cow::Owned(format!(
                "{} bytes after a cluster transition report",
                buf.len().saturating_sub(end)
            ))));
        }
        Ok((report, end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[expect(
        clippy::too_many_lines,
        reason = "fixture array listing every non-activation report variant"
    )]
    fn reports() -> [ReportClusterTransitionRequest; 24] {
        [
            ReportClusterTransitionRequest::BindStaticDisk {
                slot: 2,
                incarnation: 0x77,
            },
            ReportClusterTransitionRequest::CutCommitted {
                operation_id: 40,
                namespace: 0x0102,
                partition_incarnation: 7,
                source_epoch: 0,
                cut_op: 90,
                cut_checksum: u128::MAX - 1,
                cut_view: 5,
            },
            ReportClusterTransitionRequest::Confirmed {
                operation_id: 40,
                namespace: 0x0102,
                partition_incarnation: 7,
                target_epoch: 1,
                confirm_op: 91,
                acked_nodes: 0b1011,
            },
            ReportClusterTransitionRequest::Released {
                operation_id: 40,
                node: 31,
                incarnation: 0x88,
            },
            ReportClusterTransitionRequest::MetadataStaged {
                operation_id: 41,
                node: 7,
                incarnation: 0x99,
            },
            ReportClusterTransitionRequest::MetadataCut {
                operation_id: 41,
                source_epoch: 0,
                target_digest: 0x0102_0304,
                cut_view: 6,
            },
            ReportClusterTransitionRequest::MetadataConfirmed {
                operation_id: 41,
                target_epoch: 1,
                cut_op: 92,
            },
            ReportClusterTransitionRequest::AdvancePlacement {
                operation_id: 41,
                expected_revision: 45,
                step: WirePlacementStep::Settle,
            },
            ReportClusterTransitionRequest::AdvancePlacement {
                operation_id: 41,
                expected_revision: 45,
                step: WirePlacementStep::Move {
                    namespace: 0x0102,
                    partition_incarnation: 7,
                    from: 2,
                    to: 3,
                    primary: 0,
                },
            },
            ReportClusterTransitionRequest::Staged {
                operation_id: 40,
                namespace: 0x0102,
                partition_incarnation: 7,
                source_epoch: 0,
                staged_nodes: 0b1000,
            },
            ReportClusterTransitionRequest::StoreDuty {
                node: 3,
                duty: WireStoreDuty::ObjectsSettled { successor: Some(1) },
            },
            ReportClusterTransitionRequest::StoreDuty {
                node: 1,
                duty: WireStoreDuty::TransferClaim,
            },
            ReportClusterTransitionRequest::StoreDuty {
                node: 0,
                duty: WireStoreDuty::NamespaceSwept { replica: 3 },
            },
            ReportClusterTransitionRequest::AdvancePlacement {
                operation_id: 12,
                expected_revision: 13,
                step: WirePlacementStep::WaiveLeavingNode {
                    move_id: 44,
                    node: 2,
                },
            },
            ReportClusterTransitionRequest::BoundSourceReleased {
                operation_id: 40,
                node: 31,
                incarnation: 0x88,
            },
            ReportClusterTransitionRequest::StoreDuty {
                node: 2,
                duty: WireStoreDuty::FencedOwnerReleased {
                    successor: Some(0),
                    incarnation: u128::MAX - 1,
                },
            },
            ReportClusterTransitionRequest::AdvancePlacement {
                operation_id: 12,
                expected_revision: 13,
                step: WirePlacementStep::WaiveMoveWait {
                    move_id: 44,
                    node: 2,
                },
            },
            ReportClusterTransitionRequest::AdvancePlacement {
                operation_id: 12,
                expected_revision: 13,
                step: WirePlacementStep::ReplaceWaivedTarget {
                    move_id: 44,
                    from: 2,
                    to: 4,
                    primary: 0,
                },
            },
            ReportClusterTransitionRequest::AdvancePlacement {
                operation_id: 12,
                expected_revision: 13,
                step: WirePlacementStep::CancelStagedMove {
                    move_id: 45,
                    node: 4,
                },
            },
            ReportClusterTransitionRequest::StoreDuty {
                node: 1,
                duty: WireStoreDuty::ReplaceClaimSuccessor,
            },
            ReportClusterTransitionRequest::AbandonedDonorsReleased { operation_id: 42 },
            ReportClusterTransitionRequest::MetadataTransitionPruned { operation_id: 43 },
            ReportClusterTransitionRequest::ReleasedDiskRecorded {
                node: 31,
                incarnation: 0x89,
            },
            ReportClusterTransitionRequest::StoreReleaseDropped {
                node: 30,
                incarnation: 0x8a,
            },
        ]
    }

    fn activation_reports() -> [ReportClusterTransitionRequest; 4] {
        [
            ReportClusterTransitionRequest::AuthorizeActivation {
                generation: 0x0102,
                inventory_digest: [0xab; 32],
            },
            ReportClusterTransitionRequest::OrderMetadataActivationBarrier { generation: 0x0102 },
            ReportClusterTransitionRequest::ActivationCrossed {
                generation: 0x0102,
                namespace: 0x0304,
                incarnation: 6,
                configuration_epoch: 7,
                node: 31,
                disk: u128::MAX - 1,
                barrier_op: 8,
                barrier_checksum: u128::MAX - 2,
            },
            ReportClusterTransitionRequest::FinishActivation { generation: 0x0102 },
        ]
    }

    fn migration_reports() -> [ReportClusterTransitionRequest; 4] {
        [
            ReportClusterTransitionRequest::MigrationProducerState {
                operation_id: 0x0102,
                namespace: 0x0304,
                incarnation: 6,
                configuration_epoch: 7,
                node: 31,
                disk: u128::MAX - 1,
            },
            ReportClusterTransitionRequest::MigrationSealed {
                operation_id: 0x0102,
                namespace: 0x0304,
                incarnation: 6,
                configuration_epoch: 7,
                node: 31,
                disk: u128::MAX - 1,
                seal_op: 8,
                seal_checksum: u128::MAX - 2,
                start_offset: 3,
                end_offset: 9,
            },
            ReportClusterTransitionRequest::MigrationUnsealed {
                operation_id: 0x0102,
                namespace: 0x0304,
                incarnation: 6,
                configuration_epoch: 7,
                node: 2,
                unseal_op: 10,
            },
            ReportClusterTransitionRequest::RetentionStart {
                namespace: 0x0304,
                incarnation: 6,
                configuration_epoch: 7,
                node: 2,
                start_offset: 20,
                metadata_op: 11,
            },
        ]
    }

    #[test]
    fn given_migration_reports_when_encoding_should_pin_the_seal_identity() {
        let [producer, sealed, unsealed, retention_start] = migration_reports();
        let mut blocked = producer.to_bytes().to_vec();
        assert_eq!(blocked.len(), 50);
        assert_eq!(blocked[0], 32);
        assert!(ReportClusterTransitionRequest::is_encoded_size(
            blocked.len()
        ));
        assert_eq!(&blocked[1..], &sealed.to_bytes()[1..50]);
        blocked[33] = 32;
        assert!(ReportClusterTransitionRequest::decode_from(&blocked).is_err());
        let mut seal = sealed.to_bytes().to_vec();
        assert_eq!(seal.len(), 90);
        assert_eq!(seal[0], 30);
        assert_eq!(&seal[1..9], &[2, 1, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&seal[9..17], &[4, 3, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&seal[17..25], &6u64.to_le_bytes());
        assert_eq!(&seal[25..33], &7u64.to_le_bytes());
        assert_eq!(seal[33], 31);
        assert_eq!(&seal[34..50], &(u128::MAX - 1).to_le_bytes());
        assert_eq!(&seal[50..58], &8u64.to_le_bytes());
        assert_eq!(&seal[58..74], &(u128::MAX - 2).to_le_bytes());
        assert_eq!(&seal[74..82], &3u64.to_le_bytes());
        assert_eq!(&seal[82..90], &9u64.to_le_bytes());
        let mut inverted = seal.clone();
        inverted[74..82].copy_from_slice(&10u64.to_le_bytes());
        assert!(ReportClusterTransitionRequest::decode_from(&inverted).is_err());
        assert!(ReportClusterTransitionRequest::is_encoded_size(seal.len()));
        seal[33] = 32;
        assert!(ReportClusterTransitionRequest::decode_from(&seal).is_err());

        let unseal = unsealed.to_bytes();
        let mut expected = vec![31, 2, 1, 0, 0, 0, 0, 0, 0, 4, 3, 0, 0, 0, 0, 0, 0];
        expected.extend_from_slice(&6u64.to_le_bytes());
        expected.extend_from_slice(&7u64.to_le_bytes());
        expected.push(2);
        expected.extend_from_slice(&10u64.to_le_bytes());
        assert_eq!(&unseal[..], &expected[..]);
        assert!(ReportClusterTransitionRequest::is_encoded_size(
            unseal.len()
        ));

        let start = retention_start.to_bytes();
        assert_eq!(start.len(), 42);
        assert_eq!(start[0], 39);
        assert_eq!(&start[1..9], &[4, 3, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&start[9..17], &6u64.to_le_bytes());
        assert_eq!(&start[17..25], &7u64.to_le_bytes());
        assert_eq!(start[25], 2);
        assert_eq!(&start[26..34], &20u64.to_le_bytes());
        assert_eq!(&start[34..42], &11u64.to_le_bytes());
        assert!(ReportClusterTransitionRequest::is_encoded_size(start.len()));
        let mut bad_node = start.to_vec();
        bad_node[25] = 32;
        assert!(ReportClusterTransitionRequest::decode_from(&bad_node).is_err());
    }

    #[test]
    fn given_release_activation_reports_when_encoding_should_pin_the_barrier_identity() {
        let reports = activation_reports();
        let authorization = reports[0].to_bytes();
        let mut expected = vec![25, 2, 1, 0, 0, 0, 0, 0, 0];
        expected.extend_from_slice(&[0xab; 32]);
        assert_eq!(&authorization[..], expected);

        assert_eq!(&reports[1].to_bytes()[..], &[28, 2, 1, 0, 0, 0, 0, 0, 0]);
        let mut crossing = reports[2].to_bytes().to_vec();
        assert_eq!(crossing[0], 26);
        assert_eq!(&crossing[1..9], &[2, 1, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&crossing[9..17], &[4, 3, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&crossing[17..25], &6u64.to_le_bytes());
        assert_eq!(&crossing[25..33], &7u64.to_le_bytes());
        assert_eq!(crossing[33], 31);
        assert_eq!(&crossing[34..50], &(u128::MAX - 1).to_le_bytes());
        assert_eq!(&crossing[50..58], &8u64.to_le_bytes());
        assert_eq!(&crossing[58..74], &(u128::MAX - 2).to_le_bytes());
        crossing[33] = 32;
        assert!(ReportClusterTransitionRequest::decode_from(&crossing).is_err());
        assert_eq!(&reports[3].to_bytes()[..], &[27, 2, 1, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn given_a_move_store_report_when_decoding_should_validate_its_reporter_and_blocker() {
        let report = ReportClusterTransitionRequest::PartitionStoreChecked {
            operation_id: 8,
            expected_revision: 9,
            node: 3,
            blocker: Some(PartitionStoreBlocker::UnverifiedRoot),
        };
        let bytes = report.to_bytes();
        assert!(ReportClusterTransitionRequest::is_encoded_size(bytes.len()));
        assert_eq!(
            ReportClusterTransitionRequest::decode_from(&bytes).unwrap(),
            report
        );
        for (at, invalid) in [(17, 32), (18, 3), (19, 1)] {
            let mut malformed = bytes.to_vec();
            malformed[at] = invalid;
            assert!(ReportClusterTransitionRequest::decode_from(&malformed).is_err());
        }
    }

    #[test]
    fn given_a_store_duty_when_encoding_should_pin_the_bytes() {
        assert_eq!(&reports()[10].to_bytes()[..], &[24, 3, 4, 1]);
        assert_eq!(&reports()[11].to_bytes()[..], &[24, 1, 2, u8::MAX]);
        assert!(ReportClusterTransitionRequest::decode(&[24, 1, 5, u8::MAX]).is_err());
    }

    #[test]
    fn given_a_fenced_owner_release_when_encoding_should_pin_the_owner_disk_and_never_pass_as_relayed()
     {
        let release = reports()[15].to_bytes();
        let mut expected = vec![24, 2, 6, 0];
        expected.extend_from_slice(&(u128::MAX - 1).to_le_bytes());
        assert_eq!(&release[..], &expected[..]);
        assert!(!ReportClusterTransitionRequest::is_encoded_size(
            release.len()
        ));
        let mut successor = release.to_vec();
        successor[3] = 32;
        assert!(ReportClusterTransitionRequest::decode(&successor).is_err());
        let without_disk = [24, 2, 6, 0];
        assert!(ReportClusterTransitionRequest::decode(&without_disk).is_err());
    }

    #[test]
    fn given_a_metadata_transition_step_when_encoding_should_pin_the_bytes() {
        let staged = reports()[4].to_bytes();
        let mut expected = vec![16, 41, 0, 0, 0, 0, 0, 0, 0, 7, 0x99];
        expected.extend_from_slice(&[0; 15]);
        assert_eq!(&staged[..], &expected[..]);

        let cut = reports()[5].to_bytes();
        let mut expected_cut = vec![17, 41, 0, 0, 0, 0, 0, 0, 0];
        expected_cut.extend_from_slice(&[0; 8]);
        expected_cut.extend_from_slice(&[4, 3, 2, 1]);
        expected_cut.extend_from_slice(&[0; 12]);
        expected_cut.extend_from_slice(&[6, 0, 0, 0]);
        assert_eq!(&cut[..], &expected_cut[..]);

        let confirmed = reports()[6].to_bytes();
        let mut expected_confirmed = vec![18, 41, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0];
        expected_confirmed.extend_from_slice(&[92, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&confirmed[..], &expected_confirmed[..]);
    }

    #[test]
    fn given_each_cleanup_step_when_encoding_should_pin_the_bytes() {
        let reports = reports();
        for (report, expected) in [
            (reports[20], [35, 42, 0, 0, 0, 0, 0, 0, 0]),
            (reports[21], [36, 43, 0, 0, 0, 0, 0, 0, 0]),
        ] {
            let bytes = report.to_bytes();
            assert_eq!(bytes.as_ref(), expected);
            assert!(!ReportClusterTransitionRequest::is_encoded_size(
                bytes.len()
            ));
        }

        for (report, kind, node, incarnation_low) in [
            (reports[22], 37u8, 31u8, 0x89u8),
            (reports[23], 38u8, 30u8, 0x8au8),
        ] {
            let bytes = report.to_bytes();
            let mut expected = vec![kind, node, incarnation_low];
            expected.extend_from_slice(&[0; 15]);
            assert_eq!(&bytes[..], &expected[..]);
            assert!(ReportClusterTransitionRequest::is_encoded_size(bytes.len()));
            let mut invalid_node = bytes.to_vec();
            invalid_node[1] = 32;
            assert!(ReportClusterTransitionRequest::decode(&invalid_node).is_err());
        }
    }

    #[test]
    fn given_a_placement_move_when_encoding_should_pin_the_bytes() {
        let bytes = reports()[8].to_bytes();
        let mut expected = vec![8, 41, 0, 0, 0, 0, 0, 0, 0, 45, 0, 0, 0, 0, 0, 0, 0, 1];
        expected.extend_from_slice(&[2, 1, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[2, 3, 0]);
        assert_eq!(&bytes[..], &expected[..]);
        let voters = ReportClusterTransitionRequest::AdvancePlacement {
            operation_id: 41,
            expected_revision: 45,
            step: WirePlacementStep::MetadataVoters { primary: 1 },
        };
        let encoded = voters.to_bytes();
        assert_eq!(&encoded[..], &[&bytes[..17], &[2, 1]].concat()[..]);
        assert_eq!(
            ReportClusterTransitionRequest::decode(&encoded).unwrap(),
            (voters, encoded.len())
        );
        assert!(ReportClusterTransitionRequest::decode(&encoded[..18]).is_err());
        assert!(ReportClusterTransitionRequest::decode(&[&encoded[..18], &[32]].concat()).is_err());
    }

    #[test]
    fn given_a_static_disk_bind_when_encoding_should_pin_the_bytes() {
        let bytes = reports()[0].to_bytes();
        let mut expected = vec![1, 2, 0x77];
        expected.extend_from_slice(&[0; 15]);
        assert_eq!(&bytes[..], &expected[..]);
    }

    #[test]
    fn given_each_report_when_round_tripping_should_keep_it() {
        for report in reports()
            .into_iter()
            .chain(activation_reports())
            .chain(migration_reports())
        {
            let bytes = report.to_bytes();
            assert_eq!(bytes.len(), report.encoded_size());
            assert_eq!(
                ReportClusterTransitionRequest::decode(&bytes).unwrap(),
                (report, bytes.len())
            );
        }
    }

    #[test]
    fn given_a_truncated_or_padded_report_when_decoding_should_refuse() {
        for report in reports()
            .into_iter()
            .chain(activation_reports())
            .chain(migration_reports())
        {
            let mut bytes = report.to_bytes().to_vec();
            for length in 0..bytes.len() {
                assert!(
                    ReportClusterTransitionRequest::decode(&bytes[..length]).is_err(),
                    "{report:?} cut at {length}"
                );
            }
            bytes.push(0);
            assert!(ReportClusterTransitionRequest::decode(&bytes).is_err());
        }
    }

    #[test]
    fn given_an_unknown_kind_or_a_node_of_32_when_decoding_should_refuse() {
        let mut unknown = reports()[0].to_bytes().to_vec();
        unknown[0] = 5;
        assert!(ReportClusterTransitionRequest::decode(&unknown).is_err());
        let mut slot = reports()[0].to_bytes().to_vec();
        slot[1] = 32;
        assert!(ReportClusterTransitionRequest::decode(&slot).is_err());
        let mut node = reports()[3].to_bytes().to_vec();
        node[9] = 32;
        assert!(ReportClusterTransitionRequest::decode(&node).is_err());
        let mut staged = reports()[4].to_bytes().to_vec();
        staged[9] = 32;
        assert!(ReportClusterTransitionRequest::decode(&staged).is_err());
        let mut step = reports()[7].to_bytes().to_vec();
        step[17] = 2;
        assert!(ReportClusterTransitionRequest::decode(&step).is_err());
        for node_at in [34, 35, 36] {
            let mut placed = reports()[8].to_bytes().to_vec();
            placed[node_at] = 32;
            assert!(ReportClusterTransitionRequest::decode(&placed).is_err());
        }
    }
}
