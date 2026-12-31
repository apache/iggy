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

//! Cross-cluster migration: the export a source cluster seals and decides,
//! and the import a destination cluster opens.

use crate::stm::ApplyContext;
use crate::stm::activation::{
    ActivationBinding, ActivationError, ActivationGroupKey, TARGET_RELEASE_LEVEL, static_members,
};
use crate::stm::cluster::{ClusterState, MAX_CLUSTER_OPERATIONS, MoveRecord, StoredConfiguration};
use crate::stm::placement_operation::PlacementRecord;
use crate::stm::result::{ApplyReply, ManageClusterResult, ReportClusterTransitionResult};
use crate::stm::snapshot::SnapshotError;
use crate::stm::stream::StreamsInner;
use iggy_binary_protocol::primitives::cluster::WireMigrationPhase;
use iggy_binary_protocol::requests::cluster::import_catalog::{
    MAX_IMPORT_SLOT_GAP, MAX_IMPORTED_CONSUMER_GROUPS,
};
use iggy_binary_protocol::requests::cluster::{
    MIGRATION_DIGEST_SIZE, ManageClusterResolvedRequest, ReportClusterTransitionRequest,
    WireClusterAction, WireMigrationDecision,
};
use iggy_binary_protocol::responses::cluster::{
    MigrationAttestationResponse, WireMigrationBlocker, WireMigrationBlockerReason,
    WireMigrationDecisionRecord, WireMigrationStatus,
};
use iggy_binary_protocol::{MAX_PARTITIONS_PER_REQUEST, Operation};
use iggy_common::{
    IggyExpiry, IggyTimestamp, MaxTopicSize, MigrationId, MigrationOpening, MigrationSignature,
    StorageIncarnation, StreamEncryption,
};
use serde::{Deserialize, Deserializer, Serialize};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use std::collections::{BTreeMap, BTreeSet};

/// Most migration operations retained. The oldest finished export goes first.
pub const MIGRATION_HISTORY: usize = 8;
/// Most partition groups one export freezes.
pub const MAX_FROZEN_GROUPS: usize = MAX_CLUSTER_OPERATIONS * u32::BITS as usize;
/// Replicas of every partition an export accepts.
pub const MIGRATION_REPLICATION_FACTOR: usize = 3;

/// A digest of a migration manifest, root or evidence.
pub type MigrationDigest = [u8; MIGRATION_DIGEST_SIZE];

const MAX_REPAIR_GROUPS: usize = MAX_FROZEN_GROUPS * MIGRATION_HISTORY;
const NO_DIGEST: MigrationDigest = [0; MIGRATION_DIGEST_SIZE];

/// Identity and revision that distinguish a request from a conflicting retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationRequest {
    /// Identifier retained across retries.
    pub request_id: u128,
    /// Membership revision supplied by the requester.
    pub expected_revision: u64,
}

/// Where an export stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExportPhase {
    /// The catalog is frozen and application traffic continues.
    Capturing,
    /// Application admission is closed and every frozen partition seals.
    Sealing,
    /// Every frozen participant reported its durable seal.
    Sealed,
    /// The destination received authority. The source stays sealed.
    Granted,
    /// The export aborted and every frozen partition unseals.
    Aborting,
    /// Every frozen partition unsealed after the abort.
    Aborted,
}

/// Where an import stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImportPhase {
    /// A signed abort permanently fences this generation.
    Aborted,
    /// State is being installed and applications are refused.
    Closed,
    /// The target root is recorded and applications are still refused.
    Prepared,
    /// Applications are served.
    Opened,
}

/// The durable seal one partition group committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealIdentity {
    /// Partition op of the seal command.
    pub op: u64,
    /// Checksum of the seal prepare.
    pub checksum: u128,
    /// First offset retained by the sealed partition, including committed deletions.
    pub start_offset: u64,
    /// Next offset the partition would have assigned at the seal.
    pub end_offset: u64,
}

/// One frozen partition group and the receipts it reported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenGroup {
    /// Voters and disks whose seal receipts are required.
    pub participants: Vec<ActivationBinding>,
    /// Seal every receipt of the group must match.
    pub seal: Option<SealIdentity>,
    /// Bit mask of node slots with accepted seal receipts.
    pub sealed_slots: u32,
    /// Partition op of the committed unseal after an abort.
    pub unsealed_op: Option<u64>,
    /// Participants whose producer history prevents a durable seal receipt.
    #[serde(default)]
    pub producer_slots: u32,
    /// Participants whose reported seal range conflicted with the established seal.
    #[serde(default)]
    pub range_conflict_slots: u32,
    /// Conflicting `(start_offset, end_offset)` reported per participant slot.
    #[serde(default)]
    pub range_conflicts: BTreeMap<u8, (u64, u64)>,
    /// Bit mask of participant node slots that reported a durable unseal.
    #[serde(default)]
    pub unsealed_slots: u32,
}

impl FrozenGroup {
    /// Bit mask of all participants of this frozen group.
    #[must_use]
    pub fn participant_mask(&self) -> u32 {
        self.participants
            .iter()
            .filter_map(|member| slot_bit(member.slot))
            .fold(0u32, |mask, bit| mask | bit)
    }

    /// Bit mask of participants that have not yet reported a durable unseal.
    #[must_use]
    pub fn pending_unseal_slots(&self) -> u32 {
        self.participant_mask() & !self.unsealed_slots
    }

    /// Whether every participant reported the same durable seal.
    #[must_use]
    pub fn all_sealed(&self) -> bool {
        self.seal.is_some()
            && self
                .participants
                .iter()
                .all(|member| slot_bit(member.slot).is_some_and(|bit| self.sealed_slots & bit != 0))
    }

    pub(crate) fn record_receipt(&mut self, receipt: SealReceipt) -> Result<bool, MigrationError> {
        let bit = self
            .participants
            .iter()
            .find(|member| (member.slot, member.disk) == (receipt.slot, receipt.disk))
            .and_then(|member| slot_bit(member.slot))
            .ok_or(MigrationError::ReceiptMismatch)?;
        if receipt.seal.op == 0
            || receipt.seal.checksum == 0
            || receipt.seal.start_offset > receipt.seal.end_offset
        {
            return Err(MigrationError::ReceiptMismatch);
        }
        if let Some(existing) = self.seal
            && existing != receipt.seal
        {
            if existing.op == receipt.seal.op
                && existing.checksum == receipt.seal.checksum
                && self.sealed_slots & bit == 0
            {
                self.range_conflict_slots |= bit;
                let _previous = self.range_conflicts.insert(
                    receipt.slot,
                    (receipt.seal.start_offset, receipt.seal.end_offset),
                );
            }
            return Err(MigrationError::ReceiptMismatch);
        }
        if self.sealed_slots & bit != 0 {
            return Ok(false);
        }
        self.seal = Some(receipt.seal);
        self.producer_slots &= !bit;
        self.range_conflict_slots &= !bit;
        let _removed = self.range_conflicts.remove(&receipt.slot);
        self.sealed_slots |= bit;
        Ok(true)
    }

    fn is_valid(&self) -> bool {
        let mut members = 0;
        let mut disks = BTreeSet::new();
        self.participants.len() == MIGRATION_REPLICATION_FACTOR
            && self.participants.iter().all(|member| {
                let Some(bit) = slot_bit(member.slot) else {
                    return false;
                };
                let fresh =
                    members & bit == 0 && member.disk.is_bound() && disks.insert(member.disk);
                members |= bit;
                fresh
            })
            && self.sealed_slots & !members == 0
            && self.unsealed_slots & !members == 0
            && (self.unsealed_op.is_some() || self.unsealed_slots == 0)
            && self.producer_slots & (!members | self.sealed_slots) == 0
            && self.range_conflict_slots & (!members | self.sealed_slots) == 0
            && self.range_conflicts.iter().all(|(slot, &(start, end))| {
                start <= end
                    && slot_bit(*slot).is_some_and(|bit| self.range_conflict_slots & bit != 0)
            })
            && self.seal.map_or(
                self.sealed_slots == 0 && self.range_conflict_slots == 0,
                |seal| {
                    seal.op != 0
                        && seal.checksum != 0
                        && seal.start_offset <= seal.end_offset
                        && self.sealed_slots != 0
                },
            )
            && self.unsealed_op.is_none_or(|op| op != 0)
    }
}

/// The decision an export committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationDecision {
    /// Authority moves to the destination.
    Grant {
        /// Digest of the archived pre-grant evidence.
        evidence: MigrationDigest,
        /// Final manifest the grant binds.
        final_manifest: MigrationDigest,
        /// Root the destination recomputed.
        target_root: MigrationDigest,
    },
    /// Authority stays with the source, which unseals.
    Abort,
}

/// A committed decision with the prepare that carried it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionRecord {
    /// Request that decided.
    pub request: MigrationRequest,
    /// Grant or abort.
    pub decision: MigrationDecision,
    /// Metadata op of the decision.
    pub op: u64,
    /// Checksum of the decision prepare.
    pub checksum: u128,
}

/// What an export froze and recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportRecord {
    /// Where the export stands.
    pub phase: ExportPhase,
    /// Namespace revision of the frozen catalog.
    pub catalog_revision: u64,
    /// Metadata voters and their disks when the export began.
    pub metadata: FrozenMetadata,
    /// Frozen partition groups in namespace order.
    pub groups: BTreeMap<ActivationGroupKey, FrozenGroup>,
    /// Fully sealed groups, rebuilt from their receipts on restore.
    #[serde(skip)]
    pub sealed_groups: usize,
    /// Groups that reported an unseal after the abort.
    #[serde(skip)]
    pub unsealed_groups: usize,
    /// Groups whose participants all acknowledged the unseal, rebuilt on restore.
    #[serde(skip)]
    pub unseal_acked_groups: usize,
    /// Request that sealed the export.
    pub seal_request: Option<MigrationRequest>,
    /// Digest of the sealed groups, recorded with the last seal receipt.
    pub final_manifest: Option<MigrationDigest>,
    /// The one decision of the export.
    pub decision: Option<DecisionRecord>,
    #[serde(default)]
    /// Original deadline for the write pause, in Unix microseconds.
    pub deadline_us: Option<u64>,
    /// Preparation verification key frozen by the source at capture.
    #[serde(default)]
    pub verifier: Option<MigrationDigest>,
    /// Signed preparation that authorized the grant.
    #[serde(default)]
    pub proof: Option<MigrationSignature>,
}

impl ExportRecord {
    fn restore<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut export = Self::deserialize(deserializer)?;
        for group in export.groups.values() {
            export.sealed_groups += usize::from(group.all_sealed());
            export.unsealed_groups += usize::from(group.unsealed_op.is_some());
            export.unseal_acked_groups += usize::from(group.pending_unseal_slots() == 0);
        }
        Ok(export)
    }
}

/// The metadata voters an export froze.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenMetadata {
    /// Configuration epoch of the metadata group.
    pub configuration_epoch: u64,
    /// Voters and their disks.
    pub voters: Vec<ActivationBinding>,
}

/// What an import recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportRecord {
    /// Where the import stands.
    pub phase: ImportPhase,
    /// Digest of the transfer manifest.
    pub manifest: MigrationDigest,
    /// Public key bound to this transfer at import creation.
    pub verification_key: MigrationDigest,
    /// Request that prepared the import, with the target root it recorded.
    pub prepared: Option<(MigrationRequest, MigrationDigest)>,
    /// Request that opened the import, with the grant evidence it named.
    pub opened: Option<(MigrationRequest, MigrationDigest, MigrationSignature)>,
    /// Imported partition groups the preparation froze, each with the fence
    /// of import writes its participants reported.
    #[serde(default)]
    pub groups: BTreeMap<ActivationGroupKey, FrozenGroup>,
    /// The signed abort that prevents opening after a source recovery.
    #[serde(default)]
    pub aborted: Option<(MigrationRequest, MigrationSignature)>,
}

/// The side of a migration this cluster plays.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationRole {
    /// This cluster is the source.
    Export(#[serde(deserialize_with = "ExportRecord::restore")] ExportRecord),
    /// This cluster is the destination.
    Import(ImportRecord),
}

/// One replicated migration export or import.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationOperation {
    /// Metadata op that began the operation, its id.
    pub operation_id: u64,
    /// Identity of the migration.
    pub migration_id: u128,
    /// Attempt of the migration.
    pub generation: u64,
    /// Destination of an export or source of an import.
    pub peer_cluster: u128,
    /// Request that began the operation.
    pub request: MigrationRequest,
    /// Node named in replies, the first metadata voter.
    pub subject_node: u8,
    /// Prepare time of the beginning, in microseconds.
    pub created_at_us: u64,
    /// Most recent metadata op that changed the record.
    pub updated_op: u64,
    /// Export or import record.
    pub role: MigrationRole,
}

/// Locally applied unseal on one partition copy hosted by a shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalUnseal {
    /// Packed partition namespace.
    pub namespace: u64,
    /// Creation revision of the local copy.
    pub incarnation: u64,
    /// Latest export operation id unsealed by this copy.
    pub operation_id: u64,
    /// Partition op of that committed unseal.
    pub op: u64,
}

/// Evidence one participant reports for its durable seal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealReceipt {
    /// Group that sealed.
    pub group: ActivationGroupKey,
    /// Slot of the reporting participant.
    pub slot: u8,
    /// Disk of the reporting participant.
    pub disk: StorageIncarnation,
    /// The seal the participant persisted.
    pub seal: SealIdentity,
}

/// What a node binds into an attestation besides the decision it applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttestingNode {
    /// Slot of the node.
    pub slot: u8,
    /// Disk bound to the slot.
    pub disk: StorageIncarnation,
    /// Boot identity of the process.
    pub boot: u128,
    /// Metadata configuration epoch the node runs under.
    pub configuration_epoch: u64,
}

/// How the migration gate treats an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationClass {
    /// Control, session and consensus operations a migration never refuses.
    Control,
    /// Catalog, topology, policy, credential and truncation changes, refused
    /// from the start of an export.
    Catalog,
    /// Application traffic, refused once an export seals.
    Traffic,
}

/// Reason a migration request or report cannot apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationError {
    /// No activation was published at the release level a migration needs.
    ActivationRequired,
    /// Another migration, activation or membership operation is still active.
    OperationActive,
    /// The identified lifecycle operation must finish first.
    Lifecycle(u64),
    /// The metadata group has fewer than three voters.
    MetadataGroupTooSmall,
    /// A partition does not have three replicas.
    ReplicationFactor,
    /// The named slot lacks a bound disk.
    MissingDisk(u8),
    /// The catalog holds a stream or topic the first transfer profile refuses.
    UnsupportedProfile,
    /// The import needs an empty cluster that never migrated.
    NotEmpty,
    /// The frozen inventory would exceed its bound.
    HistoryFull,
    /// The identity, generation or digests are malformed or below the floor.
    InvalidRequest,
    /// The generation is at or below the floor of a finished attempt.
    StaleGeneration,
    /// The named operation has no retained record.
    OperationNotFound,
    /// The transition is not legal in the current phase.
    OutOfOrder,
    /// The decision already committed differently.
    Decided,
    /// The opening signature did not bind the evidence to this prepared import.
    InvalidSignature,
    /// The reported participant, seal or digest differs from the record.
    ReceiptMismatch,
}

/// Authorization rule for granting a migration export.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GrantAuthorization {
    /// Legacy `DecideMigration` replay: allow an unsigned grant only when the
    /// export itself was captured without a verifier.
    LegacyOrSigned,
    /// `DecideSignedMigration`: always require a verified preparation signature.
    SignedOnly,
}

/// Transfer profile rule for beginning a migration export.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExportProfile {
    /// Legacy `BeginMigration` replay: freeze a topic with a finite message
    /// expiry or size limit, as the build that committed it did.
    Legacy,
    /// `BeginUntrimmedMigration`: also refuse a topic that retention can trim.
    Untrimmed,
}

/// Evicted aborted export group awaiting unseal confirmation from remaining participants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictedAbortedGroup {
    /// Whether the export had entered `Sealing` before aborting.
    pub sealed: bool,
    /// Bit mask of participants that have not yet reported a durable unseal.
    pub pending_unseal_slots: u32,
}

/// Bounded history of migrations, the active one and the generation floor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationState {
    #[serde(skip)]
    pub(crate) local_cluster: Option<u128>,
    operations: BTreeMap<u64, MigrationOperation>,
    active: Option<u64>,
    completed_or_aborted_generation_floor: u64,
    /// Evicted aborts authorize unseal repair until every replica unseals or the
    /// partition is deleted. Only a group that entered sealing can repair a seal.
    /// Keyed by `(group, operation_id)` so per-partition range lookups avoid
    /// scanning unrelated groups.
    #[serde(default)]
    evicted_aborted_groups: BTreeMap<(ActivationGroupKey, u64), EvictedAbortedGroup>,
}

impl MigrationState {
    /// An expired, undecided export for the metadata primary to resolve.
    #[must_use]
    pub fn expired_export(&self, now_us: u64) -> Option<ReportClusterTransitionRequest> {
        let operation = self.active()?;
        let export = operation.export()?;
        let deadline_us = export.deadline_us?;
        (now_us >= deadline_us
            && matches!(export.phase, ExportPhase::Sealed | ExportPhase::Sealing))
        .then_some(ReportClusterTransitionRequest::MigrationExpired {
            operation_id: operation.operation_id,
            generation: operation.generation,
            deadline_us,
        })
    }

    /// Whether the active supervisor can preserve producer windows across handover.
    #[must_use]
    pub fn transfers_producers(&self) -> bool {
        self.active()
            .and_then(MigrationOperation::export)
            .is_some_and(|export| export.verifier.is_some())
    }

    /// Whether nothing was ever recorded.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.operations.is_empty()
            && self.active.is_none()
            && self.completed_or_aborted_generation_floor == 0
            && self.evicted_aborted_groups.is_empty()
    }

    /// The operation that holds the gate: an export not yet aborted or an
    /// import not yet opened.
    #[must_use]
    pub fn active(&self) -> Option<&MigrationOperation> {
        self.active.and_then(|id| self.operations.get(&id))
    }

    /// Retained operation by id.
    #[must_use]
    pub fn operation(&self, operation_id: u64) -> Option<&MigrationOperation> {
        self.operations.get(&operation_id)
    }

    /// Retained operations in id order.
    pub fn operations(&self) -> impl Iterator<Item = &MigrationOperation> {
        self.operations.values()
    }

    /// Highest generation that finished by grant, abort or opening.
    #[must_use]
    pub const fn generation_floor(&self) -> u64 {
        self.completed_or_aborted_generation_floor
    }

    /// Operation a request began or advanced.
    #[must_use]
    pub fn operation_of_request(&self, request_id: u128) -> Option<&MigrationOperation> {
        self.operations
            .values()
            .find(|operation| operation.request_ids().any(|id| id == request_id))
    }

    /// The gate the active operation sets.
    #[must_use]
    pub fn gate(&self) -> MigrationGate {
        match self.active().map(|operation| &operation.role) {
            None => MigrationGate::Open,
            Some(MigrationRole::Export(export)) => match export.phase {
                ExportPhase::Capturing => MigrationGate::CatalogFrozen,
                ExportPhase::Aborting if export.seal_request.is_none() => {
                    MigrationGate::CatalogFrozen
                }
                ExportPhase::Sealing
                | ExportPhase::Sealed
                | ExportPhase::Granted
                | ExportPhase::Aborting => MigrationGate::Sealed,
                ExportPhase::Aborted => MigrationGate::Open,
            },
            Some(MigrationRole::Import(import)) => match import.phase {
                ImportPhase::Aborted | ImportPhase::Closed | ImportPhase::Prepared => {
                    MigrationGate::ImportClosed
                }
                ImportPhase::Opened => MigrationGate::Open,
            },
        }
    }

    pub(crate) fn granted(&self) -> bool {
        self.active().is_some_and(MigrationOperation::is_granted)
    }

    /// Whether the gate refuses `operation`.
    #[must_use]
    pub fn refuses(&self, operation: Operation) -> bool {
        self.gate().refuses(migration_class(operation))
    }

    /// The status clients receive for traffic this migration refuses.
    #[must_use]
    pub fn refusal(&self) -> iggy_common::IggyError {
        match self.active().map(|operation| &operation.role) {
            Some(MigrationRole::Export(export)) if export.phase == ExportPhase::Granted => {
                iggy_common::IggyError::ClusterMigrated
            }
            Some(MigrationRole::Import(_)) => iggy_common::IggyError::ClusterImportClosed,
            Some(MigrationRole::Export(_)) | None => iggy_common::IggyError::ClusterOperationActive,
        }
    }

    /// The keyed attestation of the export decision this replica applied,
    /// bound to `node` and the verifier's `challenge`.
    ///
    /// # Errors
    /// `OperationNotFound` for an unknown export, `OutOfOrder` while its
    /// decision is not applied here.
    pub fn attest(
        &self,
        operation_id: u64,
        node: AttestingNode,
        challenge: MigrationDigest,
        key: &[u8; 32],
    ) -> Result<MigrationAttestationResponse, MigrationError> {
        let operation = self
            .operation(operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        let export = operation
            .export()
            .ok_or(MigrationError::OperationNotFound)?;
        let (Some(decision), Some(decision_digest)) =
            (export.decision, operation.decision_digest())
        else {
            return Err(MigrationError::OutOfOrder);
        };
        let mut response = MigrationAttestationResponse {
            operation_id,
            slot: node.slot,
            disk: node.disk.into(),
            boot: node.boot,
            decision_op: decision.op,
            decision_checksum: decision.checksum,
            configuration_epoch: node.configuration_epoch,
            decision_digest,
            challenge,
            mac: NO_DIGEST,
        };
        response.mac = *blake3::keyed_hash(key, &response.signed_bytes()).as_bytes();
        Ok(response)
    }

    /// Whether an export is active, so producer batches are refused.
    #[must_use]
    pub fn exporting(&self) -> bool {
        matches!(
            self.active().map(|operation| &operation.role),
            Some(MigrationRole::Export(_))
        )
    }

    /// Whether export `operation_id` froze `group` and asked it to seal.
    #[must_use]
    pub fn issued_seal(&self, operation_id: u64, group: ActivationGroupKey) -> bool {
        self.freezing(operation_id, group)
            .is_some_and(|export| export.seal_request.is_some())
            || self
                .evicted_aborted_groups
                .get(&(group, operation_id))
                .is_some_and(|entry| entry.sealed)
    }

    /// Whether export `operation_id` froze `group` and aborted, so it unseals.
    #[must_use]
    pub fn issued_unseal(&self, operation_id: u64, group: ActivationGroupKey) -> bool {
        self.freezing(operation_id, group).is_some_and(|export| {
            matches!(export.phase, ExportPhase::Aborting | ExportPhase::Aborted)
        }) || self
            .evicted_aborted_groups
            .contains_key(&(group, operation_id))
    }

    /// Whether any retained `Aborted` export or evicted aborted group still
    /// waits for a participant unseal acknowledgement.
    #[must_use]
    pub fn has_pending_unseal_acks(&self) -> bool {
        !self.evicted_aborted_groups.is_empty()
            || self.operations.values().any(|operation| {
                operation.export().is_some_and(|export| {
                    export.phase == ExportPhase::Aborted
                        && export.unseal_acked_groups < export.groups.len()
                })
            })
    }

    /// Aborted export groups matching `local` copies whose unseal `node` has
    /// not yet acknowledged to metadata, capped at `limit`. A frozen
    /// participant is matched by its replica slot, so a node that swapped disks
    /// after the abort still owns the unseal its slot froze, as a replacement
    /// disk cannot inherit the frozen disk's identity.
    #[must_use]
    pub fn pending_unseal_acks_for(
        &self,
        node: u8,
        local: &[LocalUnseal],
        limit: usize,
    ) -> Vec<(u64, ActivationGroupKey, u64)> {
        let Some(bit) = slot_bit(node) else {
            return Vec::new();
        };
        if limit == 0 || local.is_empty() || !self.has_pending_unseal_acks() {
            return Vec::new();
        }
        let mut pending = Vec::new();
        for (&operation_id, operation) in &self.operations {
            let Some(export) = operation.export() else {
                continue;
            };
            if export.phase != ExportPhase::Aborted
                || export.unseal_acked_groups >= export.groups.len()
            {
                continue;
            }
            for entry in local {
                if entry.operation_id < operation_id {
                    continue;
                }
                let first = ActivationGroupKey {
                    namespace: entry.namespace,
                    incarnation: entry.incarnation,
                    configuration_epoch: 0,
                };
                for (&key, group) in export.groups.range(first..) {
                    if key.namespace != entry.namespace || key.incarnation != entry.incarnation {
                        break;
                    }
                    if group.unsealed_slots & bit == 0
                        && group.participants.iter().any(|member| member.slot == node)
                    {
                        pending.push((operation_id, key, entry.op));
                        if pending.len() >= limit {
                            return pending;
                        }
                    }
                }
            }
        }
        if !self.evicted_aborted_groups.is_empty() {
            for entry in local {
                let first = (
                    ActivationGroupKey {
                        namespace: entry.namespace,
                        incarnation: entry.incarnation,
                        configuration_epoch: 0,
                    },
                    0,
                );
                for (&(key, operation_id), evicted) in self.evicted_aborted_groups.range(first..) {
                    if key.namespace != entry.namespace || key.incarnation != entry.incarnation {
                        break;
                    }
                    if evicted.pending_unseal_slots & bit != 0 && entry.operation_id >= operation_id
                    {
                        pending.push((operation_id, key, entry.op));
                        if pending.len() >= limit {
                            return pending;
                        }
                    }
                }
            }
        }
        pending
    }

    /// Clear `node`'s pending unseal bit for `(namespace, incarnation)` once
    /// that node released its copy during a partition move.
    pub(crate) fn release_partition_copy(&mut self, namespace: u64, incarnation: u64, node: u8) {
        let Some(bit) = slot_bit(node) else {
            return;
        };
        let first = ActivationGroupKey {
            namespace,
            incarnation,
            configuration_epoch: 0,
        };
        let mut cleared = Vec::new();
        for (&entry_key, entry) in self.evicted_aborted_groups.range_mut((first, 0)..) {
            if entry_key.0.namespace != namespace || entry_key.0.incarnation != incarnation {
                break;
            }
            entry.pending_unseal_slots &= !bit;
            if entry.pending_unseal_slots == 0 {
                cleared.push(entry_key);
            }
        }
        for entry_key in cleared {
            let _removed = self.evicted_aborted_groups.remove(&entry_key);
        }
        for operation in self.operations.values_mut() {
            let MigrationRole::Export(export) = &mut operation.role else {
                continue;
            };
            if export.phase != ExportPhase::Aborted {
                continue;
            }
            for (&key, group) in export.groups.range_mut(first..) {
                if key.namespace != namespace || key.incarnation != incarnation {
                    break;
                }
                if group.participants.iter().any(|member| member.slot == node) {
                    let was_pending = group.pending_unseal_slots() != 0;
                    group.unsealed_slots |= bit;
                    if was_pending && group.pending_unseal_slots() == 0 {
                        export.unseal_acked_groups += 1;
                    }
                }
            }
        }
    }

    /// Remove repair entries for a deleted partition incarnation so evicted
    /// aborts do not accumulate forever once the partition is gone.
    pub(crate) fn retire_partition(&mut self, namespace: u64, incarnation: u64) {
        let first = ActivationGroupKey {
            namespace,
            incarnation,
            configuration_epoch: 0,
        };
        let retired: Vec<_> = self
            .evicted_aborted_groups
            .range((first, 0)..)
            .take_while(|&(&(key, _), _)| {
                key.namespace == namespace && key.incarnation == incarnation
            })
            .map(|(&entry_key, _)| entry_key)
            .collect();
        for entry_key in retired {
            let _removed = self.evicted_aborted_groups.remove(&entry_key);
        }
        for operation in self.operations.values_mut() {
            let MigrationRole::Export(export) = &mut operation.role else {
                continue;
            };
            if export.phase != ExportPhase::Aborted {
                continue;
            }
            for (&key, group) in export.groups.range_mut(first..) {
                if key.namespace != namespace || key.incarnation != incarnation {
                    break;
                }
                let was_pending = group.pending_unseal_slots() != 0;
                group.unsealed_slots = group.participant_mask();
                if was_pending && group.pending_unseal_slots() == 0 {
                    export.unseal_acked_groups += 1;
                }
            }
        }
    }

    fn freezing(&self, operation_id: u64, group: ActivationGroupKey) -> Option<&ExportRecord> {
        self.operation(operation_id)?
            .export()
            .filter(|export| export.groups.contains_key(&group))
    }

    /// Hold `operation` as the active migration, for tests of other crates.
    #[cfg(feature = "simulator")]
    pub fn seed_active(&mut self, operation: MigrationOperation) {
        let operation_id = operation.operation_id;
        let _previous = self.operations.insert(operation_id, operation);
        self.active = Some(operation_id);
    }

    fn retained_export_groups(&self) -> usize {
        self.operations
            .values()
            .filter_map(MigrationOperation::export)
            .map(|export| export.groups.len())
            .sum()
    }

    fn insert(&mut self, operation: MigrationOperation) -> Result<u64, MigrationError> {
        let added = operation.export().map_or(0, |export| export.groups.len());
        if self
            .evicted_aborted_groups
            .len()
            .saturating_add(self.retained_export_groups())
            .saturating_add(added)
            > MAX_REPAIR_GROUPS
        {
            return Err(MigrationError::HistoryFull);
        }
        let remaining = MAX_FROZEN_GROUPS
            .checked_sub(added)
            .ok_or(MigrationError::HistoryFull)?;
        while self.operations.len() >= MIGRATION_HISTORY
            || self.retained_export_groups() > remaining
        {
            let finished = self
                .operations
                .iter()
                // The sole import identifies which topics retain their linked batches.
                .find(|(_, old)| old.is_finished() && old.export().is_some())
                .map(|(&id, _)| id)
                .ok_or(MigrationError::HistoryFull)?;
            let dropped = self.operations.remove(&finished);
            if let Some(dropped) = dropped
                && let Some(export) = dropped.export()
                && export.phase == ExportPhase::Aborted
            {
                for (&group, frozen) in &export.groups {
                    let pending_unseal_slots = frozen.pending_unseal_slots();
                    if pending_unseal_slots != 0 {
                        let _previous = self.evicted_aborted_groups.insert(
                            (group, finished),
                            EvictedAbortedGroup {
                                sealed: export.seal_request.is_some(),
                                pending_unseal_slots,
                            },
                        );
                    }
                }
            }
        }
        let operation_id = operation.operation_id;
        let _previous = self.operations.insert(operation_id, operation);
        self.active = Some(operation_id);
        Ok(operation_id)
    }

    fn finish(&mut self, operation_id: u64, generation: u64, keeps_gate: bool) {
        self.completed_or_aborted_generation_floor =
            self.completed_or_aborted_generation_floor.max(generation);
        if !keeps_gate && self.active == Some(operation_id) {
            self.active = None;
        }
    }

    pub(crate) fn seal(
        &mut self,
        operation_id: u64,
        request: MigrationRequest,
        deadline_us: Option<u64>,
        now_us: u64,
        metadata_op: u64,
    ) -> Result<u64, MigrationError> {
        let operation = self
            .operations
            .get_mut(&operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        let MigrationRole::Export(export) = &mut operation.role else {
            return Err(MigrationError::OperationNotFound);
        };
        match export.phase {
            ExportPhase::Capturing => {
                if deadline_us.is_some_and(|deadline| deadline <= now_us) {
                    return Err(MigrationError::InvalidRequest);
                }
                export.deadline_us = deadline_us;
                export.phase = ExportPhase::Sealing;
                export.seal_request = Some(request);
            }
            ExportPhase::Sealing | ExportPhase::Sealed | ExportPhase::Granted => {
                return Err(MigrationError::OutOfOrder);
            }
            ExportPhase::Aborting | ExportPhase::Aborted => return Err(MigrationError::Decided),
        }
        operation.updated_op = metadata_op;
        operation.complete_seal();
        Ok(operation_id)
    }

    pub(crate) fn decide(
        &mut self,
        operation_id: u64,
        proof: Option<MigrationSignature>,
        decision: DecisionRecord,
        authorization: GrantAuthorization,
    ) -> Result<u64, MigrationError> {
        let operation = self
            .operations
            .get_mut(&operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        let authorized =
            operation.verifies_preparation(self.local_cluster, decision.decision, proof);
        let generation = operation.generation;
        let MigrationRole::Export(export) = &mut operation.role else {
            return Err(MigrationError::OperationNotFound);
        };
        if export.decision.is_some() {
            return Err(MigrationError::Decided);
        }
        match (decision.decision, export.phase) {
            (
                MigrationDecision::Grant {
                    evidence,
                    final_manifest,
                    target_root,
                },
                ExportPhase::Sealed,
            ) => {
                if evidence == NO_DIGEST
                    || target_root == NO_DIGEST
                    || export.final_manifest != Some(final_manifest)
                {
                    return Err(MigrationError::ReceiptMismatch);
                }
                let legacy_unsigned = authorization == GrantAuthorization::LegacyOrSigned
                    && export.verifier.is_none()
                    && proof.is_none();
                if !authorized && !legacy_unsigned {
                    return Err(MigrationError::InvalidSignature);
                }
                export.proof = proof;
                export.phase = ExportPhase::Granted;
            }
            (MigrationDecision::Grant { .. }, ExportPhase::Capturing | ExportPhase::Sealing) => {
                return Err(MigrationError::OutOfOrder);
            }
            (
                MigrationDecision::Abort,
                ExportPhase::Capturing | ExportPhase::Sealing | ExportPhase::Sealed,
            ) => {
                if proof.is_some() {
                    return Err(MigrationError::InvalidSignature);
                }
                export.phase = ExportPhase::Aborting;
            }
            (
                MigrationDecision::Grant { .. } | MigrationDecision::Abort,
                ExportPhase::Granted | ExportPhase::Aborting | ExportPhase::Aborted,
            ) => return Err(MigrationError::Decided),
        }
        export.decision = Some(decision);
        operation.updated_op = decision.op;
        let granted = matches!(decision.decision, MigrationDecision::Grant { .. });
        let unsealed = operation.complete_unseal();
        if granted || unsealed {
            self.finish(operation_id, generation, granted);
        }
        Ok(operation_id)
    }

    pub(crate) fn record_seal(
        &mut self,
        operation_id: u64,
        receipt: SealReceipt,
        metadata_op: u64,
    ) -> Result<(), MigrationError> {
        let operation = self
            .operations
            .get_mut(&operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        let export = match &mut operation.role {
            MigrationRole::Export(export) => export,
            MigrationRole::Import(import) => {
                if import.record_fence(receipt)? {
                    operation.updated_op = metadata_op;
                }
                return Ok(());
            }
        };
        if !matches!(export.phase, ExportPhase::Sealing | ExportPhase::Sealed) {
            return Err(MigrationError::OutOfOrder);
        }
        let group = export
            .groups
            .get_mut(&receipt.group)
            .ok_or(MigrationError::ReceiptMismatch)?;
        if !group.record_receipt(receipt)? {
            return Ok(());
        }
        if group.all_sealed() {
            export.sealed_groups += 1;
        }
        operation.updated_op = metadata_op;
        operation.complete_seal();
        Ok(())
    }

    fn record_producer_state(
        &mut self,
        operation_id: u64,
        key: ActivationGroupKey,
        node: u8,
        disk: StorageIncarnation,
        metadata_op: u64,
    ) -> Result<(), MigrationError> {
        let operation = self
            .operations
            .get_mut(&operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        let MigrationRole::Export(export) = &mut operation.role else {
            return Err(MigrationError::OperationNotFound);
        };
        if export.phase != ExportPhase::Sealing {
            return Err(MigrationError::OutOfOrder);
        }
        let group = export
            .groups
            .get_mut(&key)
            .ok_or(MigrationError::ReceiptMismatch)?;
        let bit = group
            .participants
            .iter()
            .find(|member| (member.slot, member.disk) == (node, disk))
            .and_then(|member| slot_bit(member.slot))
            .ok_or(MigrationError::ReceiptMismatch)?;
        if (group.producer_slots | group.sealed_slots) & bit == 0 {
            group.producer_slots |= bit;
            operation.updated_op = metadata_op;
        }
        Ok(())
    }

    pub(crate) fn record_unseal(
        &mut self,
        operation_id: u64,
        group: ActivationGroupKey,
        node: u8,
        unseal_op: u64,
        metadata_op: u64,
    ) -> Result<(), MigrationError> {
        if let Some(operation) = self.operations.get_mut(&operation_id) {
            let generation = operation.generation;
            let MigrationRole::Export(export) = &mut operation.role else {
                return Err(MigrationError::OperationNotFound);
            };
            if !matches!(export.phase, ExportPhase::Aborting | ExportPhase::Aborted) {
                return Err(MigrationError::OutOfOrder);
            }
            let frozen = export
                .groups
                .get_mut(&group)
                .ok_or(MigrationError::ReceiptMismatch)?;
            let bit = frozen
                .participants
                .iter()
                .find(|member| member.slot == node)
                .and_then(|member| slot_bit(member.slot))
                .ok_or(MigrationError::ReceiptMismatch)?;
            if unseal_op == 0 {
                return Err(MigrationError::ReceiptMismatch);
            }
            let was_pending = frozen.pending_unseal_slots() != 0;
            frozen.unsealed_slots |= bit;
            if was_pending && frozen.pending_unseal_slots() == 0 {
                export.unseal_acked_groups += 1;
            }
            if frozen.unsealed_op.is_some() {
                return Ok(());
            }
            frozen.unsealed_op = Some(unseal_op);
            export.unsealed_groups += 1;
            operation.updated_op = metadata_op;
            if operation.complete_unseal() {
                self.finish(operation_id, generation, false);
            }
            return Ok(());
        }
        if let Some(entry) = self.evicted_aborted_groups.get_mut(&(group, operation_id)) {
            if unseal_op == 0 {
                return Err(MigrationError::ReceiptMismatch);
            }
            let bit = slot_bit(node).ok_or(MigrationError::ReceiptMismatch)?;
            entry.pending_unseal_slots &= !bit;
            if entry.pending_unseal_slots == 0 {
                let _removed = self.evicted_aborted_groups.remove(&(group, operation_id));
            }
            return Ok(());
        }
        Err(MigrationError::OperationNotFound)
    }

    pub(crate) fn prepare_import(
        &mut self,
        operation_id: u64,
        request: MigrationRequest,
        target_root: MigrationDigest,
        groups: BTreeMap<ActivationGroupKey, FrozenGroup>,
        metadata_op: u64,
    ) -> Result<u64, MigrationError> {
        let operation = self
            .operations
            .get_mut(&operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        let MigrationRole::Import(import) = &mut operation.role else {
            return Err(MigrationError::OperationNotFound);
        };
        if target_root == NO_DIGEST {
            return Err(MigrationError::InvalidRequest);
        }
        if import.phase != ImportPhase::Closed {
            return Err(MigrationError::OutOfOrder);
        }
        import.phase = ImportPhase::Prepared;
        import.prepared = Some((request, target_root));
        import.groups = groups;
        operation.updated_op = metadata_op;
        Ok(operation_id)
    }

    fn abort_import(
        &mut self,
        operation_id: u64,
        request: MigrationRequest,
        signature: MigrationSignature,
        op: u64,
    ) -> Result<u64, MigrationError> {
        let operation = self
            .operations
            .get_mut(&operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        if !operation.verifies_abort(self.local_cluster, signature) {
            return Err(MigrationError::InvalidSignature);
        }
        let MigrationRole::Import(import) = &mut operation.role else {
            return Err(MigrationError::OperationNotFound);
        };
        if !matches!(import.phase, ImportPhase::Closed | ImportPhase::Prepared) {
            return Err(MigrationError::Decided);
        }
        import.phase = ImportPhase::Aborted;
        import.aborted = Some((request, signature));
        operation.updated_op = op;
        let generation = operation.generation;
        self.finish(operation_id, generation, true);
        Ok(operation_id)
    }

    pub(crate) fn open_import(
        &mut self,
        operation_id: u64,
        request: MigrationRequest,
        evidence: MigrationDigest,
        signature: MigrationSignature,
        metadata_op: u64,
    ) -> Result<u64, MigrationError> {
        let operation = self
            .operations
            .get_mut(&operation_id)
            .ok_or(MigrationError::OperationNotFound)?;
        let generation = operation.generation;
        let MigrationRole::Import(import) = &operation.role else {
            return Err(MigrationError::OperationNotFound);
        };
        if evidence == NO_DIGEST {
            return Err(MigrationError::InvalidRequest);
        }
        if import.phase != ImportPhase::Prepared || !import.fenced() {
            return Err(MigrationError::OutOfOrder);
        }
        if !operation.verifies_opening(self.local_cluster, evidence, signature) {
            return Err(MigrationError::InvalidSignature);
        }
        let MigrationRole::Import(record) = &mut operation.role else {
            return Err(MigrationError::OperationNotFound);
        };
        record.phase = ImportPhase::Opened;
        record.opened = Some((request, evidence, signature));
        operation.updated_op = metadata_op;
        self.finish(operation_id, generation, false);
        Ok(operation_id)
    }

    pub(crate) fn validate(&self, cluster_revision: u64) -> Result<(), SnapshotError> {
        let mut requests = BTreeSet::new();
        let mut active = None;
        let mut floor = 0;
        let valid = self.operations.len() <= MIGRATION_HISTORY
            && self.retained_export_groups() <= MAX_FROZEN_GROUPS
            && self
                .evicted_aborted_groups
                .len()
                .saturating_add(self.retained_export_groups())
                <= MAX_REPAIR_GROUPS
            && self
                .evicted_aborted_groups
                .iter()
                .all(|((key, op), entry)| {
                    *op != 0
                        && *op <= cluster_revision
                        && !self.operations.contains_key(op)
                        && key.namespace != METADATA_GROUP
                        && IggyNamespace::is_packable(key.namespace)
                        && entry.pending_unseal_slots != 0
                })
            && self.operations.iter().all(|(&operation_id, operation)| {
                let consistent = operation_id == operation.operation_id
                    && operation.updated_op <= cluster_revision
                    && operation.is_valid(self.local_cluster)
                    && operation.request_ids().all(|id| requests.insert(id))
                    && (!operation.holds_gate() || active.replace(operation_id).is_none());
                if operation.is_finished()
                    || operation.is_granted()
                    || operation
                        .import()
                        .is_some_and(|import| import.phase == ImportPhase::Aborted)
                {
                    floor = floor.max(operation.generation);
                }
                consistent
            })
            && active == self.active
            && floor <= self.completed_or_aborted_generation_floor
            && self.active().is_none_or(|operation| {
                operation.is_granted()
                    || operation
                        .import()
                        .is_some_and(|import| import.phase == ImportPhase::Aborted)
                    || operation.generation > self.completed_or_aborted_generation_floor
            });
        if !valid {
            return Err(SnapshotError::InvalidState("invalid migration history"));
        }
        Ok(())
    }
}

/// What the gate of the active migration refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationGate {
    /// No migration holds the gate.
    Open,
    /// An export captures: catalog changes are refused.
    CatalogFrozen,
    /// An export sealed, decided or aborts: catalog changes and traffic are refused.
    Sealed,
    /// An import is not open: only the import path changes state.
    ImportClosed,
}

impl MigrationGate {
    /// Whether the gate refuses an operation of `class`.
    #[must_use]
    pub const fn refuses(self, class: MigrationClass) -> bool {
        match (self, class) {
            (_, MigrationClass::Control)
            | (Self::Open, _)
            | (Self::CatalogFrozen, MigrationClass::Traffic) => false,
            (Self::CatalogFrozen | Self::Sealed, MigrationClass::Catalog)
            | (Self::Sealed, MigrationClass::Traffic)
            | (Self::ImportClosed, MigrationClass::Catalog | MigrationClass::Traffic) => true,
        }
    }
}

impl MigrationOperation {
    /// The export record, if this is an export.
    #[must_use]
    pub const fn export(&self) -> Option<&ExportRecord> {
        match &self.role {
            MigrationRole::Export(export) => Some(export),
            MigrationRole::Import(_) => None,
        }
    }

    /// The import record, if this is an import.
    #[must_use]
    pub const fn import(&self) -> Option<&ImportRecord> {
        match &self.role {
            MigrationRole::Import(import) => Some(import),
            MigrationRole::Export(_) => None,
        }
    }

    /// Digest of the export's sealed groups, bound by a grant.
    #[must_use]
    pub fn final_manifest(&self) -> Option<MigrationDigest> {
        let export = self.export()?;
        if export.sealed_groups != export.groups.len() {
            return None;
        }
        let mut hash = blake3::Hasher::new_derive_key("apache.iggy migration final manifest v1");
        let _: &mut blake3::Hasher = hash
            .update(&self.operation_id.to_le_bytes())
            .update(&self.migration_id.to_le_bytes())
            .update(&self.generation.to_le_bytes())
            .update(&self.peer_cluster.to_le_bytes())
            .update(&export.catalog_revision.to_le_bytes())
            .update(&(export.groups.len() as u64).to_le_bytes());
        for (key, group) in &export.groups {
            let seal = group.seal?;
            let _: &mut blake3::Hasher = hash
                .update(&key.namespace.to_le_bytes())
                .update(&key.incarnation.to_le_bytes())
                .update(&key.configuration_epoch.to_le_bytes())
                .update(&seal.op.to_le_bytes())
                .update(&seal.checksum.to_le_bytes())
                .update(&seal.start_offset.to_le_bytes())
                .update(&seal.end_offset.to_le_bytes())
                .update(&(group.participants.len() as u64).to_le_bytes());
            for member in &group.participants {
                let _: &mut blake3::Hasher = hash
                    .update(&[member.slot])
                    .update(&u128::from(member.disk).to_le_bytes());
            }
        }
        Some(*hash.finalize().as_bytes())
    }

    /// Digest of the committed decision, which attestations bind.
    #[must_use]
    pub fn decision_digest(&self) -> Option<MigrationDigest> {
        let decision = self.export()?.decision?;
        let (kind, evidence, final_manifest, target_root) = match decision.decision {
            MigrationDecision::Grant {
                evidence,
                final_manifest,
                target_root,
            } => (1u8, evidence, final_manifest, target_root),
            MigrationDecision::Abort => (2u8, NO_DIGEST, NO_DIGEST, NO_DIGEST),
        };
        let mut hash = blake3::Hasher::new_derive_key("apache.iggy migration decision v1");
        let _: &mut blake3::Hasher = hash
            .update(&self.operation_id.to_le_bytes())
            .update(&self.migration_id.to_le_bytes())
            .update(&self.generation.to_le_bytes())
            .update(&self.peer_cluster.to_le_bytes())
            .update(&[kind])
            .update(&evidence)
            .update(&final_manifest)
            .update(&target_root)
            .update(&decision.op.to_le_bytes())
            .update(&decision.checksum.to_le_bytes());
        Some(*hash.finalize().as_bytes())
    }

    /// Whether `action` with `request` is the request this operation recorded.
    fn matches_request(
        &self,
        request: MigrationRequest,
        action: &WireClusterAction,
        local_cluster: Option<u128>,
    ) -> bool {
        if !distinct_clusters(local_cluster, self.peer_cluster) {
            return false;
        }
        if matches!(
            action,
            WireClusterAction::BeginMigration { .. }
                | WireClusterAction::BeginUntrimmedMigration { .. }
                | WireClusterAction::BeginImport { .. }
        ) {
            return self.matches_begin(request, action);
        }
        match (action, &self.role) {
            (
                WireClusterAction::SealMigration {
                    operation_id,
                    deadline_us,
                },
                MigrationRole::Export(export),
            ) => {
                *operation_id == self.operation_id
                    && export.seal_request == Some(request)
                    && export.deadline_us == *deadline_us
            }
            (
                WireClusterAction::DecideMigration {
                    operation_id,
                    decision,
                    proof,
                }
                | WireClusterAction::DecideSignedMigration {
                    operation_id,
                    decision,
                    proof,
                },
                role,
            ) => self.matches_decision(request, *operation_id, *decision, *proof, role),
            (
                WireClusterAction::PrepareImport {
                    operation_id,
                    target_root,
                },
                MigrationRole::Import(import),
            ) => {
                *operation_id == self.operation_id
                    && import.prepared == Some((request, *target_root))
            }
            (
                WireClusterAction::OpenImport {
                    operation_id,
                    evidence,
                    signature,
                },
                MigrationRole::Import(import),
            ) => {
                *operation_id == self.operation_id
                    && import.opened == Some((request, *evidence, (*signature).into()))
                    && self.verifies_opening(local_cluster, *evidence, (*signature).into())
            }
            (
                WireClusterAction::AdmitNode(_)
                | WireClusterAction::CancelAdmission { .. }
                | WireClusterAction::CancelOperation { .. }
                | WireClusterAction::MovePartition(_)
                | WireClusterAction::EvacuateNode { .. }
                | WireClusterAction::RedistributeNodes { .. }
                | WireClusterAction::ReplaceNode { .. }
                | WireClusterAction::MaintainNode { .. }
                | WireClusterAction::PromoteMetadataVoters(_)
                | WireClusterAction::RemoveMetadataVoter { .. }
                | WireClusterAction::ActivateRelease { .. }
                | WireClusterAction::BeginMigration { .. }
                | WireClusterAction::BeginUntrimmedMigration { .. }
                | WireClusterAction::SealMigration { .. }
                | WireClusterAction::BeginImport { .. }
                | WireClusterAction::PrepareImport { .. }
                | WireClusterAction::OpenImport { .. }
                | WireClusterAction::ImportCatalog(_),
                MigrationRole::Export(_) | MigrationRole::Import(_),
            ) => false,
        }
    }

    fn matches_decision(
        &self,
        request: MigrationRequest,
        operation_id: u64,
        decision: WireMigrationDecision,
        proof: Option<[u8; 64]>,
        role: &MigrationRole,
    ) -> bool {
        if operation_id != self.operation_id {
            return false;
        }
        match role {
            MigrationRole::Export(export) => {
                export.proof == proof.map(MigrationSignature::from)
                    && export.decision.is_some_and(|record| {
                        record.request == request
                            && record.decision == MigrationDecision::from(decision)
                    })
            }
            MigrationRole::Import(import) => {
                decision == WireMigrationDecision::Abort
                    && proof.is_some_and(|signature| {
                        import.aborted == Some((request, MigrationSignature::from(signature)))
                    })
            }
        }
    }

    fn matches_begin(&self, request: MigrationRequest, action: &WireClusterAction) -> bool {
        if request != self.request {
            return false;
        }
        if let WireClusterAction::BeginMigration {
            migration_id,
            generation,
            target_cluster,
            verifier,
        }
        | WireClusterAction::BeginUntrimmedMigration {
            migration_id,
            generation,
            target_cluster,
            verifier,
        } = action
        {
            return self
                .export()
                .is_some_and(|export| export.verifier == *verifier)
                && (self.migration_id, self.generation, self.peer_cluster)
                    == (*migration_id, *generation, *target_cluster);
        }
        if let WireClusterAction::BeginImport {
            migration_id,
            generation,
            source_cluster,
            manifest,
            verification_key,
        } = action
        {
            return self.import().is_some_and(|import| {
                import.manifest == *manifest && import.verification_key == *verification_key
            }) && (self.migration_id, self.generation, self.peer_cluster)
                == (*migration_id, *generation, *source_cluster);
        }
        false
    }

    fn request_ids(&self) -> impl Iterator<Item = u128> + '_ {
        let (first, second) = match &self.role {
            MigrationRole::Export(export) => (
                export.seal_request,
                export.decision.map(|record| record.request),
            ),
            MigrationRole::Import(import) => (
                import.prepared.map(|(request, _)| request),
                import
                    .opened
                    .map(|(request, _, _)| request)
                    .or_else(|| import.aborted.map(|(request, _)| request)),
            ),
        };
        std::iter::once(self.request)
            .chain(first)
            .chain(second)
            .map(|request| request.request_id)
            .filter(|id| *id != 0)
    }

    fn complete_seal(&mut self) {
        let manifest = self.final_manifest();
        let MigrationRole::Export(export) = &mut self.role else {
            return;
        };
        if export.phase == ExportPhase::Sealing
            && let Some(manifest) = manifest
        {
            export.phase = ExportPhase::Sealed;
            export.final_manifest = Some(manifest);
        }
    }

    fn complete_unseal(&mut self) -> bool {
        let MigrationRole::Export(export) = &mut self.role else {
            return false;
        };
        if export.phase == ExportPhase::Aborting && export.unsealed_groups == export.groups.len() {
            export.phase = ExportPhase::Aborted;
            return true;
        }
        export.phase == ExportPhase::Aborted
    }

    fn holds_gate(&self) -> bool {
        match &self.role {
            MigrationRole::Export(export) => export.phase != ExportPhase::Aborted,
            MigrationRole::Import(import) => import.phase != ImportPhase::Opened,
        }
    }

    fn is_finished(&self) -> bool {
        !self.holds_gate()
    }

    fn is_granted(&self) -> bool {
        self.export()
            .is_some_and(|export| export.phase == ExportPhase::Granted)
    }

    fn is_valid(&self, local_cluster: Option<u128>) -> bool {
        let identity = distinct_clusters(local_cluster, self.peer_cluster)
            && self.migration_id != 0
            && self.generation != 0
            && self.request.request_id != 0
            && self.operation_id > self.request.expected_revision
            && self.updated_op >= self.operation_id;
        identity
            && match &self.role {
                MigrationRole::Export(export) => {
                    self.export_is_valid(export)
                        && match export.decision {
                            Some(record)
                                if matches!(record.decision, MigrationDecision::Grant { .. })
                                    && export.verifier.is_some() =>
                            {
                                self.verifies_preparation(
                                    local_cluster,
                                    record.decision,
                                    export.proof,
                                )
                            }
                            _ => export.proof.is_none(),
                        }
                }
                MigrationRole::Import(import) => {
                    let groups_valid = import.groups.iter().all(|(key, group)| {
                        key.namespace != METADATA_GROUP
                            && IggyNamespace::is_packable(key.namespace)
                            && group.is_valid()
                            && group.unsealed_op.is_none()
                            && group.producer_slots == 0
                    });
                    import.manifest != NO_DIGEST
                        && import.verification_key != NO_DIGEST
                        && import.prepared.is_none_or(|(_, root)| root != NO_DIGEST)
                        && groups_valid
                        && (import.phase == ImportPhase::Aborted) == import.aborted.is_some()
                        && match import.phase {
                            ImportPhase::Aborted => {
                                import.opened.is_none()
                                    && import.aborted.is_some_and(|(_, proof)| {
                                        self.verifies_abort(local_cluster, proof)
                                    })
                            }
                            ImportPhase::Closed => {
                                import.prepared.is_none()
                                    && import.opened.is_none()
                                    && import.groups.is_empty()
                            }
                            ImportPhase::Prepared => {
                                import.prepared.is_some() && import.opened.is_none()
                            }
                            ImportPhase::Opened => {
                                import.prepared.is_some()
                                    && import.opened.is_some_and(|(_, evidence, signature)| {
                                        self.verifies_opening(local_cluster, evidence, signature)
                                    })
                                    && import.fenced()
                            }
                        }
                }
            }
    }

    fn verifies_abort(&self, local_cluster: Option<u128>, signature: MigrationSignature) -> bool {
        let (Some(import), Some(target), Ok(id)) = (
            self.import(),
            local_cluster,
            MigrationId::try_from(self.migration_id),
        ) else {
            return false;
        };
        let statement = MigrationOpening::revocation(
            id,
            self.generation,
            self.peer_cluster.into(),
            target.into(),
            self.operation_id,
            import.manifest.into(),
        );
        signature.verifies_preparation(import.verification_key.into(), &statement)
    }

    fn verifies_preparation(
        &self,
        local_cluster: Option<u128>,
        decision: MigrationDecision,
        proof: Option<MigrationSignature>,
    ) -> bool {
        let (
            Some(export),
            Some(source),
            Ok(id),
            Some(signature),
            MigrationDecision::Grant {
                evidence,
                final_manifest,
                target_root,
            },
        ) = (
            self.export(),
            local_cluster,
            MigrationId::try_from(self.migration_id),
            proof,
            decision,
        )
        else {
            return false;
        };
        let Some(verifier) = export.verifier else {
            return false;
        };
        let statement = MigrationOpening {
            migration_id: id,
            generation: self.generation,
            source_cluster: source.into(),
            target_cluster: self.peer_cluster.into(),
            manifest: final_manifest.into(),
            operation_id: self.operation_id,
            target_root: target_root.into(),
            fence_root: MigrationOpening::fence_root(export.groups.iter().filter_map(
                |(key, group)| {
                    group
                        .seal
                        .map(|seal| (key.namespace, seal.start_offset, seal.end_offset))
                },
            )),
            evidence: evidence.into(),
        };
        signature.verifies_preparation(verifier.into(), &statement)
    }

    fn verifies_opening(
        &self,
        local_cluster: Option<u128>,
        evidence: MigrationDigest,
        signature: MigrationSignature,
    ) -> bool {
        let (Some(import), Some(target_cluster)) = (self.import(), local_cluster) else {
            return false;
        };
        let (Ok(migration_id), Some((_, target_root))) =
            (MigrationId::try_from(self.migration_id), import.prepared)
        else {
            return false;
        };
        let opening = MigrationOpening {
            migration_id,
            generation: self.generation,
            source_cluster: self.peer_cluster.into(),
            target_cluster: target_cluster.into(),
            manifest: import.manifest.into(),
            operation_id: self.operation_id,
            target_root: target_root.into(),
            fence_root: MigrationOpening::fence_root(import.groups.iter().filter_map(
                |(key, group)| {
                    group
                        .seal
                        .map(|seal| (key.namespace, seal.start_offset, seal.end_offset))
                },
            )),
            evidence: evidence.into(),
        };
        evidence != NO_DIGEST && opening.verify(import.verification_key.into(), signature)
    }

    fn export_is_valid(&self, export: &ExportRecord) -> bool {
        let groups_valid = export.groups.iter().all(|(key, group)| {
            key.namespace != METADATA_GROUP
                && IggyNamespace::is_packable(key.namespace)
                && group.is_valid()
        });
        let all_sealed = export.groups.values().all(FrozenGroup::all_sealed);
        let none_sealed = export
            .groups
            .values()
            .all(|group| group.sealed_slots == 0 && group.producer_slots == 0);
        let all_unsealed = export
            .groups
            .values()
            .all(|group| group.unsealed_op.is_some());
        let none_unsealed = export
            .groups
            .values()
            .all(|group| group.unsealed_op.is_none());
        let manifest_recorded =
            export.final_manifest.is_some() && export.final_manifest == self.final_manifest();
        let decision = export.decision.map(|record| record.decision);
        groups_valid
            && export.deadline_us.is_none_or(|deadline| {
                deadline > self.created_at_us && export.seal_request.is_some()
            })
            && export.metadata.voters.len() == MIGRATION_REPLICATION_FACTOR
            && export.groups.len() <= MAX_FROZEN_GROUPS
            && export.decision.is_none_or(|record| {
                record.op > self.operation_id
                    && record.op <= self.updated_op
                    && record.checksum != 0
            })
            && match export.phase {
                ExportPhase::Capturing => {
                    export.seal_request.is_none()
                        && export.final_manifest.is_none()
                        && decision.is_none()
                        && none_sealed
                        && none_unsealed
                }
                ExportPhase::Sealing => {
                    export.seal_request.is_some()
                        && export.final_manifest.is_none()
                        && decision.is_none()
                        && !all_sealed
                        && none_unsealed
                }
                ExportPhase::Sealed => {
                    export.seal_request.is_some()
                        && manifest_recorded
                        && decision.is_none()
                        && none_unsealed
                }
                ExportPhase::Granted => {
                    manifest_recorded
                        && none_unsealed
                        && matches!(
                            decision,
                            Some(MigrationDecision::Grant { final_manifest, .. })
                                if export.final_manifest == Some(final_manifest)
                        )
                }
                ExportPhase::Aborting => {
                    decision == Some(MigrationDecision::Abort) && !all_unsealed
                }
                ExportPhase::Aborted => decision == Some(MigrationDecision::Abort) && all_unsealed,
            }
    }
}

fn distinct_clusters(local: Option<u128>, peer: u128) -> bool {
    peer != 0 && local.is_some_and(|id| id != 0 && id != peer)
}

impl ClusterState {
    /// Apply a migration action, refuse a request whose identity a migration
    /// holds for another action, or return `None` for any other action.
    #[expect(
        clippy::too_many_lines,
        reason = "every migration action is admitted and applied in one exhaustive match"
    )]
    pub(crate) fn manage_migration(
        &mut self,
        resolved: &ManageClusterResolvedRequest,
        partitions: &StreamsInner,
        context: &ApplyContext,
        timestamp: IggyTimestamp,
    ) -> Option<ApplyReply> {
        let request = &resolved.request;
        let migration_request = MigrationRequest {
            request_id: request.request_id,
            expected_revision: request.expected_revision,
        };
        if let Some(record) = self.migration.operation_of_request(request.request_id) {
            return Some(
                if record.matches_request(
                    migration_request,
                    &request.action,
                    self.migration.local_cluster,
                ) {
                    self.operation_reply(record.operation_id, true)
                } else {
                    ApplyReply::err(ManageClusterResult::RequestMismatch)
                },
            );
        }
        if !request.action.is_migration()
            || matches!(request.action, WireClusterAction::ImportCatalog(_))
        {
            return None;
        }
        if self.requests.contains_key(&request.request_id)
            || self
                .activation
                .operation_of_request(request.request_id)
                .is_some()
        {
            return Some(ApplyReply::err(ManageClusterResult::RequestMismatch));
        }
        if request.expected_revision != self.revision {
            return Some(ApplyReply::err(ManageClusterResult::RevisionChanged));
        }
        if matches!(
            request.action,
            WireClusterAction::BeginMigration { .. }
                | WireClusterAction::BeginUntrimmedMigration { .. }
                | WireClusterAction::BeginImport { .. }
        ) && self.migration.granted()
        {
            return Some(ApplyReply::err(ManageClusterResult::Migrated));
        }
        let (metadata_op, now_us) = (context.metadata_op, timestamp.as_micros());
        let roster = resolved.static_roster;
        let applied = match request.action {
            WireClusterAction::BeginMigration {
                migration_id,
                generation,
                target_cluster,
                verifier,
            } => self.begin_export(
                partitions,
                metadata_op,
                migration_request,
                (migration_id, generation, target_cluster, verifier),
                ExportProfile::Legacy,
                roster,
                now_us,
            ),
            WireClusterAction::BeginUntrimmedMigration {
                migration_id,
                generation,
                target_cluster,
                verifier,
            } => self.begin_export(
                partitions,
                metadata_op,
                migration_request,
                (migration_id, generation, target_cluster, verifier),
                ExportProfile::Untrimmed,
                roster,
                now_us,
            ),
            WireClusterAction::SealMigration {
                operation_id,
                deadline_us,
            } => self.migration.seal(
                operation_id,
                migration_request,
                deadline_us,
                now_us,
                metadata_op,
            ),
            WireClusterAction::DecideMigration {
                operation_id,
                decision: WireMigrationDecision::Abort,
                proof: Some(signature),
            }
            | WireClusterAction::DecideSignedMigration {
                operation_id,
                decision: WireMigrationDecision::Abort,
                proof: Some(signature),
            } => self.migration.abort_import(
                operation_id,
                migration_request,
                signature.into(),
                metadata_op,
            ),
            WireClusterAction::DecideMigration {
                operation_id,
                decision,
                proof,
            } => self.migration.decide(
                operation_id,
                proof.map(MigrationSignature::from),
                DecisionRecord {
                    request: migration_request,
                    decision: MigrationDecision::from(decision),
                    op: metadata_op,
                    checksum: context.prepare_checksum,
                },
                GrantAuthorization::LegacyOrSigned,
            ),
            WireClusterAction::DecideSignedMigration {
                operation_id,
                decision,
                proof,
            } => self.migration.decide(
                operation_id,
                proof.map(MigrationSignature::from),
                DecisionRecord {
                    request: migration_request,
                    decision: MigrationDecision::from(decision),
                    op: metadata_op,
                    checksum: context.prepare_checksum,
                },
                GrantAuthorization::SignedOnly,
            ),
            WireClusterAction::BeginImport {
                migration_id,
                generation,
                source_cluster,
                manifest,
                verification_key,
            } => self.begin_import(
                partitions,
                metadata_op,
                migration_request,
                (
                    migration_id,
                    generation,
                    source_cluster,
                    manifest,
                    verification_key,
                ),
                roster,
                now_us,
            ),
            WireClusterAction::PrepareImport {
                operation_id,
                target_root,
            } => self.import_groups(partitions, roster).and_then(|groups| {
                self.migration.prepare_import(
                    operation_id,
                    migration_request,
                    target_root,
                    groups,
                    metadata_op,
                )
            }),
            WireClusterAction::OpenImport {
                operation_id,
                evidence,
                signature,
            } => self.migration.open_import(
                operation_id,
                migration_request,
                evidence,
                signature.into(),
                metadata_op,
            ),
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::CancelAdmission { .. }
            | WireClusterAction::CancelOperation { .. }
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::EvacuateNode { .. }
            | WireClusterAction::RedistributeNodes { .. }
            | WireClusterAction::ReplaceNode { .. }
            | WireClusterAction::MaintainNode { .. }
            | WireClusterAction::PromoteMetadataVoters(_)
            | WireClusterAction::RemoveMetadataVoter { .. }
            | WireClusterAction::ActivateRelease { .. }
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

    pub(crate) fn expire_migration(
        &mut self,
        report: &ReportClusterTransitionRequest,
        context: &ApplyContext,
        now_us: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        if self.migration.expired_export(now_us).as_ref() != Some(report) {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        let operation_id = self
            .migration
            .active()
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?
            .operation_id;
        let _operation = self.migration.decide(
            operation_id,
            None,
            DecisionRecord {
                request: MigrationRequest {
                    request_id: 0,
                    expected_revision: self.revision,
                },
                decision: MigrationDecision::Abort,
                op: context.metadata_op,
                checksum: context.prepare_checksum,
            },
            GrantAuthorization::SignedOnly,
        )?;
        self.revision = context.metadata_op;
        Ok(())
    }

    /// Apply a seal or unseal receipt of a frozen partition.
    #[expect(
        clippy::too_many_lines,
        reason = "every report kind is matched or refused in one exhaustive match"
    )]
    pub(crate) fn migration_report(
        &mut self,
        report: &ReportClusterTransitionRequest,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let key = |namespace, incarnation, configuration_epoch| ActivationGroupKey {
            namespace,
            incarnation,
            configuration_epoch,
        };
        let (operation_id, result) = match *report {
            ReportClusterTransitionRequest::MigrationProducerState {
                operation_id,
                namespace,
                incarnation,
                configuration_epoch,
                node,
                disk,
            } => (
                operation_id,
                self.migration.record_producer_state(
                    operation_id,
                    key(namespace, incarnation, configuration_epoch),
                    node,
                    StorageIncarnation::from(disk),
                    metadata_op,
                ),
            ),
            ReportClusterTransitionRequest::MigrationSealed {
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
            } => (
                operation_id,
                self.migration.record_seal(
                    operation_id,
                    SealReceipt {
                        group: key(namespace, incarnation, configuration_epoch),
                        slot: node,
                        disk: StorageIncarnation::from(disk),
                        seal: SealIdentity {
                            op: seal_op,
                            checksum: seal_checksum,
                            start_offset,
                            end_offset,
                        },
                    },
                    metadata_op,
                ),
            ),
            ReportClusterTransitionRequest::MigrationUnsealed {
                operation_id,
                namespace,
                incarnation,
                configuration_epoch,
                node,
                unseal_op,
            } => (
                operation_id,
                self.migration.record_unseal(
                    operation_id,
                    key(namespace, incarnation, configuration_epoch),
                    node,
                    unseal_op,
                    metadata_op,
                ),
            ),
            ReportClusterTransitionRequest::MigrationExpired { .. }
            | ReportClusterTransitionRequest::RetentionStart { .. }
            | ReportClusterTransitionRequest::BindStaticDisk { .. }
            | ReportClusterTransitionRequest::CutCommitted { .. }
            | ReportClusterTransitionRequest::MoveAbandoned { .. }
            | ReportClusterTransitionRequest::Confirmed { .. }
            | ReportClusterTransitionRequest::Released { .. }
            | ReportClusterTransitionRequest::BoundSourceReleased { .. }
            | ReportClusterTransitionRequest::Staged { .. }
            | ReportClusterTransitionRequest::MetadataStaged { .. }
            | ReportClusterTransitionRequest::MetadataCut { .. }
            | ReportClusterTransitionRequest::MetadataConfirmed { .. }
            | ReportClusterTransitionRequest::StoreDuty { .. }
            | ReportClusterTransitionRequest::PartitionStoreChecked { .. }
            | ReportClusterTransitionRequest::AdvancePlacement { .. }
            | ReportClusterTransitionRequest::AuthorizeActivation { .. }
            | ReportClusterTransitionRequest::ActivationCrossed { .. }
            | ReportClusterTransitionRequest::FinishActivation { .. }
            | ReportClusterTransitionRequest::OrderMetadataActivationBarrier { .. }
            | ReportClusterTransitionRequest::AbandonedDonorsReleased { .. }
            | ReportClusterTransitionRequest::MetadataTransitionPruned { .. }
            | ReportClusterTransitionRequest::ReleasedDiskRecorded { .. }
            | ReportClusterTransitionRequest::StoreReleaseDropped { .. } => {
                return Err(ReportClusterTransitionResult::InvalidCommand);
            }
        };
        result?;
        if self
            .migration
            .operation(operation_id)
            .is_some_and(|operation| operation.updated_op == metadata_op)
        {
            self.revision = metadata_op;
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the profile rule of the begin action kind rides beside its identity"
    )]
    pub(crate) fn begin_export(
        &mut self,
        streams: &StreamsInner,
        operation_id: u64,
        request: MigrationRequest,
        identity: (u128, u64, u128, Option<MigrationDigest>),
        profile: ExportProfile,
        roster: u32,
        now_us: u64,
    ) -> Result<u64, MigrationError> {
        let (migration_id, generation, target_cluster, verifier) = identity;
        if verifier == Some(NO_DIGEST) {
            return Err(MigrationError::InvalidRequest);
        }
        self.admit_migration(generation, now_us)?;
        if migration_id == 0 || !distinct_clusters(self.migration.local_cluster, target_cluster) {
            return Err(MigrationError::InvalidRequest);
        }
        if let Some(&operation) = streams.lifecycle_intents.keys().next() {
            return Err(MigrationError::Lifecycle(operation));
        }
        if streams.placement_index.partitions > MAX_FROZEN_GROUPS {
            return Err(MigrationError::HistoryFull);
        }
        let metadata = self.frozen_metadata(roster)?;
        let static_members = static_members(roster);
        let mut groups = BTreeMap::new();
        for (installed, (id, stream)) in streams.items.iter().enumerate() {
            if id.saturating_sub(installed) > MAX_IMPORT_SLOT_GAP
                || stream.shadow.is_some()
                || !matches!(
                    StreamEncryption::from(&stream.options),
                    StreamEncryption::Plaintext
                )
            {
                return Err(MigrationError::UnsupportedProfile);
            }
            for (_, topic) in &stream.topics {
                let resolved = &topic.resolved;
                if topic.partitions.len() > MAX_PARTITIONS_PER_REQUEST as usize
                    || topic.consumer_groups.len() > MAX_IMPORTED_CONSUMER_GROUPS
                    || topic.shadow.is_some()
                    || (profile == ExportProfile::Untrimmed
                        && (matches!(resolved.message_expiry, IggyExpiry::ExpireDuration(_))
                            || matches!(resolved.max_topic_size, MaxTopicSize::Custom(_))))
                    || resolved.tiered_storage
                    || resolved.geo_mode.is_some()
                    || resolved.runtime.geo_topic
                    || resolved.runtime.keeps_long_term_log()
                    || !resolved.runtime.durability.is_persisted()
                    || !resolved.runtime.consumer_offset_durability.is_persisted()
                {
                    return Err(MigrationError::UnsupportedProfile);
                }
                self.freeze_topic(stream.id, topic, &static_members, roster, &mut groups)?;
            }
        }
        let subject_node = metadata
            .voters
            .first()
            .map(|voter| voter.slot)
            .ok_or(MigrationError::MetadataGroupTooSmall)?;
        self.migration.insert(MigrationOperation {
            operation_id,
            migration_id,
            generation,
            peer_cluster: target_cluster,
            request,
            subject_node,
            created_at_us: now_us,
            updated_op: operation_id,
            role: MigrationRole::Export(ExportRecord {
                deadline_us: None,
                verifier,
                proof: None,
                phase: ExportPhase::Capturing,
                catalog_revision: streams.namespace_revision,
                metadata,
                groups,
                sealed_groups: 0,
                unsealed_groups: 0,
                unseal_acked_groups: 0,
                seal_request: None,
                final_manifest: None,
                decision: None,
            }),
        })
    }

    pub(crate) fn begin_import(
        &mut self,
        streams: &StreamsInner,
        operation_id: u64,
        request: MigrationRequest,
        identity: (u128, u64, u128, MigrationDigest, MigrationDigest),
        roster: u32,
        now_us: u64,
    ) -> Result<u64, MigrationError> {
        let (migration_id, generation, source_cluster, manifest, verification_key) = identity;
        self.admit_migration(generation, now_us)?;
        if migration_id == 0
            || !distinct_clusters(self.migration.local_cluster, source_cluster)
            || manifest == NO_DIGEST
            || verification_key == NO_DIGEST
        {
            return Err(MigrationError::InvalidRequest);
        }
        if !self.migration.is_empty() || !streams.items.is_empty() {
            return Err(MigrationError::NotEmpty);
        }
        let metadata = self.frozen_metadata(roster)?;
        let subject_node = metadata
            .voters
            .first()
            .map(|voter| voter.slot)
            .ok_or(MigrationError::MetadataGroupTooSmall)?;
        self.migration.insert(MigrationOperation {
            operation_id,
            migration_id,
            generation,
            peer_cluster: source_cluster,
            request,
            subject_node,
            created_at_us: now_us,
            updated_op: operation_id,
            role: MigrationRole::Import(ImportRecord {
                aborted: None,
                phase: ImportPhase::Closed,
                manifest,
                verification_key,
                prepared: None,
                opened: None,
                groups: BTreeMap::new(),
            }),
        })
    }

    fn admit_migration(&self, generation: u64, now_us: u64) -> Result<(), MigrationError> {
        if self.activation.active().is_some() || self.activation.level() != TARGET_RELEASE_LEVEL {
            return Err(MigrationError::ActivationRequired);
        }
        if self.migration.active().is_some()
            || self.active_operation(now_us).is_some()
            || self.metadata_transition().is_some()
            || self.moves.values().any(MoveRecord::is_active)
            || self.placements.values().any(PlacementRecord::is_active)
            || self
                .store
                .claim
                .is_some_and(|claim| claim.successor.is_some())
        {
            return Err(MigrationError::OperationActive);
        }
        if generation == 0 {
            return Err(MigrationError::InvalidRequest);
        }
        if generation <= self.migration.generation_floor() {
            return Err(MigrationError::StaleGeneration);
        }
        Ok(())
    }

    fn frozen_metadata(&self, roster: u32) -> Result<FrozenMetadata, MigrationError> {
        let static_members = static_members(roster);
        let (configuration_epoch, members, incarnations) = match &self.metadata_configuration {
            Some(StoredConfiguration {
                epoch,
                members,
                incarnations,
            }) => (*epoch, members.as_slice(), incarnations.as_slice()),
            None => (0, static_members.as_slice(), &[][..]),
        };
        if members.len() < MIGRATION_REPLICATION_FACTOR {
            return Err(MigrationError::MetadataGroupTooSmall);
        }
        if members.len() > MIGRATION_REPLICATION_FACTOR {
            return Err(MigrationError::UnsupportedProfile);
        }
        let voters = self
            .activation_bindings(members, incarnations, roster)
            .map_err(MigrationError::from)?;
        Ok(FrozenMetadata {
            configuration_epoch,
            voters,
        })
    }
}

impl From<ActivationError> for MigrationError {
    fn from(error: ActivationError) -> Self {
        match error {
            ActivationError::MissingDisk(slot) => Self::MissingDisk(slot),
            ActivationError::LevelMismatch
            | ActivationError::InvalidLevels
            | ActivationError::OperationActive
            | ActivationError::Membership(_)
            | ActivationError::Lifecycle(_)
            | ActivationError::StoreTransfer(_)
            | ActivationError::StoreAuthorityUnknown
            | ActivationError::InvalidInventory
            | ActivationError::HistoryFull
            | ActivationError::OperationNotFound
            | ActivationError::DispatchAuthorized
            | ActivationError::OutOfOrder
            | ActivationError::InventoryMismatch
            | ActivationError::ReceiptMismatch
            | ActivationError::Incomplete => Self::InvalidRequest,
        }
    }
}

impl From<MigrationError> for ManageClusterResult {
    fn from(error: MigrationError) -> Self {
        match error {
            MigrationError::ActivationRequired => Self::ActivationLevelMismatch,
            MigrationError::OperationActive | MigrationError::OutOfOrder => Self::OperationActive,
            MigrationError::Lifecycle(_) => Self::LifecycleBusy,
            MigrationError::MetadataGroupTooSmall => Self::MetadataGroupTooSmall,
            MigrationError::ReplicationFactor => Self::InvalidReplicationFactor,
            MigrationError::MissingDisk(_) => Self::NodeStorageUnknown,
            MigrationError::HistoryFull => Self::HistoryFull,
            MigrationError::OperationNotFound => Self::OperationNotFound,
            MigrationError::StaleGeneration | MigrationError::Decided => Self::OperationFinished,
            MigrationError::UnsupportedProfile => Self::MigrationUnsupportedProfile,
            MigrationError::NotEmpty => Self::ImportNotEmpty,
            MigrationError::ReceiptMismatch => Self::MigrationReceiptMismatch,
            MigrationError::InvalidSignature => Self::ImportSignatureInvalid,
            MigrationError::InvalidRequest => Self::InvalidCommand,
        }
    }
}

impl From<MigrationError> for ReportClusterTransitionResult {
    fn from(error: MigrationError) -> Self {
        match error {
            MigrationError::OperationNotFound => Self::OperationNotFound,
            MigrationError::OutOfOrder | MigrationError::Decided => Self::TransitionOutOfOrder,
            MigrationError::ActivationRequired
            | MigrationError::OperationActive
            | MigrationError::Lifecycle(_)
            | MigrationError::MetadataGroupTooSmall
            | MigrationError::ReplicationFactor
            | MigrationError::MissingDisk(_)
            | MigrationError::UnsupportedProfile
            | MigrationError::NotEmpty
            | MigrationError::HistoryFull
            | MigrationError::InvalidRequest
            | MigrationError::StaleGeneration
            | MigrationError::InvalidSignature
            | MigrationError::ReceiptMismatch => Self::TransitionMismatch,
        }
    }
}

impl From<WireMigrationDecision> for MigrationDecision {
    fn from(decision: WireMigrationDecision) -> Self {
        match decision {
            WireMigrationDecision::Grant {
                evidence,
                final_manifest,
                target_root,
            } => Self::Grant {
                evidence,
                final_manifest,
                target_root,
            },
            WireMigrationDecision::Abort => Self::Abort,
        }
    }
}

impl From<&MigrationOperation> for WireMigrationStatus {
    fn from(operation: &MigrationOperation) -> Self {
        let mut status = Self {
            migration_id: operation.migration_id,
            generation: operation.generation,
            peer_cluster: operation.peer_cluster,
            phase: WireMigrationPhase::Closed,
            catalog_revision: 0,
            groups_total: 0,
            groups_sealed: 0,
            groups_unsealed: 0,
            receipts_total: 0,
            receipts_present: 0,
            manifest: NO_DIGEST,
            target_root: NO_DIGEST,
            evidence: NO_DIGEST,
            decision: None,
            blocker: None,
        };
        match &operation.role {
            MigrationRole::Export(export) => {
                status.phase = WireMigrationPhase::from(export.phase);
                status.catalog_revision = export.catalog_revision;
                status.groups_total = export.groups.len() as u64;
                for (key, group) in &export.groups {
                    status.groups_sealed += u64::from(group.all_sealed());
                    status.groups_unsealed += u64::from(group.unsealed_op.is_some());
                    status.receipts_total += group.participants.len() as u64;
                    status.receipts_present += u64::from(group.sealed_slots.count_ones());
                    let next_blocker = migration_blocker(export.phase, *key, group);
                    if let Some(candidate) = next_blocker {
                        let rank = |reason: WireMigrationBlockerReason| match reason {
                            WireMigrationBlockerReason::RangeConflict => 3,
                            WireMigrationBlockerReason::ProducerState => 2,
                            WireMigrationBlockerReason::Seal
                            | WireMigrationBlockerReason::Unseal => 1,
                        };
                        if status
                            .blocker
                            .is_none_or(|current| rank(candidate.reason) > rank(current.reason))
                        {
                            status.blocker = Some(candidate);
                        }
                    }
                }
                status.manifest = export.final_manifest.unwrap_or(NO_DIGEST);
                if let Some(record) = export.decision {
                    if let MigrationDecision::Grant {
                        evidence,
                        target_root,
                        ..
                    } = record.decision
                    {
                        status.evidence = evidence;
                        status.target_root = target_root;
                    }
                    status.decision = Some(WireMigrationDecisionRecord {
                        grant: matches!(record.decision, MigrationDecision::Grant { .. }),
                        op: record.op,
                        checksum: record.checksum,
                        digest: operation.decision_digest().unwrap_or(NO_DIGEST),
                    });
                }
            }
            MigrationRole::Import(import) => {
                status.phase = WireMigrationPhase::from(import.phase);
                status.groups_total = import.groups.len() as u64;
                for group in import.groups.values() {
                    status.groups_sealed += u64::from(group.all_sealed());
                    status.receipts_total += group.participants.len() as u64;
                    status.receipts_present += u64::from(group.sealed_slots.count_ones());
                }
                status.manifest = import.manifest;
                status.target_root = import.prepared.map_or(NO_DIGEST, |(_, root)| root);
                status.evidence = import.opened.map_or(NO_DIGEST, |(_, evidence, _)| evidence);
            }
        }
        status
    }
}

impl From<ExportPhase> for WireMigrationPhase {
    fn from(phase: ExportPhase) -> Self {
        match phase {
            ExportPhase::Capturing => Self::Capturing,
            ExportPhase::Sealing => Self::Sealing,
            ExportPhase::Sealed => Self::Sealed,
            ExportPhase::Granted => Self::Granted,
            ExportPhase::Aborting => Self::Aborting,
            ExportPhase::Aborted => Self::Aborted,
        }
    }
}

impl From<ImportPhase> for WireMigrationPhase {
    fn from(phase: ImportPhase) -> Self {
        match phase {
            ImportPhase::Aborted => Self::Aborted,
            ImportPhase::Closed => Self::Closed,
            ImportPhase::Prepared => Self::Prepared,
            ImportPhase::Opened => Self::Opened,
        }
    }
}

/// How the migration gate treats `operation`. Exhaustive so a new operation
/// cannot pass the gate unclassified.
#[must_use]
pub const fn migration_class(operation: Operation) -> MigrationClass {
    match operation {
        Operation::Reserved
        | Operation::Register
        | Operation::NonReplicated
        | Operation::Logout
        | Operation::FinalizeSession
        | Operation::ManageClusterResolved
        | Operation::ManageCluster
        | Operation::ReportClusterTransition
        | Operation::RetireSession
        | Operation::StateMachineCommand => MigrationClass::Control,
        Operation::CreateTopicWithAssignments
        | Operation::CreatePartitionsWithAssignments
        | Operation::TruncatePartition
        | Operation::CompleteLifecycle
        | Operation::UpdateStreamResolved
        | Operation::UpdateTopicResolved
        | Operation::UpdateUserResolved
        | Operation::RewrapStreamKeys
        | Operation::ShadowTopic
        | Operation::BindClusterNode
        | Operation::CreateStream
        | Operation::DeleteStream
        | Operation::CreateTopic
        | Operation::DeleteTopic
        | Operation::CreatePartitions
        | Operation::DeletePartitions
        | Operation::DeleteSegments
        | Operation::CreateConsumerGroup
        | Operation::DeleteConsumerGroup
        | Operation::CreateUser
        | Operation::DeleteUser
        | Operation::ChangePassword
        | Operation::UpdatePermissions
        | Operation::CreatePersonalAccessToken
        | Operation::DeletePersonalAccessToken
        | Operation::UpdateResource
        | Operation::RetireGeoOrigin
        | Operation::TransitionPartitionHistory
        | Operation::RetireConsumerGroupOwners => MigrationClass::Catalog,
        Operation::RemoveConsumerGroupMember
        | Operation::CompleteConsumerGroupRevocation
        | Operation::JoinConsumerGroup
        | Operation::LeaveConsumerGroup
        | Operation::SendMessages
        | Operation::StoreConsumerOffset
        | Operation::DeleteConsumerOffset
        | Operation::InstallConsumerGroupOwner
        | Operation::RollSegment => MigrationClass::Traffic,
    }
}

fn migration_blocker(
    phase: ExportPhase,
    key: ActivationGroupKey,
    group: &FrozenGroup,
) -> Option<WireMigrationBlocker> {
    let (reason, member) = match phase {
        ExportPhase::Sealing if group.range_conflict_slots != 0 => (
            WireMigrationBlockerReason::RangeConflict,
            group.participants.iter().find(|member| {
                slot_bit(member.slot).is_some_and(|bit| group.range_conflict_slots & bit != 0)
            })?,
        ),
        ExportPhase::Sealing if group.producer_slots != 0 => (
            WireMigrationBlockerReason::ProducerState,
            group.participants.iter().find(|member| {
                slot_bit(member.slot).is_some_and(|bit| group.producer_slots & bit != 0)
            })?,
        ),
        ExportPhase::Sealing => (
            WireMigrationBlockerReason::Seal,
            group.participants.iter().find(|member| {
                slot_bit(member.slot).is_some_and(|bit| group.sealed_slots & bit == 0)
            })?,
        ),
        ExportPhase::Aborting if group.unsealed_op.is_none() => (
            WireMigrationBlockerReason::Unseal,
            group.participants.first()?,
        ),
        ExportPhase::Capturing
        | ExportPhase::Sealed
        | ExportPhase::Granted
        | ExportPhase::Aborting
        | ExportPhase::Aborted => return None,
    };
    Some(WireMigrationBlocker {
        reason,
        namespace: key.namespace,
        incarnation: key.incarnation,
        configuration_epoch: key.configuration_epoch,
        node_id: member.slot,
        disk: u128::from(member.disk),
    })
}

fn slot_bit(slot: u8) -> Option<u32> {
    1u32.checked_shl(u32::from(slot))
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]
mod tests;
