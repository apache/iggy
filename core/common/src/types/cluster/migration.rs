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

use crate::IggyError;
use crate::types::cluster::join_grant::parse_hex;
use crate::types::cluster::operation::ClusterRequestId;
use crate::types::cluster::storage_incarnation::parse_hex_u128;
use crate::types::cluster::{ClusterNodeId, ClusterUid, StorageIncarnation};
use crate::utils::hex;
use aws_lc_rs::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
pub use iggy_binary_protocol::primitives::cluster::MIGRATION_DIGEST_SIZE as MIGRATION_DIGEST_LEN;
use iggy_binary_protocol::primitives::cluster::WireMigrationPhase;
use iggy_binary_protocol::requests::cluster::{
    AttestMigrationRequest, ManageClusterRequest, WireClusterAction, WireMigrationDecision,
};
use iggy_binary_protocol::responses::cluster::{
    MigrationAttestationResponse, WireMigrationBlockerReason, WireMigrationStatus,
};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use strum::{Display as StrumDisplay, EnumString};

/// Digest of a migration manifest, root, evidence or challenge. Serialized
/// as 64 hex characters.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MigrationDigest([u8; MIGRATION_DIGEST_LEN]);

impl MigrationDigest {
    /// Whether every byte is zero, the value of an absent digest.
    #[must_use]
    pub fn is_zero(&self) -> bool {
        self.0 == [0; MIGRATION_DIGEST_LEN]
    }

    /// The digest bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; MIGRATION_DIGEST_LEN] {
        &self.0
    }
}

impl From<[u8; MIGRATION_DIGEST_LEN]> for MigrationDigest {
    fn from(bytes: [u8; MIGRATION_DIGEST_LEN]) -> Self {
        Self(bytes)
    }
}

impl From<MigrationDigest> for [u8; MIGRATION_DIGEST_LEN] {
    fn from(digest: MigrationDigest) -> Self {
        digest.0
    }
}

impl Display for MigrationDigest {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&hex(&self.0))
    }
}

impl FromStr for MigrationDigest {
    type Err = IggyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut bytes = [0; MIGRATION_DIGEST_LEN];
        parse_hex(text, &mut bytes)?;
        Ok(Self(bytes))
    }
}

impl Serialize for MigrationDigest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for MigrationDigest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse()
            .map_err(|_| D::Error::custom("a migration digest is 64 hex characters"))
    }
}

/// Identity of one migration, kept by every attempt of it. Never 0.
/// Serialized as 32 hex characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MigrationId(u128);

impl MigrationId {
    /// # Errors
    /// `InvalidConfiguration` when the system random source fails.
    pub fn generate() -> Result<Self, IggyError> {
        ClusterRequestId::generate().map(|request_id| Self(u128::from(request_id)))
    }
}

impl TryFrom<u128> for MigrationId {
    type Error = IggyError;

    fn try_from(value: u128) -> Result<Self, Self::Error> {
        if value == 0 {
            return Err(IggyError::InvalidFormat);
        }
        Ok(Self(value))
    }
}

impl From<MigrationId> for u128 {
    fn from(migration_id: MigrationId) -> Self {
        migration_id.0
    }
}

impl Display for MigrationId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

impl FromStr for MigrationId {
    type Err = IggyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_hex_u128(text)
            .ok_or(IggyError::InvalidFormat)
            .and_then(Self::try_from)
    }
}

impl Serialize for MigrationId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for MigrationId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse()
            .map_err(|_| D::Error::custom("a migration id is 32 nonzero hex characters"))
    }
}

/// Freeze the catalog and begin exporting to an independent cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginMigration {
    /// Public key pinned for the destination preparation proof. The server
    /// refuses a new export without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verifier: Option<MigrationDigest>,
    /// Identity shared by all retries of this request.
    pub request_id: ClusterRequestId,
    /// Membership revision on which the request is based.
    pub expected_revision: u64,
    /// Identity of the migration.
    pub migration_id: MigrationId,
    /// Attempt, above every finished attempt of this cluster.
    pub generation: u64,
    /// The destination cluster.
    pub target_cluster: ClusterUid,
}

/// Close application admission and seal every frozen partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealMigration {
    /// Identity shared by all retries of this request.
    pub request_id: ClusterRequestId,
    /// Membership revision on which the request is based.
    pub expected_revision: u64,
    /// Id of the export operation.
    pub operation_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Original deadline for the write pause, in Unix microseconds.
    pub deadline_us: Option<u64>,
}

/// The one decision of an export.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum MigrationDecision {
    /// Hand authority to the prepared destination.
    Grant {
        /// Digest of the archived pre-grant evidence.
        evidence: MigrationDigest,
        /// Final manifest digest the source recorded when it sealed.
        final_manifest: MigrationDigest,
        /// Root the destination recomputed from its readback.
        target_root: MigrationDigest,
    },
    /// Keep authority on the source and unseal it.
    Abort,
}

/// Commit the grant or the abort of an export.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecideMigration {
    /// Signature of the destination preparation bound to the source export.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof: Option<MigrationSignature>,
    /// Identity shared by all retries of this request.
    pub request_id: ClusterRequestId,
    /// Membership revision on which the request is based.
    pub expected_revision: u64,
    /// Id of the export operation.
    pub operation_id: u64,
    /// Grant or abort.
    #[serde(flatten)]
    pub decision: MigrationDecision,
}

/// Begin a closed import of an independent cluster's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginImport {
    /// Identity shared by all retries of this request.
    pub request_id: ClusterRequestId,
    /// Membership revision on which the request is based.
    pub expected_revision: u64,
    /// Identity of the migration the source began.
    pub migration_id: MigrationId,
    /// Attempt the source began.
    pub generation: u64,
    /// The source cluster.
    pub source_cluster: ClusterUid,
    /// Digest of the transfer manifest.
    pub manifest: MigrationDigest,
    /// Verification key for this import.
    pub verification_key: MigrationDigest,
}

/// Record the target root of a closed import.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrepareImport {
    /// Identity shared by all retries of this request.
    pub request_id: ClusterRequestId,
    /// Membership revision on which the request is based.
    pub expected_revision: u64,
    /// Id of the import operation.
    pub operation_id: u64,
    /// Root recomputed from native readback.
    pub target_root: MigrationDigest,
}

/// Open a prepared import to application traffic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenImport {
    /// Identity shared by all retries of this request.
    pub request_id: ClusterRequestId,
    /// Membership revision on which the request is based.
    pub expected_revision: u64,
    /// Id of the import operation.
    pub operation_id: u64,
    /// Digest of the archived grant evidence.
    pub evidence: MigrationDigest,
    /// Authorization signed by the supervisor.
    pub signature: MigrationSignature,
}

/// The supervisor's authorization for one prepared import.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationOpening {
    /// Transfer identity chosen at capture.
    pub migration_id: MigrationId,
    /// Attempt recorded in the import.
    pub generation: u64,
    /// Lifetime of the exporting cluster.
    pub source_cluster: ClusterUid,
    /// Lifetime of the importing cluster.
    pub target_cluster: ClusterUid,
    /// Digest supplied when the import began.
    pub manifest: MigrationDigest,
    /// Destination operation that installed the catalog.
    pub operation_id: u64,
    /// Digest recomputed by the importer from native readback.
    pub target_root: MigrationDigest,
    /// Digest of all retained partition ranges from the sealed source.
    pub fence_root: MigrationDigest,
    /// Digest of the committed grant verified by the supervisor.
    pub evidence: MigrationDigest,
}

impl MigrationOpening {
    /// Statement used solely to close a destination generation after a certified abort.
    #[must_use]
    pub fn revocation(
        migration_id: MigrationId,
        generation: u64,
        source_cluster: ClusterUid,
        target_cluster: ClusterUid,
        operation_id: u64,
        manifest: MigrationDigest,
    ) -> Self {
        Self {
            migration_id,
            generation,
            source_cluster,
            target_cluster,
            operation_id,
            manifest,
            target_root: [0; 32].into(),
            fence_root: [0; 32].into(),
            evidence: [0; 32].into(),
        }
    }

    /// Bind each packed namespace to the first retained offset and exclusive end, in canonical order.
    #[must_use]
    pub fn fence_root(ranges: impl IntoIterator<Item = (u64, u64, u64)>) -> MigrationDigest {
        let mut ranges: Vec<_> = ranges.into_iter().collect();
        ranges.sort_unstable();
        let mut digest = blake3::Hasher::new_derive_key("apache.iggy import fence ranges v1");
        for (namespace, start, end) in ranges {
            let _: &mut blake3::Hasher = digest
                .update(&namespace.to_le_bytes())
                .update(&start.to_le_bytes())
                .update(&end.to_le_bytes());
        }
        (*digest.finalize().as_bytes()).into()
    }

    /// Derive the public key for a single transfer.
    ///
    /// # Errors
    /// Returns `InvalidConfiguration` for an unusable seed.
    pub fn verification_key(seed: &[u8; 32]) -> Result<MigrationDigest, IggyError> {
        let bytes: [u8; 32] = Self::key(seed)?
            .public_key()
            .as_ref()
            .try_into()
            .map_err(|_| IggyError::InvalidConfiguration)?;
        Ok(bytes.into())
    }

    /// Authorize opening after archiving the grant certificate.
    ///
    /// # Errors
    /// Returns `InvalidConfiguration` for an unusable seed, a zero cluster UID or identical source and target UIDs.
    pub fn sign(&self, seed: &[u8; 32]) -> Result<MigrationSignature, IggyError> {
        if !self.distinct_clusters() {
            return Err(IggyError::InvalidConfiguration);
        }
        let signature = Self::key(seed)?.sign(&self.statement());
        signature
            .as_ref()
            .try_into()
            .map(MigrationSignature)
            .map_err(|_| IggyError::InvalidConfiguration)
    }

    /// Verify the supervisor's authorization against the key stored at import creation.
    #[must_use]
    pub fn verify(&self, key: MigrationDigest, signature: MigrationSignature) -> bool {
        self.distinct_clusters()
            && !key.is_zero()
            && UnparsedPublicKey::new(&ED25519, key.as_bytes())
                .verify(&self.statement(), &signature.0)
                .is_ok()
    }

    fn key(seed: &[u8; 32]) -> Result<Ed25519KeyPair, IggyError> {
        if *seed == [0; 32] {
            return Err(IggyError::InvalidConfiguration);
        }
        Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| IggyError::InvalidConfiguration)
    }

    fn distinct_clusters(&self) -> bool {
        u128::from(self.source_cluster) != 0
            && u128::from(self.target_cluster) != 0
            && self.source_cluster != self.target_cluster
    }

    fn statement(&self) -> Vec<u8> {
        [
            b"apache.iggy migration opening v1".as_slice(),
            &u128::from(self.migration_id).to_le_bytes(),
            &self.generation.to_le_bytes(),
            &u128::from(self.source_cluster).to_le_bytes(),
            &u128::from(self.target_cluster).to_le_bytes(),
            self.manifest.as_bytes(),
            &self.operation_id.to_le_bytes(),
            self.target_root.as_bytes(),
            self.fence_root.as_bytes(),
            self.evidence.as_bytes(),
        ]
        .concat()
    }
}

/// Ed25519 signature encoded as 128 hex characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct MigrationSignature([u8; 64]);

impl MigrationSignature {
    /// Bind the source operation and the prepared destination to their exact transfer.
    ///
    /// # Errors
    /// Refuses a zero seed or an invalid transfer identity.
    pub fn sign_preparation(
        seed: &[u8; 32],
        transfer: &MigrationOpening,
    ) -> Result<Self, IggyError> {
        if !transfer.distinct_clusters() {
            return Err(IggyError::InvalidConfiguration);
        }
        let signature = MigrationOpening::key(seed)?.sign(&Self::preparation(transfer));
        signature
            .as_ref()
            .try_into()
            .map(Self)
            .map_err(|_| IggyError::InvalidConfiguration)
    }

    /// Check the preparation separately from permission to open an import.
    #[must_use]
    pub fn verifies_preparation(&self, key: MigrationDigest, transfer: &MigrationOpening) -> bool {
        transfer.distinct_clusters()
            && !key.is_zero()
            && UnparsedPublicKey::new(&ED25519, key.as_bytes())
                .verify(&Self::preparation(transfer), &self.0)
                .is_ok()
    }

    fn preparation(transfer: &MigrationOpening) -> Vec<u8> {
        [
            b"apache.iggy destination preparation v1".as_slice(),
            &transfer.statement(),
        ]
        .concat()
    }
}

impl From<[u8; 64]> for MigrationSignature {
    fn from(bytes: [u8; 64]) -> Self {
        Self(bytes)
    }
}

impl From<MigrationSignature> for [u8; 64] {
    fn from(signature: MigrationSignature) -> Self {
        signature.0
    }
}

impl From<MigrationSignature> for String {
    fn from(signature: MigrationSignature) -> Self {
        hex(&signature.0)
    }
}

impl TryFrom<String> for MigrationSignature {
    type Error = IggyError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl Display for MigrationSignature {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&hex(&self.0))
    }
}

impl FromStr for MigrationSignature {
    type Err = IggyError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut bytes = [0; 64];
        parse_hex(text, &mut bytes)?;
        Ok(Self(bytes))
    }
}

/// Ask the receiving node to attest the decision of an export it applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttestMigration {
    /// Id of the export operation.
    pub operation_id: u64,
    /// Fresh nonzero challenge of the verifier.
    pub challenge: MigrationDigest,
}

/// What one node applied for an export decision, keyed under its own
/// attestation key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationAttestation {
    /// Id of the export operation.
    pub operation_id: u64,
    /// Slot of the answering node.
    pub node_id: ClusterNodeId,
    /// Disk of the answering node.
    pub storage_incarnation: StorageIncarnation,
    /// Boot identity of the answering process.
    #[serde(with = "u128_text")]
    pub boot: u128,
    /// Metadata op that committed the decision.
    pub decision_op: u64,
    /// Checksum of the decision prepare.
    #[serde(with = "u128_text")]
    pub decision_checksum: u128,
    /// Metadata configuration epoch the node runs when it answers.
    pub configuration_epoch: u64,
    /// Digest of the decision record.
    pub decision_digest: MigrationDigest,
    /// The verifier's challenge.
    pub challenge: MigrationDigest,
    /// Keyed BLAKE3 over the canonical encoding of every field above.
    pub mac: MigrationDigest,
}

/// Where a migration export or import stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, StrumDisplay, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ClusterMigrationPhase {
    /// The catalog is frozen and application traffic continues.
    Capturing,
    /// Application admission is closed and the partitions seal.
    Sealing,
    /// Every frozen partition reported a durable seal.
    Sealed,
    /// The destination received authority.
    Granted,
    /// The export aborted and the partitions unseal.
    Aborting,
    /// Every frozen partition unsealed after the abort.
    Aborted,
    /// An import installs state, closed to applications.
    Closed,
    /// The import recorded its target root.
    Prepared,
    /// The import opened to applications.
    Opened,
}

/// Progress, digests and decision of a migration export or import.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMigrationStatus {
    /// Identity of the migration.
    pub migration_id: MigrationId,
    /// Attempt of the migration.
    pub generation: u64,
    /// Destination of an export or source of an import.
    pub peer_cluster: ClusterUid,
    /// Where the operation stands.
    pub phase: ClusterMigrationPhase,
    /// Catalog revision the export froze, zero for an import.
    pub catalog_revision: u64,
    /// Partition groups in the frozen inventory.
    pub groups_total: u64,
    /// Groups with every durable seal receipt.
    pub groups_sealed: u64,
    /// Groups that unsealed after an abort.
    pub groups_unsealed: u64,
    /// Seal receipts the frozen inventory needs.
    pub receipts_total: u64,
    /// Seal receipts recorded.
    pub receipts_present: u64,
    /// Final manifest of an export, zero until sealed. Transfer manifest of an import.
    pub manifest: MigrationDigest,
    /// Target root of a grant or a prepared import, zero when none.
    pub target_root: MigrationDigest,
    /// Evidence of a grant or an opened import, zero when none.
    pub evidence: MigrationDigest,
    /// The committed decision of an export.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<ClusterMigrationDecision>,
    /// The participant whose receipt is outstanding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocker: Option<ClusterMigrationBlocker>,
}

/// The committed decision of an export.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMigrationDecision {
    /// Whether the export granted. Otherwise it aborted.
    pub grant: bool,
    /// Metadata op that committed the decision.
    pub op: u64,
    /// Checksum of the decision prepare.
    #[serde(with = "u128_text")]
    pub checksum: u128,
    /// Digest of the decision record.
    pub digest: MigrationDigest,
}

/// A participant receipt a migration waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMigrationBlocker {
    /// Why the participant cannot finish the export.
    pub reason: ClusterMigrationBlockerReason,
    /// Partition group of the participant.
    pub namespace: u64,
    /// Creation revision of the group.
    pub incarnation: u64,
    /// Frozen configuration epoch of the group.
    pub configuration_epoch: u64,
    /// Slot of the participant.
    pub node_id: ClusterNodeId,
    /// Disk bound to the slot.
    pub storage_incarnation: StorageIncarnation,
}

/// The receipt a migration participant owes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterMigrationBlockerReason {
    /// A durable seal receipt.
    Seal,
    /// The unseal of the group after an abort.
    Unseal,
    /// Producer history on this copy cannot cross the migration.
    ProducerState,
    /// Participants reported conflicting retained offset ranges for the same seal.
    RangeConflict,
    /// A reason added by a newer HTTP server. Binary decoding refuses unrecognized codes.
    #[serde(other)]
    Unknown,
}

impl From<&BeginMigration> for ManageClusterRequest {
    fn from(request: &BeginMigration) -> Self {
        Self {
            request_id: request.request_id.into(),
            expected_revision: request.expected_revision,
            action: WireClusterAction::BeginMigration {
                verifier: request.verifier.map(Into::into),
                migration_id: request.migration_id.into(),
                generation: request.generation,
                target_cluster: request.target_cluster.into(),
            },
        }
    }
}

impl From<&SealMigration> for ManageClusterRequest {
    fn from(request: &SealMigration) -> Self {
        Self {
            request_id: request.request_id.into(),
            expected_revision: request.expected_revision,
            action: WireClusterAction::SealMigration {
                deadline_us: request.deadline_us,
                operation_id: request.operation_id,
            },
        }
    }
}

impl From<&DecideMigration> for ManageClusterRequest {
    fn from(request: &DecideMigration) -> Self {
        Self {
            request_id: request.request_id.into(),
            expected_revision: request.expected_revision,
            action: WireClusterAction::DecideMigration {
                proof: request.proof.map(Into::into),
                operation_id: request.operation_id,
                decision: WireMigrationDecision::from(request.decision),
            },
        }
    }
}

impl From<MigrationDecision> for WireMigrationDecision {
    fn from(decision: MigrationDecision) -> Self {
        match decision {
            MigrationDecision::Grant {
                evidence,
                final_manifest,
                target_root,
            } => Self::Grant {
                evidence: evidence.into(),
                final_manifest: final_manifest.into(),
                target_root: target_root.into(),
            },
            MigrationDecision::Abort => Self::Abort,
        }
    }
}

impl From<&BeginImport> for ManageClusterRequest {
    fn from(request: &BeginImport) -> Self {
        Self {
            request_id: request.request_id.into(),
            expected_revision: request.expected_revision,
            action: WireClusterAction::BeginImport {
                migration_id: request.migration_id.into(),
                generation: request.generation,
                source_cluster: request.source_cluster.into(),
                manifest: request.manifest.into(),
                verification_key: request.verification_key.into(),
            },
        }
    }
}

impl From<&PrepareImport> for ManageClusterRequest {
    fn from(request: &PrepareImport) -> Self {
        Self {
            request_id: request.request_id.into(),
            expected_revision: request.expected_revision,
            action: WireClusterAction::PrepareImport {
                operation_id: request.operation_id,
                target_root: request.target_root.into(),
            },
        }
    }
}

impl From<&OpenImport> for ManageClusterRequest {
    fn from(request: &OpenImport) -> Self {
        Self {
            request_id: request.request_id.into(),
            expected_revision: request.expected_revision,
            action: WireClusterAction::OpenImport {
                operation_id: request.operation_id,
                evidence: request.evidence.into(),
                signature: request.signature.into(),
            },
        }
    }
}

impl From<&AttestMigration> for AttestMigrationRequest {
    fn from(request: &AttestMigration) -> Self {
        Self {
            operation_id: request.operation_id,
            challenge: request.challenge.into(),
        }
    }
}

impl MigrationAttestation {
    /// Check that the selected node answered this challenge for this operation.
    ///
    /// # Errors
    /// Returns an error for an unbound disk, a zero decision op or a mismatched node, operation or challenge.
    pub fn checked(
        self,
        node: ClusterNodeId,
        request: &AttestMigration,
    ) -> Result<Self, IggyError> {
        if self.decision_op == 0 || !self.storage_incarnation.is_bound() {
            return Err(IggyError::ClusterAttestationMismatch);
        }
        if self.node_id != node {
            tracing::warn!(
                requested_node = u8::from(node),
                answering_node = u8::from(self.node_id),
                "migration attestation came from another node"
            );
            return Err(IggyError::InvalidIdentifier);
        }
        if self.operation_id != request.operation_id || self.challenge != request.challenge {
            tracing::warn!(
                requested_operation_id = request.operation_id,
                answering_operation_id = self.operation_id,
                challenge_matches = self.challenge == request.challenge,
                "migration attestation does not match the request"
            );
            return Err(IggyError::ClusterAttestationMismatch);
        }
        Ok(self)
    }
}

impl TryFrom<MigrationAttestationResponse> for MigrationAttestation {
    type Error = IggyError;

    fn try_from(response: MigrationAttestationResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            operation_id: response.operation_id,
            node_id: ClusterNodeId::try_from(response.slot)?,
            storage_incarnation: StorageIncarnation::from(response.disk),
            boot: response.boot,
            decision_op: response.decision_op,
            decision_checksum: response.decision_checksum,
            configuration_epoch: response.configuration_epoch,
            decision_digest: response.decision_digest.into(),
            challenge: response.challenge.into(),
            mac: response.mac.into(),
        })
    }
}

impl From<MigrationAttestation> for MigrationAttestationResponse {
    fn from(attestation: MigrationAttestation) -> Self {
        Self {
            operation_id: attestation.operation_id,
            slot: attestation.node_id.into(),
            disk: attestation.storage_incarnation.into(),
            boot: attestation.boot,
            decision_op: attestation.decision_op,
            decision_checksum: attestation.decision_checksum,
            configuration_epoch: attestation.configuration_epoch,
            decision_digest: attestation.decision_digest.into(),
            challenge: attestation.challenge.into(),
            mac: attestation.mac.into(),
        }
    }
}

impl TryFrom<WireMigrationStatus> for ClusterMigrationStatus {
    type Error = IggyError;

    fn try_from(status: WireMigrationStatus) -> Result<Self, Self::Error> {
        let blocker = status
            .blocker
            .map(|blocker| {
                Ok::<_, IggyError>(ClusterMigrationBlocker {
                    reason: match blocker.reason {
                        WireMigrationBlockerReason::Seal => ClusterMigrationBlockerReason::Seal,
                        WireMigrationBlockerReason::Unseal => ClusterMigrationBlockerReason::Unseal,
                        WireMigrationBlockerReason::ProducerState => {
                            ClusterMigrationBlockerReason::ProducerState
                        }
                        WireMigrationBlockerReason::RangeConflict => {
                            ClusterMigrationBlockerReason::RangeConflict
                        }
                    },
                    namespace: blocker.namespace,
                    incarnation: blocker.incarnation,
                    configuration_epoch: blocker.configuration_epoch,
                    node_id: ClusterNodeId::try_from(blocker.node_id)?,
                    storage_incarnation: StorageIncarnation::from(blocker.disk),
                })
            })
            .transpose()?;
        Ok(Self {
            migration_id: MigrationId::try_from(status.migration_id)?,
            generation: status.generation,
            peer_cluster: ClusterUid::from(status.peer_cluster),
            phase: ClusterMigrationPhase::from(status.phase),
            catalog_revision: status.catalog_revision,
            groups_total: status.groups_total,
            groups_sealed: status.groups_sealed,
            groups_unsealed: status.groups_unsealed,
            receipts_total: status.receipts_total,
            receipts_present: status.receipts_present,
            manifest: status.manifest.into(),
            target_root: status.target_root.into(),
            evidence: status.evidence.into(),
            decision: status.decision.map(|decision| ClusterMigrationDecision {
                grant: decision.grant,
                op: decision.op,
                checksum: decision.checksum,
                digest: decision.digest.into(),
            }),
            blocker,
        })
    }
}

impl From<WireMigrationPhase> for ClusterMigrationPhase {
    fn from(phase: WireMigrationPhase) -> Self {
        match phase {
            WireMigrationPhase::Capturing => Self::Capturing,
            WireMigrationPhase::Sealing => Self::Sealing,
            WireMigrationPhase::Sealed => Self::Sealed,
            WireMigrationPhase::Granted => Self::Granted,
            WireMigrationPhase::Aborting => Self::Aborting,
            WireMigrationPhase::Aborted => Self::Aborted,
            WireMigrationPhase::Closed => Self::Closed,
            WireMigrationPhase::Prepared => Self::Prepared,
            WireMigrationPhase::Opened => Self::Opened,
        }
    }
}

/// A `u128` as 32 hex characters, which no JSON number reader rounds.
mod u128_text {
    use crate::types::cluster::storage_incarnation::parse_hex_u128;
    use serde::de::Error as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(value: &u128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{value:032x}"))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<u128, D::Error> {
        let text = String::deserialize(deserializer)?;
        parse_hex_u128(&text).ok_or_else(|| D::Error::custom("expected 32 hex characters"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_signature_when_parsing_hex_should_require_exactly_64_bytes() {
        let signature = MigrationSignature::from([0xab; 64]);
        let text = signature.to_string();
        assert_eq!(text, "ab".repeat(64));
        assert_eq!(text.parse::<MigrationSignature>(), Ok(signature));
        for malformed in [text[..126].to_owned(), format!("{text}00"), "gz".repeat(64)] {
            assert_eq!(
                malformed.parse::<MigrationSignature>(),
                Err(IggyError::InvalidFormat)
            );
        }
        assert_eq!(
            "0".repeat(32).parse::<MigrationId>(),
            Err(IggyError::InvalidFormat)
        );
    }

    #[test]
    fn given_an_opening_when_round_tripping_http_should_bind_every_identity_field() {
        let seed = [6; 32];
        let key = MigrationOpening::verification_key(&seed).expect("verification key");
        let statement = MigrationOpening {
            migration_id: MigrationId::try_from(9).expect("migration"),
            generation: 1,
            source_cluster: 7u128.into(),
            target_cluster: 8u128.into(),
            manifest: [5; 32].into(),
            operation_id: 3,
            target_root: [4; 32].into(),
            fence_root: MigrationOpening::fence_root([(0, 1, 5)]),
            evidence: [2; 32].into(),
        };
        let request = OpenImport {
            request_id: ClusterRequestId::try_from(4).expect("request"),
            expected_revision: 20,
            operation_id: statement.operation_id,
            evidence: statement.evidence,
            signature: statement.sign(&seed).expect("opening"),
        };
        let json = serde_json::to_string(&request).expect("serialize");
        let decoded: OpenImport = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(decoded, request);
        assert_eq!(
            hex::encode(statement.statement()),
            "6170616368652e69676779206d6967726174696f6e206f70656e696e6720763109000000000000000000000000000000010000000000000007000000000000000000000000000000080000000000000000000000000000000505050505050505050505050505050505050505050505050505050505050505030000000000000004040404040404040404040404040404040404040404040404040404040404049d1f6a0b3e18f05a2fa84366b7959698b02c3b16afeda41c2121f579ab5d41610202020202020202020202020202020202020202020202020202020202020202"
        );
        assert!(statement.verify(key, decoded.signature));
        assert!(!statement.verify(
            MigrationOpening::verification_key(&[7; 32]).unwrap(),
            decoded.signature
        ));
        assert!(!statement.verify(key, [0; 64].into()));
        for target in [0u128, 7] {
            let invalid = MigrationOpening {
                target_cluster: target.into(),
                ..statement
            };
            assert!(invalid.sign(&seed).is_err());
            assert!(!invalid.verify(key, decoded.signature));
        }
        for other in [
            MigrationOpening {
                target_cluster: 12u128.into(),
                ..statement
            },
            MigrationOpening {
                manifest: [6; 32].into(),
                ..statement
            },
            MigrationOpening {
                target_root: [6; 32].into(),
                ..statement
            },
            MigrationOpening {
                evidence: [6; 32].into(),
                ..statement
            },
            MigrationOpening {
                fence_root: MigrationOpening::fence_root([(0, 2, 5)]),
                ..statement
            },
            MigrationOpening {
                fence_root: MigrationOpening::fence_root([(0, 1, 4)]),
                ..statement
            },
            MigrationOpening {
                migration_id: MigrationId::try_from(10).expect("migration"),
                ..statement
            },
            MigrationOpening {
                generation: 2,
                ..statement
            },
            MigrationOpening {
                source_cluster: 11u128.into(),
                ..statement
            },
            MigrationOpening {
                operation_id: 5,
                ..statement
            },
        ] {
            assert!(!other.verify(key, decoded.signature));
        }
        let truncated = json.replace(&String::from(request.signature), &"42".repeat(63));
        assert!(serde_json::from_str::<OpenImport>(&truncated).is_err());
    }

    #[test]
    fn given_a_grant_over_http_when_serializing_should_write_hex_digests_and_the_decision_tag() {
        let request = DecideMigration {
            proof: None,
            request_id: ClusterRequestId::try_from(7).expect("request id"),
            expected_revision: 9,
            operation_id: 11,
            decision: MigrationDecision::Grant {
                evidence: MigrationDigest::from([1; MIGRATION_DIGEST_LEN]),
                final_manifest: MigrationDigest::from([2; MIGRATION_DIGEST_LEN]),
                target_root: MigrationDigest::from([3; MIGRATION_DIGEST_LEN]),
            },
        };
        let json = serde_json::to_string(&request).expect("serialize");
        assert!(json.contains(r#""decision":"grant""#), "{json}");
        assert!(json.contains(&"01".repeat(MIGRATION_DIGEST_LEN)), "{json}");
        assert_eq!(
            serde_json::from_str::<DecideMigration>(&json).expect("deserialize"),
            request
        );
        let abort = DecideMigration {
            decision: MigrationDecision::Abort,
            ..request
        };
        let abort_json = serde_json::to_string(&abort).expect("serialize");
        assert!(
            abort_json.ends_with(r#""decision":"abort"}"#),
            "{abort_json}"
        );
        assert_eq!(
            serde_json::from_str::<DecideMigration>(&abort_json).expect("deserialize"),
            abort
        );
    }

    #[test]
    fn given_a_short_or_zero_identity_when_parsing_should_refuse() {
        assert!("00".parse::<MigrationDigest>().is_err());
        assert!(
            "0".repeat(32).parse::<MigrationId>().is_err(),
            "a migration id is never zero"
        );
        assert_eq!(
            format!("{:032x}", 5).parse::<MigrationId>(),
            MigrationId::try_from(5)
        );
    }
}
