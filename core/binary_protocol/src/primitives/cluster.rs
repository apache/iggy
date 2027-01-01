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
use crate::codec::{
    WireDecode, WireEncode, read_array, read_u8, read_u16_le, read_u32_le, read_u64_le,
};
use crate::primitives::identifier::WireName;
use crate::primitives::metadata_changes::{read_wire_name, wire_code_enum};
use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Node ids of a cluster are below this bound.
pub const CLUSTER_NODE_SLOTS: u8 = 32;
const _: () = assert!(CLUSTER_NODE_SLOTS <= 32);
/// The `requested_slot` of an admission that takes the lowest free slot.
pub const ANY_NODE_SLOT: u8 = u8::MAX;
/// Length of a join grant verifier, and of the secret it verifies.
pub const JOIN_GRANT_VERIFIER_SIZE: usize = 32;
/// Bytes of every migration digest on the wire.
pub const MIGRATION_DIGEST_SIZE: usize = 32;
/// `answer_age_us` of a node with no answer in the observed view.
pub const NO_ANSWER_AGE: u64 = u64::MAX;
/// The node of a placement blocker or stop verdict that names none.
pub const NO_NODE: u8 = u8::MAX;

/// A 32-byte digest at `offset`.
///
/// # Errors
/// `UnexpectedEof` when fewer than 32 bytes follow `offset`.
pub(crate) fn read_digest(
    buf: &[u8],
    offset: usize,
) -> Result<[u8; MIGRATION_DIGEST_SIZE], WireError> {
    read_array(buf, offset)
}

/// Reason a partition store check could not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionStoreBlocker {
    /// The node has yet to verify the store root.
    UnverifiedRoot,
    /// A segment required for the move could not be read.
    UnreadableSegment {
        /// Starting offset of the unreadable segment.
        start_offset: u64,
    },
}

impl PartitionStoreBlocker {
    pub(crate) fn put(blocker: Option<Self>, buf: &mut BytesMut) {
        let (kind, offset) = match blocker {
            None => (0, 0),
            Some(Self::UnverifiedRoot) => (1, 0),
            Some(Self::UnreadableSegment { start_offset }) => (2, start_offset),
        };
        buf.put_u8(kind);
        buf.put_u64_le(offset);
    }

    pub(crate) fn read(buf: &[u8], at: usize) -> Result<Option<Self>, WireError> {
        match (read_u8(buf, at)?, read_u64_le(buf, at + 1)?) {
            (0, 0) => Ok(None),
            (1, 0) => Ok(Some(Self::UnverifiedRoot)),
            (2, start_offset) => Ok(Some(Self::UnreadableSegment { start_offset })),
            _ => Err(WireError::Validation(Cow::Borrowed(
                "invalid partition store blocker",
            ))),
        }
    }
}

wire_code_enum! {
    /// The membership a node is meant to have.
    WireMemberIntent {
        /// Code 1: a voting member of the metadata group.
        Voter = 1,
        /// Code 2: a member that receives the metadata log but does not vote.
        Learner = 2,
    }
}

wire_code_enum! {
    /// The membership the metadata group committed for a node.
    WireCommittedRole {
        /// Code 0: not a committed member.
        None = 0,
        /// Code 1: committed as a voter.
        Voter = 1,
        /// Code 2: committed as a learner.
        Learner = 2,
    }
}

wire_code_enum! {
    /// Whether the observer heard from a node in its current view.
    WireReachability {
        /// Code 0: no fresh evidence of the node in the observed metadata view.
        Unknown = 0,
        /// Code 1: fresh evidence of the node in the observed metadata view.
        Reachable = 1,
        /// Code 2: the observer cannot reach the node.
        Unreachable = 2,
    }
}

wire_code_enum! {
    /// The metadata role of the node that made an observation.
    WireObserverRole {
        /// Code 0: the observer reports no metadata role.
        Unknown = 0,
        /// Code 1: the metadata primary, the only observer with fresh peer evidence.
        Primary = 1,
        /// Code 2: a metadata backup. It reports every node but itself as unknown.
        Backup = 2,
        /// Code 3: a learner. It reports every node but itself as unknown.
        Learner = 3,
    }
}

wire_code_enum! {
    /// What a cluster operation does.
    WireClusterOperationKind {
        /// Code 1: admission of a new node, started by a `ManageCluster` `AdmitNode` action.
        Admission = 1,
        /// Move one partition to a new voter set.
        PartitionMove = 8,
        /// Move copies off a node.
        Evacuation = 9,
        /// Redistribute copies among the selected nodes.
        Redistribution = 10,
        /// Move a node's copies to a spare.
        Replacement = 11,
        /// Prepare a node to stop for maintenance.
        Maintenance = 12,
        /// A change of the metadata group's own voters.
        MetadataMembership = 16,
        /// Activation of a release behavior level.
        ReleaseActivation = 18,
        /// Export of this cluster's application state to an independent cluster.
        MigrationExport = 19,
        /// Import of an independent cluster's application state into this cluster.
        MigrationImport = 20,
    }
}

wire_code_enum! {
    /// Where a cluster operation stands.
    WireClusterOperationState {
        /// Admitted, waiting for the joining node to bind its disk.
        Pending = 1,
        /// The joining node bound its disk, which ends the admission.
        Bound = 2,
        /// A `CancelAdmission` action ended the operation before the node bound its disk.
        Cancelled = 3,
        /// The grant expired before the joining node bound its disk.
        Expired = 4,
        /// A move or a placement operation still changes the cluster.
        InProgress = 8,
        /// The operation completed.
        Completed = 9,
        /// The partition was deleted before its move completed.
        Abandoned = 10,
    }
}

wire_code_enum! {
    /// The first thing an operation waits for.
    WireClusterBlocker {
        /// Nothing blocks the operation.
        None = 0,
        /// The joining node has not presented its grant yet.
        AwaitingJoiner = 1,
        /// The grant expired, only a cancellation ends the operation.
        Expired = 2,
        /// No legal destination exists for the named group under its factor
        /// and rack rules.
        NoEligibleDestination = 8,
        /// The step would leave the named group below its failure margin.
        FailureBudget = 9,
        /// Another operation holds the group, or the stop scan needs time or a fresh report and names no node.
        GroupBusy = 10,
        /// The metadata voters have not reached the set the operation needs.
        AwaitingMetadataMembership = 11,
        /// Moves the operation started are still running.
        AwaitingMoves = 12,
        /// The named node has no recorded disk.
        StorageUnknown = 13,
        /// The move history holds no finished move to drop.
        HistoryFull = 14,
        /// The named node still leads partitions.
        PrimaryDuties = 15,
        /// The named voter is unavailable or its partition copy has not been confirmed in sync.
        UnavailableVoter = 16,
        /// Stopping the node breaks the single rack tolerance of the named
        /// group.
        RackLoss = 17,
        /// The node holds the only copy of the named group.
        UniqueRepairSource = 18,
        /// The named node still claims the store root or keeps objects in it.
        StoreDuty = 19,
        /// The configuration epoch cannot be incremented.
        ConfigurationEpochExhausted = 20,
    }
}

wire_code_enum! {
    /// The action of a `ManageCluster` request.
    WireClusterActionKind {
        /// Code 1: admit a new node into a slot, with the verifier of its join grant.
        AdmitNode = 1,
        /// Code 2: cancel a pending admission, named by its operation id.
        CancelAdmission = 2,
        /// Change one partition's voters.
        MovePartition = 3,
        /// Move partition copies away from a node.
        EvacuateNode = 8,
        /// Redistribute partition copies among the named nodes.
        RedistributeNodes = 9,
        /// Replace a node with a spare.
        ReplaceNode = 10,
        /// Open a maintenance window for a node.
        MaintainNode = 11,
        /// Promote learners to metadata voters.
        PromoteMetadataVoters = 16,
        /// Remove a voter from the metadata group.
        RemoveMetadataVoter = 17,
        /// Begin activating a release behavior level.
        ActivateRelease = 18,
        /// Freeze the catalog and begin exporting to an independent cluster.
        BeginMigration = 19,
        /// Close application admission and seal every frozen partition.
        SealMigration = 20,
        /// Commit the grant or the abort of an export.
        DecideMigration = 21,
        /// Open a closed import of an independent cluster's state.
        BeginImport = 22,
        /// Record the target root of a closed import.
        PrepareImport = 23,
        /// Open a prepared import to application traffic.
        OpenImport = 24,
        /// Install one step of the catalog of a closed import.
        ImportCatalog = 25,
        /// Cancel a pending admission, placement, activation, move or metadata transition.
        CancelOperation = 26,
        /// Commit a migration decision under the signed-preparation rule.
        DecideSignedMigration = 27,
        /// Freeze a catalog that retention cannot trim and begin exporting it.
        BeginUntrimmedMigration = 28,
    }
}

wire_code_enum! {
    /// The step of a cluster operation that a `ReportClusterTransition` records.
    WireClusterTransitionKind {
        /// Bind the disk of a static roster node.
        BindStaticDisk = 1,
        /// The last source op committed.
        CutCommitted = 2,
        /// The first target op committed.
        Confirmed = 3,
        /// A former source node released its copy.
        Released = 4,
        /// The source served history to incoming nodes.
        Staged = 5,
        /// Report the result of a partition store check.
        PartitionStoreChecked = 6,
        /// Apply one step of the placement plan.
        AdvancePlacement = 8,
        /// A promoted node stored the metadata authorization.
        MetadataStaged = 16,
        /// The last op of the source metadata configuration committed.
        MetadataCut = 17,
        /// The first op of the target metadata configuration committed.
        MetadataConfirmed = 18,
        /// A node's store responsibilities changed.
        StoreDuty = 24,
        /// Authorize dispatch for a frozen release activation inventory.
        AuthorizeActivation = 25,
        /// Record one participant's durable release activation crossing.
        ActivationCrossed = 26,
        /// Publish the new behavior level after all required crossings.
        FinishActivation = 27,
        /// Order the metadata group's release activation barrier.
        OrderMetadataActivationBarrier = 28,
        /// Release a copy using the bound disk of an epoch-zero source.
        BoundSourceReleased = 29,
        /// Record one participant's durable migration seal of a frozen partition.
        MigrationSealed = 30,
        /// Record a frozen partition's durable migration unseal after an abort.
        MigrationUnsealed = 31,
        /// A frozen participant cannot seal while it holds producer history.
        MigrationProducerState = 32,
        /// The source configuration of a partition move committed an explicit abandonment.
        MoveAbandoned = 33,
        /// Abort an undecided export at its original deadline.
        MigrationExpired = 34,
        /// Release the donors of an abandoned move whose partition is gone.
        AbandonedDonorsReleased = 35,
        /// Drop a closed metadata voter change from a full history.
        MetadataTransitionPruned = 36,
        /// Keep a released disk out of its old slot for good.
        ReleasedDiskRecorded = 37,
        /// Drop the settled objects record of a voter that stays.
        StoreReleaseDropped = 38,
        /// A voter reports the first offset it still retains after local retention.
        RetentionStart = 39,
    }
}

wire_code_enum! {
    /// Where a placement operation stands.
    WirePlacementPhase {
        /// Waiting for the metadata voters to reach a target set.
        AwaitingMetadataMembership = 1,
        /// The coordinator is moving partition copies.
        Moving = 2,
        /// The operation completed.
        Completed = 3,
        /// The placement operation was cancelled.
        Cancelled = 4,
        /// A maintenance window, open until cancelled.
        Maintaining = 5,
    }
}

wire_code_enum! {
    /// Where one group of a placement operation stands.
    WireGroupMovePhase {
        /// Not moving.
        None = 0,
        /// Waiting for the operation to start its move.
        Planned = 1,
        /// The incoming nodes are being prepared.
        Staging = 2,
        /// The last source op committed.
        CutCommitted = 3,
        /// The first target op committed.
        Confirmed = 4,
        /// The operation completed.
        Completed = 5,
        /// The group move ended before completion.
        Abandoned = 6,
    }
}

wire_code_enum! {
    /// What a stop verdict for a node rests on.
    WireNodeStopKind {
        /// The operation gives none.
        None = 0,
        /// A durable result: the node left every group and its disk may go.
        Removed = 1,
        /// A live assessment, valid for the observation it names.
        Assessed = 2,
    }
}

wire_code_enum! {
    /// Where a migration export or import stands.
    WireMigrationPhase {
        /// Code 1: the catalog is frozen and application traffic continues.
        Capturing = 1,
        /// Code 2: application admission is closed and the partitions are sealing.
        Sealing = 2,
        /// Code 3: every frozen partition reported a durable seal.
        Sealed = 3,
        /// Code 4: the destination received authority.
        Granted = 4,
        /// Code 5: the export is aborted and the partitions are unsealing.
        Aborting = 5,
        /// Code 6: every frozen partition unsealed after the abort.
        Aborted = 6,
        /// Code 16: an import is installing state, closed to applications.
        Closed = 16,
        /// Code 17: the import recorded its target root.
        Prepared = 17,
        /// Code 18: the import opened to applications.
        Opened = 18,
    }
}

impl WireClusterActionKind {
    /// Whether this action controls a migration export or import.
    #[must_use]
    pub const fn is_migration(self) -> bool {
        matches!(
            self,
            Self::BeginMigration
                | Self::BeginUntrimmedMigration
                | Self::SealMigration
                | Self::DecideMigration
                | Self::DecideSignedMigration
                | Self::BeginImport
                | Self::PrepareImport
                | Self::OpenImport
                | Self::ImportCatalog
        )
    }
}

impl WireClusterOperationKind {
    /// Whether the operation is a migration export or import.
    #[must_use]
    pub const fn is_migration(self) -> bool {
        matches!(self, Self::MigrationExport | Self::MigrationImport)
    }
}

/// Bits of the choices an operator has on a cluster operation.
pub mod choices {
    /// Cancel the pending operation.
    pub const CANCEL: u8 = 1;
    /// Wait for the operation to make progress.
    pub const WAIT: u8 = 1 << 1;
    /// Add a node to provide another eligible destination.
    pub const ADD_NODE: u8 = 1 << 2;
    /// Restore the unavailable node.
    pub const RESTORE_NODE: u8 = 1 << 3;
    /// Mask of all defined operator choices.
    pub const ALL: u8 = CANCEL | WAIT | ADD_NODE | RESTORE_NODE;
}

/// The addresses of a cluster node. A port of 0 is not served.
///
/// Wire format:
/// `[name:WireName][ip:WireName][tcp:2][quic:2][http:2][websocket:2][replica:2]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireNodeEndpoint {
    /// Node name, 1 to 255 bytes.
    pub name: WireName,
    /// The replica host, a literal IP or DNS name.
    pub ip: WireName,
    /// TCP port for clients.
    pub tcp: u16,
    /// QUIC port for clients.
    pub quic: u16,
    /// HTTP port for clients.
    pub http: u16,
    /// WebSocket port for clients.
    pub websocket: u16,
    /// Replica plane port. An admission refuses 0.
    pub replica: u16,
}

const ENDPOINT_PORTS_SIZE: usize = 5 * 2;

impl WireEncode for WireNodeEndpoint {
    fn encoded_size(&self) -> usize {
        self.name.encoded_size() + self.ip.encoded_size() + ENDPOINT_PORTS_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.name.encode(buf);
        self.ip.encode(buf);
        buf.put_u16_le(self.tcp);
        buf.put_u16_le(self.quic);
        buf.put_u16_le(self.http);
        buf.put_u16_le(self.websocket);
        buf.put_u16_le(self.replica);
    }
}

impl WireDecode for WireNodeEndpoint {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (name, name_size) = WireName::decode(buf)?;
        let (ip, ip_size) = read_wire_name(buf, name_size)?;
        let ports = name_size + ip_size;
        Ok((
            Self {
                name,
                ip,
                tcp: read_u16_le(buf, ports)?,
                quic: read_u16_le(buf, ports + 2)?,
                http: read_u16_le(buf, ports + 4)?,
                websocket: read_u16_le(buf, ports + 6)?,
                replica: read_u16_le(buf, ports + 8)?,
            },
            ports + ENDPOINT_PORTS_SIZE,
        ))
    }
}

/// Who made the observations of a reply, in which view, and when.
///
/// Wire format:
/// `[metadata_view:4][configuration_epoch:8][observer:1][observer_role:1][served_at_us:8]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireClusterObservation {
    /// Metadata view in which the observer made the observations.
    pub metadata_view: u32,
    /// Configuration epoch of the metadata group as the observer knows it.
    pub configuration_epoch: u64,
    /// Node id of the observer, below [`CLUSTER_NODE_SLOTS`]. Decode refuses a larger id.
    pub observer: u8,
    /// Metadata role of the observer. Only the primary holds fresh peer evidence.
    pub observer_role: WireObserverRole,
    /// Realtime of the observer, for display only.
    pub served_at_us: u64,
}

/// Wire size in bytes of a [`WireClusterObservation`].
pub const CLUSTER_OBSERVATION_SIZE: usize = 4 + 8 + 1 + 1 + 8;

impl WireEncode for WireClusterObservation {
    fn encoded_size(&self) -> usize {
        CLUSTER_OBSERVATION_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.metadata_view);
        buf.put_u64_le(self.configuration_epoch);
        buf.put_u8(self.observer);
        buf.put_u8(self.observer_role.as_u8());
        buf.put_u64_le(self.served_at_us);
    }
}

impl WireDecode for WireClusterObservation {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((
            Self {
                metadata_view: read_u32_le(buf, 0)?,
                configuration_epoch: read_u64_le(buf, 4)?,
                observer: check_node_id(read_u8(buf, 12)?, 12)?,
                observer_role: WireObserverRole::from_code(read_u8(buf, 13)?)?,
                served_at_us: read_u64_le(buf, 14)?,
            },
            CLUSTER_OBSERVATION_SIZE,
        ))
    }
}

/// `[len:u8][name]`, with a length of 0 for no name.
pub(crate) fn optional_wire_name_size(name: Option<&WireName>) -> usize {
    name.map_or(1, WireEncode::encoded_size)
}

pub(crate) fn put_optional_name(buf: &mut BytesMut, name: Option<&WireName>) {
    match name {
        None => buf.put_u8(0),
        Some(name) => name.encode(buf),
    }
}

pub(crate) fn read_optional_name(
    buf: &[u8],
    offset: usize,
) -> Result<(Option<WireName>, usize), WireError> {
    if read_u8(buf, offset)? == 0 {
        return Ok((None, 1));
    }
    let (name, consumed) = read_wire_name(buf, offset)?;
    Ok((Some(name), consumed))
}

/// Refuses a node id at or above [`CLUSTER_NODE_SLOTS`].
pub(crate) fn check_node_id(node_id: u8, offset: usize) -> Result<u8, WireError> {
    if node_id >= CLUSTER_NODE_SLOTS {
        return Err(WireError::Validation(Cow::Owned(format!(
            "node id {node_id} at offset {offset} is not below {CLUSTER_NODE_SLOTS}"
        ))));
    }
    Ok(node_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint() -> WireNodeEndpoint {
        WireNodeEndpoint {
            name: WireName::new("n3").unwrap(),
            ip: WireName::new("10.0.0.3").unwrap(),
            tcp: 8090,
            quic: 0,
            http: 3000,
            websocket: 0,
            replica: 8091,
        }
    }

    #[test]
    fn given_an_endpoint_when_encoding_should_pin_the_bytes() {
        let bytes = endpoint().to_bytes();
        let mut expected = vec![2, b'n', b'3', 8];
        expected.extend_from_slice(b"10.0.0.3");
        expected.extend_from_slice(&[0x9a, 0x1f, 0, 0, 0xb8, 0x0b, 0, 0, 0x9b, 0x1f]);
        assert_eq!(&bytes[..], &expected[..]);
        assert_eq!(
            WireNodeEndpoint::decode(&bytes).unwrap(),
            (endpoint(), expected.len())
        );
    }

    #[test]
    fn given_a_truncated_endpoint_when_decoding_should_refuse() {
        let bytes = endpoint().to_bytes();
        for length in 0..bytes.len() {
            assert!(WireNodeEndpoint::decode(&bytes[..length]).is_err());
        }
    }

    #[test]
    fn given_unknown_codes_when_decoding_the_enums_should_refuse() {
        assert!(WireMemberIntent::from_code(0).is_err());
        assert!(WireCommittedRole::from_code(3).is_err());
        assert!(WireReachability::from_code(3).is_err());
        assert_eq!(
            WireObserverRole::from_code(3).expect("learner role"),
            WireObserverRole::Learner
        );
        assert!(WireObserverRole::from_code(4).is_err());
        assert!(WireClusterOperationKind::from_code(0).is_err());
        assert!(WireClusterOperationKind::from_code(13).is_err());
        assert_eq!(
            WireClusterOperationKind::from_code(16).expect("a metadata voter change"),
            WireClusterOperationKind::MetadataMembership
        );
        assert!(WireClusterOperationKind::from_code(15).is_err());
        assert!(WireClusterOperationKind::from_code(17).is_err());
        assert_eq!(
            WireClusterOperationKind::from_code(20).expect("a migration import"),
            WireClusterOperationKind::MigrationImport
        );
        assert!(WireClusterOperationKind::from_code(21).is_err());
        assert!(WireClusterOperationState::from_code(5).is_err());
        assert!(WireClusterOperationState::from_code(11).is_err());
        assert!(WireClusterBlocker::from_code(3).is_err());
        assert_eq!(
            WireClusterBlocker::from_code(20).unwrap(),
            WireClusterBlocker::ConfigurationEpochExhausted
        );
        assert!(WireClusterBlocker::from_code(21).is_err());
        assert!(WireClusterActionKind::from_code(4).is_err());
        assert!(WireClusterActionKind::from_code(12).is_err());
        assert_eq!(
            WireClusterActionKind::from_code(24).expect("an import opening"),
            WireClusterActionKind::OpenImport
        );
        assert_eq!(
            WireClusterActionKind::from_code(25).expect("an imported catalog step"),
            WireClusterActionKind::ImportCatalog
        );
        assert_eq!(
            WireClusterActionKind::from_code(26).expect("an operation cancellation"),
            WireClusterActionKind::CancelOperation
        );
        assert_eq!(
            WireClusterActionKind::from_code(27).expect("a signed migration decision"),
            WireClusterActionKind::DecideSignedMigration
        );
        assert!(WireClusterActionKind::from_code(29).is_err());
        assert!(WireClusterTransitionKind::from_code(0).is_err());
        assert!(WireClusterTransitionKind::from_code(7).is_err());
        assert!(WireClusterTransitionKind::from_code(9).is_err());
        assert_eq!(
            WireClusterTransitionKind::from_code(31).expect("a migration unseal"),
            WireClusterTransitionKind::MigrationUnsealed
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(32).expect("a migration producer blocker"),
            WireClusterTransitionKind::MigrationProducerState
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(33).expect("a move abandonment"),
            WireClusterTransitionKind::MoveAbandoned
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(34).unwrap(),
            WireClusterTransitionKind::MigrationExpired
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(35).expect("an abandoned donor release"),
            WireClusterTransitionKind::AbandonedDonorsReleased
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(36).expect("a pruned voter change"),
            WireClusterTransitionKind::MetadataTransitionPruned
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(37).expect("a released disk"),
            WireClusterTransitionKind::ReleasedDiskRecorded
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(38).expect("a dropped store release"),
            WireClusterTransitionKind::StoreReleaseDropped
        );
        assert_eq!(
            WireClusterTransitionKind::from_code(39).unwrap(),
            WireClusterTransitionKind::RetentionStart
        );
        assert!(WireClusterTransitionKind::from_code(40).is_err());
        assert!(WirePlacementPhase::from_code(0).is_err());
        assert!(WirePlacementPhase::from_code(6).is_err());
        assert!(WireGroupMovePhase::from_code(7).is_err());
        assert!(WireNodeStopKind::from_code(3).is_err());
        assert!(WireMigrationPhase::from_code(0).is_err());
        assert!(WireMigrationPhase::from_code(7).is_err());
        assert_eq!(
            WireMigrationPhase::from_code(18).expect("an opened import"),
            WireMigrationPhase::Opened
        );
        assert!(WireMigrationPhase::from_code(19).is_err());
    }

    #[test]
    fn given_an_observation_when_encoding_should_pin_the_bytes() {
        let observation = WireClusterObservation {
            metadata_view: 2,
            configuration_epoch: 3,
            observer: 1,
            observer_role: WireObserverRole::Primary,
            served_at_us: 4,
        };
        let bytes = observation.to_bytes();
        let mut expected = vec![2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 1, 1, 4];
        expected.extend_from_slice(&[0; 7]);
        assert_eq!(&bytes[..], &expected[..]);
        assert_eq!(
            WireClusterObservation::decode(&bytes).unwrap(),
            (observation, CLUSTER_OBSERVATION_SIZE)
        );
        for length in 0..bytes.len() {
            assert!(WireClusterObservation::decode(&bytes[..length]).is_err());
        }
    }

    #[test]
    fn given_a_node_id_of_32_when_checking_should_refuse() {
        assert_eq!(check_node_id(31, 0).unwrap(), 31);
        assert!(check_node_id(CLUSTER_NODE_SLOTS, 0).is_err());
    }
}
