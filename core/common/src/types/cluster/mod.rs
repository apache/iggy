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

/// The longest join grant an admission may carry, in microseconds: one week
/// past the time the admission is prepared. The metadata group refuses a
/// later `expires_at`.
pub const MAX_ADMISSION_TTL_US: u64 = 7 * 24 * 60 * 60 * 1_000_000;

mod address;
mod identity;
mod join_grant;
mod members;
mod metadata;
mod migration;
mod node;
mod node_id;
mod operation;
mod role;
mod status;
mod storage_incarnation;
mod transport_endpoints;

pub use address::{
    AdvertisedAddress, AdvertisedAddressError, MAX_HOSTNAME_LEN, ReplicaEndpoint,
    ReplicaEndpointError,
};
pub use identity::{ClusterIdentity, ClusterUid};
pub use join_grant::{JoinGrantSecret, JoinGrantVerifier};
pub use members::{
    ClusterCommittedRole, ClusterMember, ClusterMemberIntent, ClusterMembers, ClusterNodeEndpoint,
    ClusterObservation, ClusterObserverRole, ClusterReachability, MemberObservation,
};
pub use metadata::ClusterMetadata;
pub use migration::{
    AttestMigration, BeginImport, BeginMigration, ClusterMigrationBlocker,
    ClusterMigrationBlockerReason, ClusterMigrationDecision, ClusterMigrationPhase,
    ClusterMigrationStatus, DecideMigration, MIGRATION_DIGEST_LEN, MigrationAttestation,
    MigrationDecision, MigrationDigest, MigrationId, MigrationOpening, MigrationSignature,
    OpenImport, PrepareImport, SealMigration,
};
pub use node::ClusterNode;
pub use node_id::ClusterNodeId;
/// Earlier name for the cancellation request, retained for existing callers.
#[deprecated(since = "0.12.1-edge.6", note = "use CancelClusterOperation")]
pub type CancelClusterAdmission = CancelClusterOperation;
pub use operation::{
    ActivateRelease, AdmitClusterNode, CancelClusterOperation, ClusterActivationBlocker,
    ClusterActivationBlockerReason, ClusterActivationStatus, ClusterGroupActivation,
    ClusterGroupMovePhase, ClusterGroupMovement, ClusterGroupProgress, ClusterMetadataQuorum,
    ClusterMetadataTransition, ClusterMutation, ClusterNodeStop, ClusterOperation,
    ClusterOperationBlocker, ClusterOperationChoice, ClusterOperationKind,
    ClusterOperationSelector, ClusterOperationState, ClusterPlacementPhase, ClusterPlacementStatus,
    ClusterRequestId, ClusterStoreBlocker, EvacuateClusterNode, MaintainClusterNode,
    MoveClusterPartition, PartitionStoreBlocker, PromoteMetadataVoters, RedistributeClusterNodes,
    RemoveMetadataVoter, ReplaceClusterNode,
};
pub use role::ClusterNodeRole;
pub use status::ClusterNodeStatus;
pub use storage_incarnation::{StorageIncarnation, parse_hex_u128};
pub use transport_endpoints::TransportEndpoints;
