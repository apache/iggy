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

/// Link-local release activation readiness challenges and replies.
pub mod activation_readiness;
/// `AttestMigration`, code 703: the receiving node attests an applied export decision.
pub mod attest_migration;
/// `BindClusterNode`, operation 78: binds the disk of a joining node to its admission. Only
/// the seed that verified the node's grant proposes it.
pub mod bind_cluster_node;
/// `GetClusterMembers`, code 700: one page of the cluster nodes.
pub mod get_cluster_members;
/// `GetClusterOperation`, code 701: one cluster operation with a page of its group progress.
pub mod get_cluster_operation;
/// One step of the catalog a migration import installs at the source's ids.
pub mod import_catalog;
/// `ImportPartition`, code 704: one step of a migration import for one partition.
pub mod import_partition;
/// `ManageCluster`, code 702 and operation 152: admit a node or cancel an admission.
pub mod manage_cluster;
/// `ManageClusterResolved`, operation 77: a `ManageCluster` request with the static roster
/// that the metadata primary knew. No client sends it.
pub mod manage_cluster_resolved;
/// Replica reports used to advance a cluster operation.
pub mod report_cluster_transition;

pub use crate::primitives::cluster::MIGRATION_DIGEST_SIZE;
pub use activation_readiness::WireActivationReadiness;
pub use attest_migration::AttestMigrationRequest;
pub use bind_cluster_node::BindClusterNodeRequest;
pub use get_cluster_members::GetClusterMembersRequest;
pub use get_cluster_operation::{GetClusterOperationRequest, WireClusterOperationSelector};
pub use import_catalog::{
    WireImportCatalog, WireImportConsumerGroup, WireImportConsumerGroups, WireImportStep,
    WireImportStream, WireImportTopic, WireImportUser, WireImportUsers,
};
pub use import_partition::{
    ImportPartitionRequest, ImportPartitionResponse, WireImportPartitionStep, WireImportedBatches,
    WireImportedMessage, WireStoredOffset, WireStoredOffsets,
};
pub use manage_cluster::{
    ManageClusterRequest, WireAdmitNode, WireClusterAction, WireMigrationDecision,
    WireMovePartition, WirePromoteMetadataVoters,
};
pub use manage_cluster_resolved::ManageClusterResolvedRequest;
pub use report_cluster_transition::{
    ReportClusterTransitionRequest, WirePlacementStep, WireStoreDuty,
};
