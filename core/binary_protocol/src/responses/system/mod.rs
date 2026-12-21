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

/// `DescribeOptions`, code 13: the option catalog of a resource scope.
pub mod describe_options;
/// `GetClusterIdentity`, code 19: the name, geo origin and change log id of the cluster.
pub mod get_cluster_identity;
/// `GetClusterMetadata`, code 12: the configured roster.
pub mod get_cluster_metadata;
/// `GetMe`, code 20: the client of this connection.
pub mod get_me;
/// `GetMetadataChanges`, code 17: a page of the metadata change log or of current state.
pub mod get_metadata_changes;
/// `GetNodeRacks`, code 24: the rack of each node that has one.
pub mod get_node_racks;
/// `GetSnapshot`, code 11: a diagnostic snapshot archive.
pub mod get_snapshot;
/// `GetStats`, code 10: process, host and resource statistics of the server.
pub mod get_stats;
mod ping;
mod update_resource;

pub use super::EmptyResponse;
pub use describe_options::{DescribeOptionsResponse, OptionDescriptor};
pub use get_cluster_identity::{ClusterIdentityResponse, PeerIdentityResponse};
pub use get_cluster_metadata::{ClusterMetadataResponse, ClusterNodeResponse};
pub use get_me::GetMeResponse;
pub use get_metadata_changes::{
    GetMetadataChangesResponse, WireMetadataChangeRecord, WireMetadataItem,
};
pub use get_node_racks::{NodeRackResponse, NodeRacksResponse};
pub use get_snapshot::GetSnapshotResponse;
pub use get_stats::StatsResponse;
pub use ping::PingResponse;
pub use update_resource::UpdateResourceResponse;
