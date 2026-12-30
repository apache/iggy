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

/// `BindSession`, code 15: authenticates another connection for a retained session.
pub mod bind_session;
/// `DescribeOptions`, code 13: the option catalog of a resource scope.
pub mod describe_options;
/// `FinalizeSession`, operation 70: finalizes ended sessions that the partitions retired. No
/// client sends it.
pub mod finalize_session;
/// `GetClient`, code 21.
pub mod get_client;
/// `GetClients`, code 22.
pub mod get_clients;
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
/// `GetStats`, code 10.
pub mod get_stats;
/// `Ping`, code 1.
pub mod ping;
/// `RetireGeoOrigin`, code 18 and operation 151: stop following a geo peer.
pub mod retire_geo_origin;
/// `RetireSession`, operation 166: a partition barrier that retires ended sessions. No client
/// sends it.
pub mod retire_sessions;
/// `UpdateResource`, code 16 and operation 150: patch the options of a stream, topic or user.
pub mod update_resource;

pub use bind_session::{BindSessionRequest, SessionIdentity};
pub use describe_options::{
    DescribeOptionsRequest, OPTIONS_SCOPE_STREAM, OPTIONS_SCOPE_TOPIC, OPTIONS_SCOPE_USER,
};
pub use finalize_session::{FinalizeSessionRequest, RetirementDebt};
pub use get_client::GetClientRequest;
pub use get_clients::GetClientsRequest;
pub use get_cluster_identity::GetClusterIdentityRequest;
pub use get_cluster_metadata::GetClusterMetadataRequest;
pub use get_me::GetMeRequest;
pub use get_metadata_changes::{GetMetadataChangesRequest, WireMetadataChangeStart};
pub use get_node_racks::GetNodeRacksRequest;
pub use get_snapshot::GetSnapshotRequest;
pub use get_stats::GetStatsRequest;
pub use ping::PingRequest;
pub use retire_geo_origin::RetireGeoOriginRequest;
pub use retire_sessions::{MAX_SESSIONS_PER_RETIREMENT, RetireSessionsRequest};
pub use update_resource::{MAX_RESET_KEYS, ResourceTarget, UpdateResourceRequest, WireResetKeys};
