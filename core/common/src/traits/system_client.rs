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

use crate::{
    ClientInfo, ClientInfoDetails, IggyError, MetadataChanges, MetadataChangesQuery,
    NonZeroIggyDuration, OptionSpec, OptionsScope, Snapshot, SnapshotCompression, Stats,
    SystemSnapshotType,
};
use async_trait::async_trait;

/// This trait defines the methods to interact with the system module.
#[async_trait]
#[whichever::dispatchable]
pub trait SystemClient {
    /// Get the stats of the system such as PID, memory usage, streams count etc.
    ///
    /// Authentication is required, and the permission to read the server info.
    async fn get_stats(&self) -> Result<Stats, IggyError>;
    /// Get the info about the currently connected client (not to be confused with the user).
    ///
    /// Authentication is required.
    async fn get_me(&self) -> Result<ClientInfoDetails, IggyError>;
    /// Get the info about a specific client by unique ID (not to be confused with the user).
    ///
    /// Authentication is required, and the permission to read the server info.
    async fn get_client(&self, client_id: u32) -> Result<Option<ClientInfoDetails>, IggyError>;
    /// Get the info about all the currently connected clients (not to be confused with the users).
    ///
    /// Authentication is required, and the permission to read the server info.
    async fn get_clients(&self) -> Result<Vec<ClientInfo>, IggyError>;
    /// Describe the option catalog for a resource scope: the keys its create
    /// command accepts, their canonical kinds, and this server's current
    /// defaults. Unknown keys are rejected at create, so this is the way to
    /// discover support rather than probing.
    ///
    /// Authentication is required.
    async fn describe_options(&self, scope: OptionsScope) -> Result<Vec<OptionSpec>, IggyError>;
    /// Ping the server to check if it's alive.
    async fn ping(&self) -> Result<(), IggyError>;
    /// The interval between the pings that keep the connection alive.
    async fn heartbeat_interval(&self) -> NonZeroIggyDuration;
    /// Re-sync the cached consumer-group assignments from the coordinator.
    ///
    /// Driven off the heartbeat so a member picks up a new generation (e.g. a
    /// partition-count change widened its assignment) without waiting for an
    /// ownership-fence rejection. No-op for transports that resolve
    /// partitioning server-side.
    async fn refresh_consumer_group_assignments(&self) {}
    /// Capture and package the current system state as a snapshot.
    ///
    /// Authentication is required.
    async fn snapshot(
        &self,
        compression: SnapshotCompression,
        snapshot_types: Vec<SystemSnapshotType>,
    ) -> Result<Snapshot, IggyError>;
    /// One page of the node's metadata change log, or of the current state
    /// to rebuild from. Requires root or the global `manage_servers`
    /// permission. Keep the returned `next` cursor and send it back to
    /// continue.
    async fn get_metadata_changes(
        &self,
        query: &MetadataChangesQuery,
    ) -> Result<MetadataChanges, IggyError>;
}
