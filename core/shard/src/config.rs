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

//! Runtime tunables for the shard-0 coordinator.
//!
//! The serde-facing section lives in `core/configs` as
//! `[cluster.coordinator]` (`ClusterCoordinatorConfig`); the server's
//! bootstrap converts it into this domain type. The split exists because
//! `configs` and `shard` share no dependency edge.

/// Tunables for [`crate::coordinator::ShardZeroCoordinator`].
///
/// Replica links are placed by `message_bus::LinkLayout`, not here.
#[derive(Debug, Clone, Default)]
pub struct CoordinatorConfig {
    /// When `total_shards > 1`, exclude shard 0 from client placement.
    /// By default every shard is eligible for delegated sockets.
    pub skip_shard_zero_for_clients: bool,
}

/// Owner-local deferred poll limits. Running reads retain their byte reservation
/// until I/O and completion delivery end, even if their caller disconnects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeferredPollConfig {
    /// Longest wait of a deferred poll or readiness wait, in microseconds. A
    /// longer requested wait is cut to it.
    pub max_wait_us: u64,
    /// Deferred polls and readiness waits parked on the shard. A request
    /// above it is refused with `DeferredPollCapacityExceeded`.
    pub max_pending: usize,
    /// The part of `max_pending` that one session holds, or one user for an
    /// HTTP request without a session.
    pub max_pending_per_session: usize,
    /// Most bytes that one deferred disk read reserves, and the reply limit
    /// of a deferred poll, in bytes.
    pub max_read_bytes: usize,
    /// Most bytes that all deferred disk reads of the shard reserve together.
    /// A read that finds no room waits for it.
    pub max_inflight_bytes: usize,
}

/// The defaults of `core/server/config.toml`. A server boot test pins that the two match.
impl Default for DeferredPollConfig {
    fn default() -> Self {
        Self {
            max_wait_us: 30_000_000,
            max_pending: 1024,
            max_pending_per_session: 64,
            max_read_bytes: 16 * 1024 * 1024,
            max_inflight_bytes: 64 * 1024 * 1024,
        }
    }
}
