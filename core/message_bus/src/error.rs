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

use std::io;
use thiserror::Error;

/// Transport-level error for `MessageBus::send_to_*` operations.
///
/// All variants are non-fatal from the consensus perspective.
/// VSR handles message loss via timeout-driven retransmission from the WAL.
///
/// The replica-keyed variants separate three physically distinct failure
/// modes so operators can tell apart routing bugs from transient
/// disconnects:
/// - `*NotFound` / `*NotConnected` - the client is unknown to this shard's
///   local registry, or this node has no complete set of links to the
///   replica (genuine peer state, often recoverable by reconnect).
/// - `*RouteMissing` - the bus cannot forward to the owning shard
///   because no forward fn was installed (bootstrap ordering bug).
/// - `*ForwardFailed` - the forward fn rejected the frame (inter-shard
///   queue full, shutdown, etc.).
///
/// `ReplicaForwardFailed` is recoverable in-protocol. The dropped frame is a
/// consensus message (`Prepare` / `PrepareOk` / view-change / `Commit`), and
/// VSR's WAL-driven retransmit re-sends it once the inbox drains. A client
/// frame is never forwarded between shards.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SendError {
    /// No connection of this client id is registered on this shard, or the
    /// reply belongs to an installation that has since closed.
    #[error("client {0} not found in local registry")]
    ClientNotFound(u128),

    /// This node has no complete bundle of links to the replica.
    #[error("replica {0} not reachable from this node")]
    ReplicaNotConnected(u8),

    /// The frame belongs to another shard, but no forward fn is installed
    /// (a bootstrap ordering bug).
    #[error("replica {0}: no inter-shard forward fn installed")]
    ReplicaRouteMissing(u8),

    /// The forward fn refused the frame for the owning shard, for example
    /// on a full inter-shard queue.
    #[error("replica {0}: inter-shard forward failed")]
    ReplicaForwardFailed(u8),

    /// The outbound queue of the connection is closed.
    #[error("connection closed")]
    ConnectionClosed,

    /// The bus started its shutdown and accepts no more frames.
    #[error("bus is shutting down")]
    BusShuttingDown,

    /// The outbound queue of the connection is full, so the frame was dropped.
    #[error("queue full, message dropped")]
    Backpressure,

    /// The shard coordinator could not hand a delegated connection to the
    /// named target shard.
    #[error("inter-shard routing to shard {0} failed")]
    RoutingFailed(u16),

    /// Duplicating the socket fd for its transfer to another shard failed.
    #[error("fd duplication failed: {0}")]
    DupFailed(#[source] io::Error),
}
