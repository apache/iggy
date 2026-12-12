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

//! Boot hooks of the shared memory link for local clients.
//!
//! The link exists on Linux only. On another target [`prepare`] logs a
//! warning when `ipc.enabled` is set, and the hooks do nothing.

#[cfg(target_os = "linux")]
pub mod error;
#[cfg(target_os = "linux")]
mod linux;

use crate::boot::handoff::BootstrapBarrier;
use crate::boot::topology::TcpTopology;
use crate::server_error::ServerError;
use crate::shell::ServerShard;
use configs::server::ServerConfig;
use message_bus::{ConnectionCap, IggyMessageBus};
use shard::coordinator::ShardZeroCoordinator;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
#[cfg(not(target_os = "linux"))]
use tracing::warn;

/// The boot value of the link, and the side of one shard in the wait of
/// shard 0 for the endpoints of its peers.
pub(in crate::boot) type IpcBoot = (u64, BootstrapBarrier);

/// The boot value of the link, and the channel on which each peer of shard 0
/// reports that its endpoint exists.
pub(in crate::boot) struct IpcEndpoints {
    boot: u64,
    ready_tx: crossfire::MAsyncTx<crossfire::mpmc::Array<u16>>,
    ready_rx: crossfire::MAsyncRx<crossfire::mpmc::Array<u16>>,
}

impl IpcEndpoints {
    /// The channel holds `peers` signals, so a peer never blocks on its one
    /// send.
    pub(in crate::boot) fn new(boot: u64, peers: usize) -> Self {
        let (ready_tx, ready_rx) = crossfire::mpmc::bounded_async::<u16>(peers);
        Self {
            boot,
            ready_tx,
            ready_rx,
        }
    }

    /// The boot value and the side of shard `shard_id` in the wait: shard 0
    /// receives the signals, and each peer sends one.
    pub(in crate::boot) fn for_shard(&self, shard_id: u16) -> IpcBoot {
        let barrier = if shard_id == 0 {
            BootstrapBarrier::Owner {
                ready_rx: self.ready_rx.clone(),
            }
        } else {
            BootstrapBarrier::Waiter {
                ready_tx: self.ready_tx.clone(),
            }
        };
        (self.boot, barrier)
    }
}

/// What shard 0 keeps from [`start_shard`] to [`start_listener`].
#[cfg(target_os = "linux")]
pub(in crate::boot) use linux::Started as IpcStarted;

/// No value of this type exists, because the link exists on Linux only.
#[cfg(not(target_os = "linux"))]
pub(in crate::boot) type IpcStarted = std::convert::Infallible;

/// Runs on the main thread before any shard thread starts. Removes what
/// dead processes left and reports the files of another iceoryx2 release.
///
/// Returns the boot value that names the wake services of this process,
/// or `None` if the link is off.
#[cfg_attr(
    not(target_os = "linux"),
    expect(
        clippy::unnecessary_wraps,
        reason = "the hook keeps the signature of its Linux version over an empty body"
    )
)]
pub(in crate::boot) fn prepare(config: &ServerConfig) -> Result<Option<u64>, ServerError> {
    #[cfg(target_os = "linux")]
    {
        linux::prepare(config)
    }
    #[cfg(not(target_os = "linux"))]
    {
        if config.ipc.enabled {
            warn!("the shared memory link stays off: it works on Linux only");
        }
        Ok(None)
    }
}

/// Creates the endpoint of one shard, and on shard 0 also binds the connect
/// listener. Every shard calls it before it creates a file.
#[expect(
    clippy::future_not_send,
    reason = "compio runs each shard on one thread, so its futures never move"
)]
#[cfg_attr(
    not(target_os = "linux"),
    expect(
        clippy::unused_async,
        reason = "the hook keeps the signature of its Linux version over an empty body"
    )
)]
pub(in crate::boot) async fn start_shard(
    bus: &Rc<IggyMessageBus>,
    config: &ServerConfig,
    topology: &TcpTopology,
    boot: Option<IpcBoot>,
    total_shards: u16,
    shutdown_flag: &Arc<AtomicBool>,
) -> Result<Option<IpcStarted>, ServerError> {
    #[cfg(target_os = "linux")]
    {
        linux::start_shard(bus, config, topology, boot, total_shards, shutdown_flag).await
    }
    #[cfg(not(target_os = "linux"))]
    {
        _ = (bus, config, topology, boot, total_shards, shutdown_flag);
        Ok(None)
    }
}

/// Starts the connect listener and the sweep for dead clients on shard 0.
/// It runs before the client listeners bind, so a client that connects
/// over TCP always finds a server that answers its connect request.
#[cfg_attr(
    not(target_os = "linux"),
    expect(
        clippy::missing_const_for_fn,
        clippy::unnecessary_wraps,
        reason = "the hook keeps the signature of its Linux version over an empty body"
    )
)]
pub(in crate::boot) fn start_listener(
    shard: &Rc<ServerShard>,
    coordinator: &Rc<ShardZeroCoordinator>,
    connections: &Rc<ConnectionCap>,
    config: &ServerConfig,
    started: Option<IpcStarted>,
) -> Result<(), ServerError> {
    let Some(started) = started else {
        return Ok(());
    };
    #[cfg(target_os = "linux")]
    {
        linux::start_listener(shard, coordinator, connections, config, started)
    }
    #[cfg(not(target_os = "linux"))]
    {
        _ = (shard, coordinator, connections, config);
        match started {}
    }
}
