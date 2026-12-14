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

//! Shared memory connections on the shard that owns them.
//!
//! Shard 0 runs the handshake of a client (see
//! [`crate::client_listener::ipc`]) and sends an [`IpcFrame`] to the target
//! shard. That shard creates the connection on its [`IpcEndpoint`], reserves
//! its pool on another thread, answers over the channel of the frame, and
//! installs the connection like any other client connection.

use crate::client_listener::RequestHandler;
use crate::installer::conn_info::ClientConnMeta;
use crate::installer::install_client_conn;
use crate::transports::ipc::{IpcAcceptError, IpcEndpoint, IpcEndpointError};
use crate::{ConnectionPermit, IggyMessageBus};
use async_channel::Sender;
use futures::FutureExt;
use iggy_ipc::handshake::ConnectStatus;
use iggy_ipc::iceoryx2::identifiers::UniqueNodeId;
use iggy_ipc::iceoryx2::prelude::Config;
use iggy_ipc::link::LinkSetupError;
use iggy_ipc::name::ServerKey;
use iggy_ipc::stream::StreamLimits;
use std::rc::Rc;
use tracing::{debug, warn};

/// What shard 0 sends to a shard about shared memory clients.
#[derive(Debug)]
pub enum IpcFrame {
    /// Boxed, because a frame between shards has a small fixed size.
    ClientSetup(Box<IpcClientSetup>),
    /// The node of a client process is dead. The shard closes every
    /// connection of that node. No wake comes from a dead process, so
    /// shard 0 sends this frame again until the shard took it.
    NodeDead(UniqueNodeId),
}

/// One accepted handshake, for the shard that `meta.client_id` names.
#[derive(Debug)]
pub struct IpcClientSetup {
    /// Client id, peer address and transport of the connection. The shard
    /// installs the connection with them.
    pub meta: ClientConnMeta,
    /// Names the services of the connection.
    pub nonce: u128,
    /// iceoryx2 node of the client process. An [`IpcFrame::NodeDead`] for
    /// this node closes the connection.
    pub client_node: UniqueNodeId,
    /// Slot in the connection cap of the node. It travels with the frame,
    /// so a frame that is dropped frees the slot.
    pub permit: ConnectionPermit,
    /// Holds one answer. Shard 0 drops the receiver when it stops to wait.
    pub reply: Sender<Result<IpcAccepted, ConnectStatus>>,
}

/// The values of a new connection that only its shard knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpcAccepted {
    /// Event id of the connection on the wake service of the shard.
    pub slot: u32,
    /// Node of the shard. The client watches it.
    pub node_id: UniqueNodeId,
}

impl IggyMessageBus {
    /// Creates the shared memory endpoint of this shard under `key` and
    /// starts its wake pump. Every connection of the shard gets the limits
    /// `down`.
    ///
    /// # Errors
    ///
    /// Returns an error if the shard already has an endpoint, or if the
    /// node, the wake service or its listener fails.
    pub fn start_ipc(
        self: &Rc<Self>,
        config: &Config,
        key: ServerKey,
        down: StreamLimits,
    ) -> Result<Rc<IpcEndpoint>, IpcEndpointError> {
        if self.ipc.get().is_some() {
            return Err(IpcEndpointError::AlreadyStarted);
        }
        let endpoint = IpcEndpoint::new(config, &key.shard_wake(self.shard_id()), down)?;
        // Checked above, and nothing runs between the check and the sets.
        let _: Option<()> = self.ipc.set(Rc::clone(&endpoint)).ok();
        let _: Option<()> = self.ipc_key.set(key).ok();
        let pump = Rc::clone(&endpoint);
        let token = self.token();
        self.track_background(compio::runtime::spawn(async move {
            pump.pump(token).await;
        }));
        Ok(endpoint)
    }

    pub(crate) fn on_ipc_frame(self: &Rc<Self>, frame: IpcFrame, on_request: RequestHandler) {
        match frame {
            IpcFrame::ClientSetup(setup) => self.install_client_ipc(*setup, on_request),
            IpcFrame::NodeDead(client_node) => {
                if let Some(endpoint) = self.ipc.get() {
                    endpoint.node_dead(client_node);
                }
            }
        }
    }

    fn install_client_ipc(self: &Rc<Self>, setup: IpcClientSetup, on_request: RequestHandler) {
        let IpcClientSetup {
            meta,
            nonce,
            client_node,
            permit,
            reply,
        } = setup;
        if reply.is_closed() {
            return;
        }
        let client_id = meta.client_id;
        let accepted = self
            .ipc
            .get()
            .ok_or(ConnectStatus::Failed)
            .and_then(|endpoint| {
                let (slot, pending) = endpoint
                    .accept(nonce, client_node)
                    .map_err(|error| refused(client_id, &error))?;
                let slot = u32::try_from(slot).map_err(|_| ConnectStatus::Failed)?;
                let accepted = IpcAccepted {
                    slot,
                    node_id: endpoint.node_id(),
                };
                Ok((accepted, pending))
            });
        let (accepted, pending) = match accepted {
            Ok(accepted) => accepted,
            Err(status) => {
                let _: Option<()> = reply.try_send(Err(status)).ok();
                return;
            }
        };
        let bus = Rc::clone(self);
        self.track_background(compio::runtime::spawn(async move {
            // Dropping a queued reserve frees the slot. Once started, the
            // filesystem worker owns its permit until the operation ends.
            let reserved = futures::select_biased! {
                () = reply.closed().fuse() => return,
                result = pending.reserve().fuse() => result,
            };
            let conn = match reserved {
                Ok(conn) => conn,
                Err(error) => {
                    let _: Option<()> = reply.try_send(Err(refused(client_id, &error))).ok();
                    return;
                }
            };
            // The answer goes first. If shard 0 no longer waits, the
            // client gets no slot, so the connection must not stay.
            if reply.try_send(Ok(accepted)).is_ok() {
                install_client_conn(&bus, meta, conn, Some(permit), on_request);
            } else {
                debug!(client_id, "shard 0 gave up the shared memory handshake");
            }
        }));
    }
}

/// Logs why the shard does not take a connection, and gives the status of
/// the reply.
fn refused(client_id: u128, error: &IpcAcceptError) -> ConnectStatus {
    warn!(client_id, %error, "cannot create a shared memory connection");
    ConnectStatus::from(error)
}

impl From<&IpcAcceptError> for ConnectStatus {
    /// Retries reach the same TCP shard, whose stopped pump cannot restart.
    fn from(error: &IpcAcceptError) -> Self {
        match error {
            IpcAcceptError::Full => Self::Busy,
            IpcAcceptError::Setup(LinkSetupError::Reserve(reserve)) if reserve.is_transient() => {
                Self::Busy
            }
            IpcAcceptError::PumpStopped
            | IpcAcceptError::Setup(_)
            | IpcAcceptError::Worker(_)
            | IpcAcceptError::Closed => Self::Failed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_ipc::reserve::ReserveError;
    use std::io;

    #[test]
    fn only_a_full_shard_and_a_lack_of_space_answer_busy() {
        let reserve = |error| IpcAcceptError::Setup(LinkSetupError::Reserve(error));
        let busy = [
            IpcAcceptError::Full,
            reserve(ReserveError::NoSpace { free: 0, needed: 1 }),
        ];
        let failed = [
            IpcAcceptError::PumpStopped,
            reserve(ReserveError::SegmentNotFound(1)),
            IpcAcceptError::Setup(LinkSetupError::ServerLeft),
            IpcAcceptError::Worker(io::Error::from(io::ErrorKind::WouldBlock)),
            IpcAcceptError::Closed,
        ];

        for error in &busy {
            assert_eq!(ConnectStatus::from(error), ConnectStatus::Busy, "{error:?}");
        }
        for error in &failed {
            assert_eq!(
                ConnectStatus::from(error),
                ConnectStatus::Failed,
                "{error:?}"
            );
        }
    }
}
