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

//! Connection installer trait + per-transport install paths.
//!
//! Shard 0 accepts / dials all TCP connections and ships the duplicated fd
//! to the owning shard via the inter-shard `ShardFrame` channel. The owning
//! shard's router handler wraps the fd on its own compio runtime and
//! registers the connection on its local bus. The [`ConnectionInstaller`]
//! trait exposes that registration surface in a way the shard layer can
//! call without knowing the concrete bus type.
//!
//! The per-transport `install_*` entry points live in the submodules
//! ([`replica`], [`tcp`], [`tcp_tls`], [`ws`], [`wss`], [`quic`]) and
//! are re-exported below so external call sites use stable
//! `crate::installer::install_*` paths.

mod common;

pub mod conn_info;
#[cfg(target_os = "linux")]
pub mod ipc;
pub mod quic;
pub mod replica;
pub mod tcp;
pub mod tcp_tls;
pub mod ws;
pub mod wss;

pub use quic::install_client_quic;
pub use replica::{install_replica_conn, install_replica_inbound, install_replica_outbound};
pub use tcp::{install_client_conn, install_client_tcp};
pub use tcp_tls::install_client_tcp_tls;
pub use ws::install_client_ws;
pub use wss::install_client_wss;

use crate::client_listener::RequestHandler;
use crate::fd_transfer::{self, DupedFd};
use crate::installer::conn_info::ClientConnMeta;
use crate::replica::listener::MessageHandler;
use crate::{
    BusMessage, ClientConnectionLostFn, ConnectionPermit, IggyMessageBus, InstanceToken,
    ReplicaHandshakeDoneFn, ReplicaLinkId, SendError, SharedTlsServerConfig,
};
use std::rc::Rc;
use std::time::Instant;
use tracing::warn;

/// Operations a shard needs to perform on its local bus when the router
/// receives an inter-shard connection-setup frame.
///
/// The production implementation is on `Rc<IggyMessageBus>`.
pub trait ConnectionInstaller {
    /// Wrap a delegated inbound replica fd into a `TcpStream` on the
    /// local compio runtime, run the acceptor handshake in a spawned task
    /// that ends by `deadline` (set by shard 0 when it took the in-flight
    /// slot), and register the connection on this shard as `link` on
    /// success. Shard 0 read the placement
    /// preamble and nothing else, so `link` names the peer and the link
    /// the hello must announce. `on_done` is the shard-0 outcome ack; the
    /// install path fires it exactly once, on every exit path.
    ///
    /// Takes ownership of `fd`. On any failure the fd is closed by
    /// dropping the wrapping `TcpStream`.
    fn install_replica_inbound_fd(
        &self,
        fd: DupedFd,
        link: ReplicaLinkId,
        deadline: Instant,
        on_message: MessageHandler,
        on_done: ReplicaHandshakeDoneFn,
    );

    /// Same for a delegated outbound replica link: writes the placement
    /// preamble and runs the dialer handshake half toward `link.replica`.
    fn install_replica_outbound_fd(
        &self,
        fd: DupedFd,
        link: ReplicaLinkId,
        on_message: MessageHandler,
        on_done: ReplicaHandshakeDoneFn,
    );

    /// Shard 0: an inbound handshake of `link` finished. Releases its
    /// in-flight slot and refreshes the bundle of the peer. Idempotent
    /// (the slot may have expired).
    fn replica_inbound_handshake_done(&self, slot: u64, link: ReplicaLinkId);

    /// Shard 0: an outbound handshake of `link` finished. Clears its
    /// pending-dial entry and refreshes the bundle of the peer.
    /// Idempotent (the entry may have expired).
    fn replica_outbound_handshake_done(&self, link: ReplicaLinkId);

    /// Shard 0: an installed link closed on its owner shard. See
    /// [`IggyMessageBus::replica_link_closed`].
    fn replica_link_closed(&self, link: ReplicaLinkId);

    /// Owner shard: close `link` if this shard still holds it in the epoch
    /// of `link`. See [`IggyMessageBus::close_replica_link`].
    fn close_replica_link(&self, link: ReplicaLinkId);

    /// Same for an SDK client connection. The owning shard is already
    /// encoded in the top 16 bits of `meta.client_id`. `meta` is stored
    /// on the bus and exposed via [`IggyMessageBus::client_meta`] for
    /// the lifetime of the connection. `permit` is the socket's slot in
    /// the node's connection cap, and the install holds it until the socket
    /// closes.
    fn install_client_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    );

    /// Same for an SDK WebSocket client's pre-upgrade TCP fd. The
    /// receiving shard wraps the fd, runs
    /// `compio_ws::accept_async_with_config` (configured by
    /// `MessageBusConfig::ws_config`) to drive the HTTP-Upgrade
    /// handshake, then installs WS reader / writer tasks via
    /// [`install_client_ws`] on success. On handshake failure
    /// the fd is closed by dropping the wrapping `TcpStream`. No
    /// subprotocol negotiation: the caller (the server) gates command
    /// access via the LOGIN allowlist.
    fn install_client_ws_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    );

    /// Wrap an unhandshaken TCP-TLS fd on this runtime and install its
    /// transport task. The task owns the handshake, I/O and cleanup.
    fn install_client_tcp_tls_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        config: SharedTlsServerConfig,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    );

    /// Install an unhandshaken WSS fd on this runtime. TLS and the WebSocket
    /// upgrade share the existing `handshake_grace` deadline in the task.
    fn install_client_wss_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        config: SharedTlsServerConfig,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    );

    /// Handle a frame of shard 0 about shared memory clients. The default
    /// drops the frame, for a bus without shared memory. Shard 0 then
    /// finds the answer channel of a setup closed and refuses the client.
    #[cfg(target_os = "linux")]
    fn on_ipc_frame(&self, _frame: ipc::IpcFrame, _on_request: RequestHandler) {}

    /// The key of the shared memory link of this shard. `None` while the
    /// link is off.
    fn ipc_key(&self) -> Option<String> {
        None
    }

    /// Per-connection metadata stored at install time, or `None` if the client
    /// is not (or no longer) connected on this bus. Dispatch reads `peer_addr`
    /// + `transport` from it to seed the shard's session manager.
    fn client_meta(&self, client_id: u128) -> Option<Rc<ClientConnMeta>>;

    /// Register the callback fired when a client connection is lost, so
    /// dispatch can drive session removal + logout on disconnect.
    fn set_client_connection_lost_fn(&self, f: ClientConnectionLostFn);

    /// The installation serving `client_id` on this shard, captured when its
    /// request arrives. `None` when no connection is installed under it here.
    fn client_instance(&self, client_id: u128) -> Option<InstanceToken>;

    /// Deliver a reply to the installation [`Self::client_instance`] captured
    /// on this bus. A stale or missing installation refuses it with
    /// `ClientNotFound`, so the reply never reaches, or closes on refusal, a
    /// later connection under the same id.
    fn send_to_client_instance(
        &self,
        client_id: u128,
        instance: Option<InstanceToken>,
        message: BusMessage,
    ) -> impl Future<Output = Result<(), SendError>>;

    /// [`Self::send_to_client_instance`] that waits for room in a full queue
    /// instead of closing the connection, until the bus's write stall timeout
    /// closes it. A bus whose queues never fill sends at once.
    fn send_to_client_instance_waiting(
        &self,
        client_id: u128,
        instance: Option<InstanceToken>,
        message: BusMessage,
    ) -> impl Future<Output = Result<(), SendError>> {
        self.send_to_client_instance(client_id, instance, message)
    }
}

impl ConnectionInstaller for Rc<IggyMessageBus> {
    fn install_replica_inbound_fd(
        &self,
        fd: DupedFd,
        link: ReplicaLinkId,
        deadline: Instant,
        on_message: MessageHandler,
        on_done: ReplicaHandshakeDoneFn,
    ) {
        let stream = fd_transfer::wrap_duped_fd(fd);
        install_replica_inbound(self, stream, link, deadline, on_message, on_done);
    }

    fn install_replica_outbound_fd(
        &self,
        fd: DupedFd,
        link: ReplicaLinkId,
        on_message: MessageHandler,
        on_done: ReplicaHandshakeDoneFn,
    ) {
        let stream = fd_transfer::wrap_duped_fd(fd);
        install_replica_outbound(self, link, stream, on_message, on_done);
    }

    fn replica_inbound_handshake_done(&self, slot: u64, link: ReplicaLinkId) {
        let _: bool = self.release_replica_handshake_slot(slot);
        self.refresh_replica_bundle(link.replica);
    }

    fn replica_outbound_handshake_done(&self, link: ReplicaLinkId) {
        let _: bool = self.clear_dial_pending(link.replica, link.link);
        self.refresh_replica_bundle(link.replica);
    }

    // Fully qualified: the inherent methods share the trait method names.
    fn replica_link_closed(&self, link: ReplicaLinkId) {
        IggyMessageBus::replica_link_closed(self, link);
    }

    fn close_replica_link(&self, link: ReplicaLinkId) {
        IggyMessageBus::close_replica_link(self, link);
    }

    fn install_client_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    ) {
        let stream = fd_transfer::wrap_duped_fd(fd);
        install_client_tcp(self, meta, stream, permit, on_request);
    }

    fn install_client_ws_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    ) {
        let stream = fd_transfer::wrap_duped_fd(fd);
        let bus = Self::clone(self);
        let cfg = bus.config();
        let ws_config = cfg.ws_config;
        let handshake_grace = cfg.handshake_grace;
        let handle = compio::runtime::spawn(async move {
            // compio-ws 0.4's `WebSocketStream` accept future is large
            // (~17 KB); box it to keep this spawned task's frame small.
            let outcome = compio::time::timeout(
                handshake_grace,
                Box::pin(compio_ws::accept_async_with_config(stream, ws_config)),
            )
            .await;
            match outcome {
                Ok(Ok(ws)) => install_client_ws(&bus, meta, ws, permit, on_request),
                Ok(Err(e)) => {
                    warn!(client_id = meta.client_id, "WS upgrade failed: {e}");
                }
                Err(_elapsed) => {
                    warn!(
                        client_id = meta.client_id,
                        grace = ?handshake_grace,
                        "WS upgrade exceeded handshake_grace; closing connection"
                    );
                }
            }
        });
        self.track_background(handle);
    }

    fn install_client_tcp_tls_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        config: SharedTlsServerConfig,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    ) {
        let stream = fd_transfer::wrap_duped_fd(fd);
        install_client_tcp_tls(self, meta, stream, config, permit, on_request);
    }

    fn install_client_wss_fd(
        &self,
        fd: DupedFd,
        meta: ClientConnMeta,
        config: SharedTlsServerConfig,
        permit: ConnectionPermit,
        on_request: RequestHandler,
    ) {
        let stream = fd_transfer::wrap_duped_fd(fd);
        install_client_wss(self, meta, stream, config, permit, on_request);
    }

    #[cfg(target_os = "linux")]
    fn on_ipc_frame(&self, frame: ipc::IpcFrame, on_request: RequestHandler) {
        IggyMessageBus::on_ipc_frame(self, frame, on_request);
    }

    #[cfg(target_os = "linux")]
    fn ipc_key(&self) -> Option<String> {
        self.ipc_key.get().map(ToString::to_string)
    }

    fn client_meta(&self, client_id: u128) -> Option<Rc<ClientConnMeta>> {
        IggyMessageBus::client_meta(self, client_id)
    }

    fn set_client_connection_lost_fn(&self, f: ClientConnectionLostFn) {
        IggyMessageBus::set_client_connection_lost_fn(self, f);
    }

    fn client_instance(&self, client_id: u128) -> Option<InstanceToken> {
        IggyMessageBus::client_instance(self, client_id)
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the socket path only enqueues the reply, so it is ready on the first poll; \
                  the trait is async for buses that wait"
    )]
    async fn send_to_client_instance(
        &self,
        client_id: u128,
        instance: Option<InstanceToken>,
        message: BusMessage,
    ) -> Result<(), SendError> {
        IggyMessageBus::send_to_client_instance(self, client_id, instance, message)
    }

    async fn send_to_client_instance_waiting(
        &self,
        client_id: u128,
        instance: Option<InstanceToken>,
        message: BusMessage,
    ) -> Result<(), SendError> {
        IggyMessageBus::send_to_client_instance_waiting(self, client_id, instance, message).await
    }
}
