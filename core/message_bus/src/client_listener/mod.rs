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

//! Per-transport listeners for SDK clients. Each submodule exposes a
//! `bind` + `run` pair following the same shape; only shard 0 binds.
//!
//! Cross-transport invariants:
//!
//! - Accept callbacks own the connection from acceptance; any handshake
//!   work runs in the install path (per [`crate::installer`]) so a slow
//!   peer cannot block the accept loop.
//! - The `on_accepted` callback is responsible for minting a
//!   `client_id`. TCP, WS, TCP-TLS and WSS delegate the raw TCP fd to the
//!   owning shard before any handshake. TLS configuration accompanies
//!   TCP-TLS and WSS setup frames. QUIC installs locally on shard 0
//!   because its connections share the endpoint's UDP socket.
//!
//! `bind` signature families:
//!
//! - **plaintext** ([`tcp::bind`], [`ws::bind`]):
//!   `bind(SocketAddr) -> (TcpListener, SocketAddr)`. Listener applies
//!   `TCP_NODELAY` per accepted socket (Linux does not propagate
//!   listener options to accepted sockets).
//! - **tls-bearing** ([`tcp_tls::bind`], [`wss::bind`]):
//!   `bind(SocketAddr, TlsServerCredentials) -> (TcpListener, Arc<rustls::ServerConfig>, SocketAddr)`.
//!   Returns the shared `Arc<rustls::ServerConfig>` so the accept loop
//!   can clone it cheaply per accepted connection. Caller hands the
//!   stream + config to the matching `install_client_tcp_tls` /
//!   `install_client_wss` entry point.
//! - **QUIC** ([`quic::bind`]):
//!   `bind(SocketAddr, compio_quic::ServerConfig) -> (Endpoint, SocketAddr)`.
//!   Single UDP socket demuxes to per-connection `quinn-proto`
//!   state; no plaintext fd to hand cross-shard.
//!
//! # Authentication boundary
//!
//! The accept loops here are deliberately authentication-agnostic.
//! They establish a transport channel and hand the connection to the
//! installer; they never inspect application bytes. Authentication is
//! enforced at exactly one place per connection: the application-level
//! `LOGIN` command, which the dispatcher receives as the first
//! [`crate::Message`] on the in-channel returned by the installer.
//! Until `LOGIN` succeeds, the dispatcher must treat the connection as
//! anonymous and refuse all other commands.
//!
//! Per-transport gating that runs *before* `LOGIN`:
//!
//! - **plain TCP / WS** — none. Anyone who can reach the listener
//!   socket can complete the framing handshake and submit a `LOGIN`
//!   attempt. Operators that need link-level authentication must
//!   front the listener with mTLS or a network policy boundary.
//! - **TCP-TLS / WSS** — server-side TLS by default. The listener accepts
//!   `TlsServerCredentials` (cert chain plus key) and builds a
//!   `rustls::ServerConfig` internally. [`tcp_tls::bind`] and WSS use
//!   `with_no_client_auth`. [`tcp_tls::bind_with_client_auth`], which the
//!   server calls when `[tcp.tls.client_auth]` is on, takes a verifier from
//!   [`crate::transports::tls::client_cert_verifier`] and has the TCP-TLS
//!   listener check client certificates during the handshake. WSS has no
//!   such entry point, so it still needs a TLS terminator in front for mTLS.
//! - **QUIC** — TLS 1.3 handshake gated by a `rustls::ServerConfig`
//!   built the same way as TCP-TLS / WSS (no client auth). No ALPN is
//!   advertised; protocol-version validation lives in the
//!   application-level `LOGIN` command on the caller. 0-RTT data is
//!   structurally rejected by the transport layer (see
//!   [`crate::transports::quic`]).
//!
//! This split is intentional. Adding a pre-`LOGIN` gate would either
//! duplicate state across the transport and dispatcher (drift hazard)
//! or force every transport to parse application frames (layering
//! violation). DoS-shaped abuse is bounded instead by handshake-grace
//! timeouts and the node-wide [`crate::ConnectionCap`]
//! (`[message_bus] connections_max`), which shard 0 applies before it
//! delegates a socket.

use std::net::SocketAddr;
use std::rc::Rc;

use compio::net::TcpListener;
use iggy_common::IggyError;
use socket2::SockRef;

use crate::socket_opts::bind_reusable_tcp_listener;
use crate::{GenericHeader, Message};

#[cfg(target_os = "linux")]
pub mod ipc;
pub mod quic;
pub mod tcp;
pub mod tcp_tls;
pub mod ws;
pub mod wss;

/// Bind a TCP listener with `TCP_NODELAY` set, the shared shape used by
/// the plain-TCP, TCP-TLS and WS pre-upgrade client listeners.
///
/// Binding stays synchronous through `bind_reusable_tcp_listener` so shard
/// startup does not depend on compio's `IORING_OP_BIND` and
/// `IORING_OP_LISTEN` fallback path. `TCP_NODELAY` remains set on the listener
/// to preserve the previous plain-TCP and WebSocket bind configuration.
///
/// # Errors
///
/// Returns [`IggyError::CannotBindToSocket`] if the bind or listen fails, or
/// [`IggyError::IoError`] if configuring `TCP_NODELAY` or reading the bound
/// address fails.
pub fn bind_nodelay_listener(addr: SocketAddr) -> Result<(TcpListener, SocketAddr), IggyError> {
    let listener = bind_reusable_tcp_listener(addr)
        .map_err(|_| IggyError::CannotBindToSocket(addr.to_string()))?;
    SockRef::from(&listener)
        .set_tcp_nodelay(true)
        .map_err(|e| IggyError::IoError(e.to_string()))?;
    let actual = listener
        .local_addr()
        .map_err(|e| IggyError::IoError(e.to_string()))?;
    Ok((listener, actual))
}

/// Callback for the owning-shard install path in [`crate::installer`].
/// Dispatches `(client_id, request_message)` into the shard's pipeline.
///
/// Transport-agnostic: every client transport surfaces a parsed
/// `RequestHeader` message with the same handler signature, regardless
/// of whether the wire is plain TCP, TLS, WS, WSS, or QUIC.
pub type RequestHandler = Rc<dyn Fn(u128, Message<GenericHeader>)>;

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use server_common::executor::create_shard_executor;
    use socket2::SockRef;

    use super::{tcp, tcp_tls};
    use crate::transports::tls::self_signed_for_loopback;

    #[test]
    fn given_a_shard_executor_when_binding_a_client_listener_should_preserve_nodelay() {
        let runtime = create_shard_executor().unwrap();
        runtime.block_on(async {
            let addr = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);

            let (tcp_listener, tcp_addr) = tcp::bind(addr).unwrap();
            let (tls_listener, _, tls_addr) =
                tcp_tls::bind(addr, self_signed_for_loopback()).unwrap();

            for (transport, listener, bound_addr) in [
                ("TCP", tcp_listener, tcp_addr),
                ("TCP-TLS", tls_listener, tls_addr),
            ] {
                assert_ne!(bound_addr.port(), 0);
                assert!(
                    SockRef::from(&listener).tcp_nodelay().unwrap(),
                    "{transport} listener must disable Nagle"
                );
            }
        });
    }
}
