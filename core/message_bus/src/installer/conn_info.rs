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

//! Per-client transport metadata exposed to the caller (`the server`).
//!
//! Constructed by the listener / install path on shard 0 with whatever
//! is known at accept time (`client_id`, `peer_addr`, `transport`) and
//! optionally extended post-handshake with TLS / QUIC / WS details. The
//! bus stores it in a side-table keyed by `client_id`; the caller
//! retrieves it via [`crate::IggyMessageBus::client_meta`] when it
//! needs to make per-connection policy decisions (rate limiting,
//! audit, transport-aware command gating).

use std::net::SocketAddr;

/// Wire transport carrying a given client connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClientTransportKind {
    /// Plain TCP with the binary framing.
    Tcp,
    /// TCP wrapped in TLS.
    TcpTls,
    /// WebSocket over plain TCP.
    Ws,
    /// WebSocket over TLS.
    Wss,
    /// QUIC, one bidirectional stream per request.
    Quic,
    /// Shared memory link of a client on the host of the server.
    Ipc,
}

impl ClientTransportKind {
    /// Lower-case name of the transport, as `Display` prints it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::TcpTls => "tcp_tls",
            Self::Ws => "ws",
            Self::Wss => "wss",
            Self::Quic => "quic",
            Self::Ipc => "ipc",
        }
    }
}

impl std::fmt::Display for ClientTransportKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// TLS handshake details for [`ClientTransportKind::TcpTls`] and
/// [`ClientTransportKind::Wss`].
///
/// Reserved field: the install path does not populate it today
/// (`tls` stays `None` on the meta record). A future PR will extract
/// SNI + negotiated ALPN from the rustls connection post-handshake.
/// Empty / `None` values will mean the rustls connection did not
/// expose that property (e.g. ALPN was not negotiated).
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct TlsConnectionInfo {
    /// SNI hostname the client sent in `ClientHello`, if any.
    pub sni: Option<String>,
    /// Negotiated ALPN protocol, if any. The bus does not advertise an
    /// ALPN itself; this is whatever the rustls config negotiated.
    pub alpn: Option<Vec<u8>>,
}

/// QUIC connection details for [`ClientTransportKind::Quic`].
///
/// Reserved field: the install path does not populate it today
/// (`quic` stays `None` on the meta record). A future PR will fill
/// the RTT estimate from `Connection::stats()` post-handshake.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct QuicConnectionInfo {
    /// Smoothed round-trip time estimate at install time.
    pub rtt: Option<std::time::Duration>,
}

/// WebSocket upgrade details for [`ClientTransportKind::Ws`] and
/// [`ClientTransportKind::Wss`].
///
/// Reserved field: the install path does not populate it today
/// (`ws` stays `None` on the meta record). A future PR will capture
/// the `User-Agent` from the upgrade request headers.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct WsUpgradeInfo {
    /// `User-Agent` header value, if any. Used for audit.
    pub user_agent: Option<String>,
}

/// Per-connection metadata the bus surfaces to its caller.
///
/// `peer_addr` and `transport` are known at accept time; the optional
/// sub-info structs are populated post-handshake by the corresponding
/// install path (or stay `None` until a future PR wires them).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ClientConnMeta {
    /// Bus-wide client id; its top 16 bits name the owning shard.
    pub client_id: u128,
    /// Remote address of the socket at accept time.
    pub peer_addr: SocketAddr,
    /// Transport the connection arrived on.
    pub transport: ClientTransportKind,
    /// TLS details; `None` today on every transport.
    pub tls: Option<TlsConnectionInfo>,
    /// QUIC details; `None` today.
    pub quic: Option<QuicConnectionInfo>,
    /// WebSocket upgrade details; `None` today.
    pub ws: Option<WsUpgradeInfo>,
}

impl ClientConnMeta {
    /// Construct a minimal meta record with only the eagerly-known
    /// fields. Sub-info structs default to `None` and may be filled in
    /// by the install path after the corresponding handshake completes.
    #[must_use]
    pub const fn new(
        client_id: u128,
        peer_addr: SocketAddr,
        transport: ClientTransportKind,
    ) -> Self {
        Self {
            client_id,
            peer_addr,
            transport,
            tls: None,
            quic: None,
            ws: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ClientTransportKind;

    #[test]
    fn given_each_transport_when_labeled_should_use_its_stable_name() {
        for (transport, label) in [
            (ClientTransportKind::Tcp, "tcp"),
            (ClientTransportKind::TcpTls, "tcp_tls"),
            (ClientTransportKind::Ws, "ws"),
            (ClientTransportKind::Wss, "wss"),
            (ClientTransportKind::Quic, "quic"),
        ] {
            assert_eq!(transport.as_str(), label);
            assert_eq!(transport.to_string(), label);
        }
    }
}
