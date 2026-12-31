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

//! TCP-TLS listener for SDK clients.
//!
//! Runs only on shard 0. The accept loop performs no TLS work: it accepts
//! the underlying [`compio::net::TcpStream`] and hands it together with
//! a clone of [`Arc<rustls::ServerConfig>`] to the supplied callback.
//! The TLS handshake runs INSIDE the install path
//! ([`crate::installer::install_client_tcp_tls`]) so a slow or
//! malicious peer cannot block subsequent accepts.
//!
//! The coordinator delegates the raw fd and shared configuration before
//! any TLS bytes are consumed. The destination shard creates all
//! per-connection TLS state and owns subsequent encrypted I/O.
//!
//! The TLS plane structurally cannot preserve `Frozen<MESSAGE_ALIGN>`
//! ownership: rustls's encrypt step copies plaintext bytes into the
//! outbound ciphertext buffer, so the zero-copy guarantee on plaintext
//! TCP does not carry over.

use crate::AcceptedTlsClientFn;
use crate::accept::pause_after_accept_error;
use crate::client_listener::bind_nodelay_listener;
use crate::lifecycle::ShutdownToken;
use crate::transports::tls::{TlsServerCredentials, server_config_builder};
use compio::net::TcpListener;
use futures::FutureExt;
use iggy_common::IggyError;
use rustls::server::danger::ClientCertVerifier;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{debug, error, info};

/// Bind the TCP-TLS listener and pre-build the shared
/// [`Arc<rustls::ServerConfig>`] from the supplied credentials.
///
/// The returned config is cloned into every accepted connection so each
/// install path drives its own `UnbufferedServerConnection` against the
/// same key material. A single `ServerConfig` allocation is shared across
/// all clients.
///
/// Like the WS pre-upgrade listener, `TCP_NODELAY` is applied at bind
/// time; the install path re-applies on every accepted stream because
/// Linux does not propagate listener options to accepted sockets.
/// `SO_KEEPALIVE` is intentionally NOT set (see
/// `socket_opts`): SDK clients manage their own keepalive
/// policy at the application layer and replica<->replica liveness is
/// observed by VSR heartbeats, so the kernel timer would only race the
/// app-level signal.
///
/// # Errors
///
/// - [`IggyError::IoError`] if building the TLS config, configuring
///   `TCP_NODELAY`, or reading the bound address fails.
/// - [`IggyError::CannotBindToSocket`] if the TCP bind fails.
pub fn bind(
    addr: SocketAddr,
    credentials: TlsServerCredentials,
) -> Result<(TcpListener, Arc<rustls::ServerConfig>, SocketAddr), IggyError> {
    bind_with_client_auth(addr, credentials, None)
}

/// [`bind`] for a listener that asks its clients for a certificate.
///
/// `client_auth` is the verifier from
/// [`client_cert_verifier`](crate::transports::tls::client_cert_verifier).
/// `None` requests no certificate, as [`bind`] does.
///
/// # Errors
///
/// The errors of [`bind`].
pub fn bind_with_client_auth(
    addr: SocketAddr,
    credentials: TlsServerCredentials,
    client_auth: Option<Arc<dyn ClientCertVerifier>>,
) -> Result<(TcpListener, Arc<rustls::ServerConfig>, SocketAddr), IggyError> {
    let builder = server_config_builder()
        .map_err(|e| IggyError::IoError(format!("TCP-TLS server config build failed: {e}")))?;
    let builder = match client_auth {
        Some(verifier) => builder.with_client_cert_verifier(verifier),
        None => builder.with_no_client_auth(),
    };
    let mut cfg = builder
        .with_single_cert(credentials.cert_chain, credentials.key_der)
        .map_err(|e| IggyError::IoError(format!("TCP-TLS server config build failed: {e}")))?;
    // Defense-in-depth alongside the quic plane: TLS 1.3 0-RTT is off by
    // default for the in-process TCP-TLS transport. The driver does not
    // expose an early-data API; pin to zero so a future rustls default
    // cannot enable it accidentally.
    cfg.max_early_data_size = 0;

    let (listener, actual) = bind_nodelay_listener(addr)?;
    Ok((listener, Arc::new(cfg), actual))
}

/// Run the TCP-TLS listener accept loop until the shutdown token fires.
///
/// Each accepted [`compio::net::TcpStream`] is handed to `on_accepted`
/// together with a clone of the shared [`Arc<rustls::ServerConfig>`].
/// The callback owns the stream from that point on; production wiring
/// delegates the raw fd and configuration through shard 0's coordinator.
/// The destination shard calls [`crate::installer::install_client_tcp_tls`].
pub async fn run(
    listener: TcpListener,
    config: Arc<rustls::ServerConfig>,
    token: ShutdownToken,
    on_accepted: AcceptedTlsClientFn,
) {
    info!(
        "Client listener (TCP-TLS) accepting on {:?}",
        listener.local_addr().ok()
    );

    loop {
        futures::select! {
            () = token.wait().fuse() => {
                debug!("Client listener (TCP-TLS) shutting down");
                break;
            }
            result = listener.accept().fuse() => {
                match result {
                    Ok((stream, peer_addr)) => {
                        debug!(
                            %peer_addr,
                            "TCP-TLS client accepted, handing to installer"
                        );
                        on_accepted(stream, Arc::clone(&config));
                    }
                    Err(e) => {
                        error!("Client listener (TCP-TLS) accept failed: {e}");
                        pause_after_accept_error(&e, &token).await;
                    }
                }
            }
        }
    }
}
