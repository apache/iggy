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

//! In-process WSS transport: `compio_ws::WebSocketStream` over a
//! `compio_tls::TlsStream<TcpStream>`, driven by a single connection
//! task per peer.
//!
//! # Architecture
//!
//! Replaces the prior hand-rolled rustls `UnbufferedConnection` driver +
//! manual WebSocket frame parser with the compio-native stack:
//!
//! 1. TCP accept (already done by listener) gives us a `TcpStream`.
//! 2. `compio_tls::TlsAcceptor::accept` (server) or `TlsConnector::connect`
//!    (client) drives the rustls handshake.
//! 3. `compio_ws::accept_async` (server) or `compio_ws::client_async`
//!    (client) runs the WebSocket HTTP-Upgrade exchange over the
//!    encrypted channel. No subprotocol negotiation: the bus accepts any
//!    client and lets the post-handshake LOGIN command in the caller
//!    establish identity.
//! 4. The resulting `WebSocketStream<TcpStream>` (where the inner
//!    `MaybeTlsStream<TcpStream>` is the `Tls` variant) is owned by a
//!    single connection task that `select!`s over the bus shutdown
//!    token, the outbound mailbox, and `ws.read()`.
//!
//! # Cancel safety
//!
//! Same `compio_ws` 0.3.1 narrow hazard as `super::ws`:
//! `WebSocketStream::read` awaits on `fill_read_buf` (cancel-safe; bytes
//! survive in the underlying compio-tls `AsyncStream`'s read buffer and
//! tungstenite's parser state) or on `flush` after a successful sync
//! decode (drops drop the just-decoded `Message`, parser has advanced).
//! Pure consensus traffic on a healthy connection has an empty write
//! buffer and `flush` resolves synchronously. See `super::ws` for the
//! full analysis and the `compio_ws` 0.4 fix path. See `super::tcp_tls`
//! for the TLS-layer rationale.
//!
//! Sends are run to completion outside any `select!`. The token signals
//! the *start* of close, never cancels an in-flight send.
//!
//! # Frozen ownership
//!
//! Each outbound consensus frame is wrapped in a single
//! `Message::Binary(Bytes)`. Tungstenite copies the payload through its
//! frame buffer, and rustls copies plaintext into ciphertext records:
//! two structural copies on the WSS plane (the same as the prior
//! hand-rolled implementation).

use super::tls::TlsRole;
use super::ws::decode_consensus_frame;
use super::{ActorContext, TransportConn};
use crate::lifecycle::BusMessage;
use bytes::Bytes;
use compio::io::AsyncWrite;
use compio::net::TcpStream;
use compio::tls::{MaybeTlsStream, TlsAcceptor, TlsConnector, TlsStream};
use compio::ws::tungstenite::{self, Message as WsMessage, protocol::WebSocketConfig};
use compio::ws::{WebSocketStream, accept_async_with_config, client_async_with_config};
use futures::FutureExt;
use rustls::pki_types::ServerName;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

/// Default wall-clock bound on the WS Close + TLS shutdown sequence.
const DEFAULT_CLOSE_GRACE: Duration = Duration::from_secs(2);

/// Default wall-clock bound on the combined TLS + WS handshake
/// sequence. Mirrors [`crate::MessageBusConfig::handshake_grace`]; set
/// independently here so test / single-conn callers that do not go
/// through the installer get the same DoS-hardening default.
const DEFAULT_HANDSHAKE_GRACE: Duration = Duration::from_secs(10);

/// In-process WSS transport: a [`TcpStream`] paired with a role-specific
/// rustls configuration. The WebSocket layer rides on top of the TLS
/// layer, both driven by `compio-tls` / `compio-ws`.
pub struct WssTransportConn {
    stream: TcpStream,
    role: TlsRole,
    close_grace: Duration,
    handshake_grace: Duration,
    ws_config: WebSocketConfig,
}

impl WssTransportConn {
    /// A server-role connection on an accepted socket. The TLS accept and
    /// the WebSocket upgrade run when the connection starts.
    #[must_use]
    pub fn new_server(stream: TcpStream, config: Arc<rustls::ServerConfig>) -> Self {
        Self {
            stream,
            role: TlsRole::Server(config),
            close_grace: DEFAULT_CLOSE_GRACE,
            handshake_grace: DEFAULT_HANDSHAKE_GRACE,
            ws_config: WebSocketConfig::default(),
        }
    }

    /// A client-role connection on a dialed socket. The TLS connect to
    /// `server_name` and the WebSocket upgrade run when the connection starts.
    #[must_use]
    pub fn new_client(
        stream: TcpStream,
        config: Arc<rustls::ClientConfig>,
        server_name: ServerName<'static>,
    ) -> Self {
        Self {
            stream,
            role: TlsRole::Client {
                config,
                server_name,
            },
            close_grace: DEFAULT_CLOSE_GRACE,
            handshake_grace: DEFAULT_HANDSHAKE_GRACE,
            ws_config: WebSocketConfig::default(),
        }
    }

    /// Override the wall-clock bound on the close sequence
    /// (`ws.close` + bounded TLS shutdown).
    #[must_use]
    pub const fn with_close_grace(mut self, close_grace: Duration) -> Self {
        self.close_grace = close_grace;
        self
    }

    /// Override the wall-clock bound shared across the TLS + WS
    /// handshakes. The deadline is computed once at the start of `run`
    /// (`Instant::now() + handshake_grace`); each handshake step
    /// consumes the remainder so the cumulative pre-pump time is
    /// bounded regardless of how the budget splits.
    #[must_use]
    pub const fn with_handshake_grace(mut self, handshake_grace: Duration) -> Self {
        self.handshake_grace = handshake_grace;
        self
    }

    /// Override the WebSocket frame-layer config (read/write buffer
    /// sizes, max frame / message size, accept-unmasked-frames flag).
    #[must_use]
    pub const fn with_ws_config(mut self, ws_config: WebSocketConfig) -> Self {
        self.ws_config = ws_config;
        self
    }
}

impl TransportConn for WssTransportConn {
    async fn run(self, ctx: ActorContext) {
        let label = ctx.label;
        let peer = ctx.peer.clone();

        let role = self.role;
        let is_server = matches!(role, TlsRole::Server(_));
        let ws_config = self.ws_config;
        let handshake_grace = self.handshake_grace;

        // Single wall-clock budget shared across both handshakes so a
        // peer cannot stall the bus by spending almost-the-full grace
        // on TLS and another full grace on the WS upgrade.
        let deadline = Instant::now() + handshake_grace;

        // 1. TLS handshake. Box::pin keeps the outer `run` future small;
        // both inner handshake futures are large (rustls + tungstenite
        // state machines) and would otherwise push `run`'s state past
        // the `clippy::large_futures` threshold.
        let tls_outcome = futures::select_biased! {
            () = ctx.shutdown.wait().fuse() => return,
            outcome = compio::time::timeout(
                handshake_grace,
                Box::pin(tls_handshake(role, self.stream)),
            ).fuse() => outcome,
        };
        let tls_stream = match tls_outcome {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                warn!(
                    %label,
                    %peer,
                    error = ?e,
                    "WSS: TLS handshake failed"
                );
                return;
            }
            Err(_elapsed) => {
                warn!(
                    %label,
                    %peer,
                    grace = ?handshake_grace,
                    "WSS: TLS handshake exceeded handshake_grace"
                );
                return;
            }
        };

        // 2. WebSocket HTTP-Upgrade over the encrypted channel.
        // Remainder budget; if the TLS step consumed it all, fail fast.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            warn!(
                %label,
                %peer,
                "WSS: handshake budget exhausted by TLS step before WS upgrade"
            );
            return;
        }
        let upgrade_outcome = futures::select_biased! {
            () = ctx.shutdown.wait().fuse() => return,
            outcome = compio::time::timeout(
                remaining,
                Box::pin(ws_handshake(tls_stream, is_server, &peer, ws_config)),
            ).fuse() => outcome,
        };
        let mut ws = match upgrade_outcome {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                warn!(
                    %label,
                    %peer,
                    error = ?e,
                    "WSS: WebSocket upgrade failed"
                );
                return;
            }
            Err(_elapsed) => {
                warn!(
                    %label,
                    %peer,
                    remaining = ?remaining,
                    "WSS: WebSocket upgrade exceeded remaining handshake_grace"
                );
                return;
            }
        };

        // 3. Steady-state pump.
        run_pump(&mut ws, ctx).await;

        // 4. Cooperative close: WS Close frame + bounded TLS shutdown.
        drive_close(&mut ws, self.close_grace, label, &peer).await;
    }
}

/// Run the role-specific rustls handshake on `stream` and return the
/// encrypted [`TlsStream`].
async fn tls_handshake(role: TlsRole, stream: TcpStream) -> std::io::Result<TlsStream<TcpStream>> {
    match role {
        TlsRole::Server(cfg) => TlsAcceptor::from(cfg).accept(stream).await,
        TlsRole::Client {
            config,
            server_name,
        } => {
            let domain = server_name.to_str();
            TlsConnector::from(config).connect(&domain, stream).await
        }
    }
}

/// Drive the WebSocket HTTP-Upgrade exchange over the TLS-protected
/// channel.
///
/// Server: plain `accept_async_with_config`; the bus does not negotiate
/// any subprotocol. Client identity is established post-handshake by
/// the caller via the LOGIN command.
///
/// Client: sends an Upgrade request to `wss://localhost/`, validates
/// the 101 response.
async fn ws_handshake(
    tls_stream: TlsStream<TcpStream>,
    is_server: bool,
    peer: &str,
    ws_config: WebSocketConfig,
) -> Result<WebSocketStream<TcpStream>, tungstenite::Error> {
    // compio-ws 0.4 owns the TLS layer via `MaybeTlsStream<S: Splittable>`
    // (`TlsStream` itself is not `Splittable`, so it cannot be the WS
    // stream's `S`). Wrap the already-handshaked server/client `TlsStream`
    // as the `Tls` variant and let the WS layer drive it; the resulting
    // stream is `WebSocketStream<TcpStream>`, the same type the plaintext
    // WS transport uses.
    let stream = MaybeTlsStream::new_tls(tls_stream);
    if is_server {
        accept_async_with_config(stream, ws_config).await
    } else {
        let request = client_request(peer)?;
        let (ws, _resp) = client_async_with_config(request, stream, ws_config).await?;
        Ok(ws)
    }
}

/// Build the client-side Upgrade request: `wss://{peer}/`.
fn client_request(peer: &str) -> Result<tungstenite::http::Request<()>, tungstenite::Error> {
    use compio::ws::tungstenite::client::IntoClientRequest;

    // The peer field is a free-form trace label from the bus; for the
    // request URI fall back to "localhost" so tungstenite's host
    // validation does not reject exotic identifiers (replica ids,
    // hex-encoded client ids).
    let host = if peer.is_empty() || !peer.chars().all(is_hostname_char) {
        "localhost"
    } else {
        peer
    };
    let uri = format!("wss://{host}/");
    uri.into_client_request()
}

const fn is_hostname_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '-' || c == '.' || c == ':'
}

/// Per-iteration outcome of the single-task select.
enum PumpAction {
    Shutdown,
    Send(BusMessage),
    Recv(Result<WsMessage, tungstenite::Error>),
    MailboxClosed,
}

/// Drive the WSS connection until shutdown, peer Close, or an
/// unrecoverable error.
async fn run_pump(ws: &mut WebSocketStream<TcpStream>, ctx: ActorContext) {
    let ActorContext {
        in_tx,
        rx,
        shutdown,
        max_batch,
        max_message_size,
        label,
        peer,
        ..
    } = ctx;
    let mut shutdown_fut = Box::pin(shutdown.wait().fuse());
    let mut batch: Vec<BusMessage> = Vec::with_capacity(max_batch);

    loop {
        let action = {
            let read_fut = ws.read();
            let recv_fut = rx.recv();
            futures::pin_mut!(read_fut);
            futures::pin_mut!(recv_fut);

            futures::select_biased! {
                () = shutdown_fut.as_mut() => PumpAction::Shutdown,
                msg = recv_fut.fuse() => msg.map_or(PumpAction::MailboxClosed, PumpAction::Send),
                res = read_fut.fuse() => PumpAction::Recv(res),
            }
        };

        match action {
            PumpAction::Shutdown => {
                debug!(%label, %peer, "wss pump: shutdown observed");
                return;
            }
            PumpAction::MailboxClosed => {
                debug!(%label, %peer, "wss pump: mailbox closed");
                return;
            }
            PumpAction::Send(first) => {
                // Drain mailbox up to `max_batch` and flush once.
                // Each tungstenite `send` is one Binary frame; coalescing
                // the flush turns N TLS records into one writer wakeup
                // and avoids per-frame AEAD-tag amplification.
                batch.push(first);
                while batch.len() < max_batch {
                    match rx.try_recv() {
                        Ok(m) => batch.push(m),
                        Err(_) => break,
                    }
                }
                let drained = batch.len();
                let write_receipts: Vec<_> = batch
                    .iter_mut()
                    .filter_map(BusMessage::take_write_receipt)
                    .collect();
                #[expect(
                    clippy::iter_with_drain,
                    reason = "`drain(..)` consumes the batch in FIFO order and keeps its allocation \
                              for the next round; `into_iter` would move the buffer out"
                )]
                // One WS frame per message: tungstenite takes a single payload
                // buffer, so a multi-fragment frame is joined here (the only
                // record copy left on this plane; single-fragment frames move).
                for msg in batch.drain(..) {
                    let payload = Bytes::from_owner(msg.into_contiguous());
                    if let Err(e) = ws.send(WsMessage::Binary(payload)).await {
                        warn!(%label, %peer, error = ?e, batch_len = drained, "wss writer: send failed");
                        return;
                    }
                }
                if let Err(e) = ws.flush().await {
                    warn!(%label, %peer, error = ?e, batch_len = drained, "wss writer: flush failed");
                    return;
                }
                for receipt in write_receipts {
                    receipt.complete();
                }
            }
            PumpAction::Recv(Ok(msg)) => match msg {
                WsMessage::Binary(bytes) => {
                    match decode_consensus_frame(&bytes, max_message_size) {
                        Ok(frame) => {
                            if in_tx.send(frame).await.is_err() {
                                debug!(%label, %peer, "wss reader: inbound queue dropped");
                                return;
                            }
                        }
                        Err(e) => {
                            warn!(%label, %peer, error = ?e, "wss reader: bad consensus frame");
                            return;
                        }
                    }
                }
                WsMessage::Ping(_) | WsMessage::Pong(_) => {
                    // Tungstenite queues an auto-Pong for inbound Pings;
                    // `compio_ws::WebSocketStream::read` flushes before
                    // returning, so no explicit reply needed.
                }
                WsMessage::Close(_) => {
                    debug!(%label, %peer, "wss reader: peer initiated close");
                    return;
                }
                WsMessage::Text(_) | WsMessage::Frame(_) => {
                    warn!(%label, %peer, "wss reader: unexpected text/raw frame, closing");
                    return;
                }
            },
            PumpAction::Recv(Err(e)) => {
                debug!(%label, %peer, error = ?e, "wss reader: read error");
                return;
            }
        }
    }
}

/// Best-effort cooperative close: send WS Close frame, flush, then drop
/// the stream. Bounded by `close_grace`; on timeout the OS sends RST.
///
/// Shutdown is a transaction (no `select!` racing against the token).
async fn drive_close(
    ws: &mut WebSocketStream<TcpStream>,
    close_grace: Duration,
    label: &'static str,
    peer: &str,
) {
    // Three-step close: send the WS Close frame, drain tungstenite's
    // write buffer, then drive the inner TLS layer's shutdown
    // (close_notify + TCP `SHUT_WR`). Symmetric with `tcp_tls::drive_close`.
    // RFC 8446 §6.1 treats a missing `close_notify` as a truncation
    // hazard; relying on `WebSocketStream`'s Drop to tear down the TLS
    // half silently elides it. `WebSocketStream::get_mut` returns a
    // mutable borrow of the inner `TlsStream` without consuming the WS
    // wrapper, so the WS layer's Drop still runs after `drive_close`
    // returns. All three steps share a single `close_grace` budget;
    // mid-elapse the function returns early and Drop closes whatever
    // remains.
    if compio::time::timeout(close_grace, async {
        // Best effort: a peer that is gone cannot take the close frame.
        let _: Option<()> = ws.close(None).await.ok();
        let _: Option<()> = ws.flush().await.ok();
        let _: Option<()> = ws.get_mut().shutdown().await.ok();
    })
    .await
    .is_err()
    {
        warn!(
            %label,
            %peer,
            grace_ms = close_grace.as_millis(),
            "wss close: grace exceeded"
        );
    }
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    unused_results,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]
mod tests {
    use super::*;
    use crate::framing;
    use crate::lifecycle::Shutdown;
    use crate::transports::batch_test_support::{
        context_with_queued_frames, failed_write_batch_lens, shut_down_writes,
    };
    use crate::transports::tls::{
        client_config_builder, install_default_crypto_provider, self_signed_for_loopback,
        server_config_builder,
    };
    use async_channel::{Receiver, Sender, bounded};
    use compio::net::TcpListener;
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use rustls::RootCertStore;
    use server_common::MESSAGE_ALIGN;
    use server_common::Message;
    use server_common::iobuf::Frozen;
    use server_common::tracing_capture::logged_events_while;
    use std::net::SocketAddr;
    use std::os::fd::AsRawFd;
    use std::sync::OnceLock;

    fn ensure_provider() {
        static GUARD: OnceLock<()> = OnceLock::new();
        GUARD.get_or_init(install_default_crypto_provider);
    }

    fn server_cfg() -> (
        Arc<rustls::ServerConfig>,
        Vec<rustls::pki_types::CertificateDer<'static>>,
    ) {
        ensure_provider();
        let creds = self_signed_for_loopback();
        let cert_chain = creds.cert_chain.clone();
        let mut cfg = server_config_builder()
            .expect("server config builder")
            .with_no_client_auth()
            .with_single_cert(cert_chain.clone(), creds.key_der)
            .expect("server config");
        cfg.max_early_data_size = 0;
        (Arc::new(cfg), cert_chain)
    }

    fn client_cfg_trusting(
        server_cert_chain: &[rustls::pki_types::CertificateDer<'static>],
    ) -> Arc<rustls::ClientConfig> {
        ensure_provider();
        let mut roots = RootCertStore::empty();
        for cert in server_cert_chain {
            roots.add(cert.clone()).expect("add cert");
        }
        Arc::new(
            client_config_builder()
                .expect("client config builder")
                .with_root_certificates(Arc::new(roots))
                .with_no_client_auth(),
        )
    }

    async fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let server_addr: SocketAddr = listener.local_addr().expect("local_addr");
        let connect = TcpStream::connect(server_addr);
        let accept = listener.accept();
        let (client_res, accept_res) = futures::join!(connect, accept);
        let (server, _peer) = accept_res.expect("accept");
        (client_res.expect("connect"), server)
    }

    #[expect(clippy::cast_possible_truncation, reason = "`HEADER_SIZE` is 256")]
    fn header_only(command: Command) -> Frozen<MESSAGE_ALIGN> {
        Message::<GenericHeader>::new(HEADER_SIZE)
            .transmute_header(|_, h: &mut GenericHeader| {
                h.command = command;
                h.size = HEADER_SIZE as u32;
            })
            .into_frozen()
    }

    fn padded(command: Command, total_size: usize) -> Frozen<MESSAGE_ALIGN> {
        Message::<GenericHeader>::new(total_size)
            .transmute_header(|_, h: &mut GenericHeader| {
                h.command = command;
                h.size = u32::try_from(total_size).expect("test frame size fits u32");
            })
            .into_frozen()
    }

    fn drive(
        conn: WssTransportConn,
    ) -> (
        Sender<BusMessage>,
        Receiver<Message<GenericHeader>>,
        Shutdown,
        compio::runtime::JoinHandle<()>,
    ) {
        drive_with_cap(conn, framing::MAX_MESSAGE_SIZE)
    }

    fn drive_with_cap(
        conn: WssTransportConn,
        max_message_size: usize,
    ) -> (
        Sender<BusMessage>,
        Receiver<Message<GenericHeader>>,
        Shutdown,
        compio::runtime::JoinHandle<()>,
    ) {
        let (out_tx, out_rx) = bounded::<BusMessage>(16);
        let (in_tx, in_rx) = bounded::<Message<GenericHeader>>(16);
        let (shutdown, token) = Shutdown::new();
        let ctx = ActorContext {
            in_tx,
            rx: out_rx,
            shutdown: crate::lifecycle::FusedShutdown::single(token),
            conn_shutdown: shutdown.clone(),
            max_batch: 16,
            max_message_size,
            label: "test",
            peer: "localhost".to_owned(),
        };
        let handle = compio::runtime::spawn(async move { conn.run(ctx).await });
        (out_tx, in_rx, shutdown, handle)
    }

    #[compio::test]
    async fn wss_loopback_round_trip_with_self_signed_cert() {
        let (server_config, cert_chain) = server_cfg();
        let client_config = client_cfg_trusting(&cert_chain);
        let server_name: ServerName<'static> = "localhost".try_into().expect("server name");

        let (client_stream, server_stream) = connected_pair().await;
        let server_conn = WssTransportConn::new_server(server_stream, server_config);
        let client_conn = WssTransportConn::new_client(client_stream, client_config, server_name);

        let (server_out, server_in, server_shutdown, server_handle) = drive(server_conn);
        let (client_out, client_in, client_shutdown, client_handle) = drive(client_conn);

        client_out
            .send(header_only(Command::Request).into())
            .await
            .expect("client send");
        let received = compio::time::timeout(Duration::from_secs(5), server_in.recv())
            .await
            .expect("server recv within 5 s")
            .expect("server frame");
        assert_eq!(received.header().command, Command::Request);

        server_out
            .send(header_only(Command::Reply).into())
            .await
            .expect("server send");
        let reply = compio::time::timeout(Duration::from_secs(5), client_in.recv())
            .await
            .expect("client recv within 5 s")
            .expect("client frame");
        assert_eq!(reply.header().command, Command::Reply);

        server_shutdown.trigger();
        client_shutdown.trigger();
        let _ = compio::time::timeout(Duration::from_secs(5), server_handle).await;
        let _ = compio::time::timeout(Duration::from_secs(5), client_handle).await;
    }

    #[compio::test]
    async fn given_server_conn_when_shut_down_should_send_a_close_frame() {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair().await;
        let (_server_out, server_in, server_shutdown, server_handle) =
            drive(WssTransportConn::new_server(server_stream, server_config));
        let role = TlsRole::Client {
            config: client_cfg_trusting(&cert_chain),
            server_name: "localhost".try_into().expect("server name"),
        };
        let tls = tls_handshake(role, client_stream)
            .await
            .expect("client tls handshake");
        let mut client_ws = ws_handshake(tls, false, "localhost", WebSocketConfig::default())
            .await
            .expect("client upgrade");
        // A frame through proves the server left its handshake, which a
        // shutdown abandons without a close.
        client_ws
            .send(WsMessage::Binary(Bytes::from_owner(header_only(
                Command::Request,
            ))))
            .await
            .expect("client send");
        compio::time::timeout(Duration::from_secs(5), server_in.recv())
            .await
            .expect("server recv within 5 s")
            .expect("server frame");

        server_shutdown.trigger();
        compio::time::timeout(Duration::from_secs(5), server_handle)
            .await
            .expect("server exits within 5 s")
            .expect("server task does not panic");

        let closing = compio::time::timeout(Duration::from_secs(5), client_ws.read())
            .await
            .expect("client read within 5 s");
        assert!(matches!(closing, Ok(WsMessage::Close(_))), "{closing:?}");
    }

    #[compio::test]
    async fn wss_large_frame_round_trip() {
        const BODY_SIZE: usize = 1024 * 1024;
        let total = HEADER_SIZE + BODY_SIZE;

        let (server_config, cert_chain) = server_cfg();
        let client_config = client_cfg_trusting(&cert_chain);
        let server_name: ServerName<'static> = "localhost".try_into().expect("server name");

        let (client_stream, server_stream) = connected_pair().await;
        let server_conn = WssTransportConn::new_server(server_stream, server_config);
        let client_conn = WssTransportConn::new_client(client_stream, client_config, server_name);

        let (_server_out, server_in, server_shutdown, server_handle) = drive(server_conn);
        let (client_out, _client_in, client_shutdown, client_handle) = drive(client_conn);

        client_out
            .send(padded(Command::Request, total).into())
            .await
            .expect("client send 1 MiB");
        let received = compio::time::timeout(Duration::from_secs(15), server_in.recv())
            .await
            .expect("server recv within 15 s")
            .expect("server frame");
        assert_eq!(received.header().command, Command::Request);
        assert_eq!(received.header().size as usize, total);

        server_shutdown.trigger();
        client_shutdown.trigger();
        let _ = compio::time::timeout(Duration::from_secs(10), server_handle).await;
        let _ = compio::time::timeout(Duration::from_secs(10), client_handle).await;
    }

    #[compio::test]
    async fn wss_rejects_oversize_against_custom_cap() {
        const CUSTOM_CAP: usize = HEADER_SIZE + 1024;
        const OVER_CAP: usize = HEADER_SIZE + 64 * 1024;

        let (server_config, cert_chain) = server_cfg();
        let client_config = client_cfg_trusting(&cert_chain);
        let server_name: ServerName<'static> = "localhost".try_into().expect("server name");

        let (client_stream, server_stream) = connected_pair().await;
        let server_conn = WssTransportConn::new_server(server_stream, server_config);
        let client_conn = WssTransportConn::new_client(client_stream, client_config, server_name);

        let (_server_out, server_in, _server_shutdown, server_handle) =
            drive_with_cap(server_conn, CUSTOM_CAP);
        let (client_out, _client_in, _client_shutdown, client_handle) =
            drive_with_cap(client_conn, framing::MAX_MESSAGE_SIZE);

        client_out
            .send(padded(Command::Request, OVER_CAP).into())
            .await
            .expect("client send oversize");

        // Decode rejection tears the server pump down; join must complete
        // within the grace window and no frame must surface to in_rx.
        let join_res = compio::time::timeout(Duration::from_secs(15), server_handle).await;
        assert!(
            join_res.is_ok(),
            "server pump must exit on frame above max_message_size"
        );
        let recv_res = compio::time::timeout(Duration::from_millis(50), server_in.recv()).await;
        assert!(
            recv_res.is_err() || recv_res.expect("timeout outer").is_err(),
            "no frame should surface above the configured cap"
        );

        let _ = compio::time::timeout(Duration::from_secs(2), client_handle).await;
    }

    #[test]
    fn given_a_peer_label_when_building_the_upgrade_request_should_keep_only_a_hostname() {
        for (peer, uri) in [
            ("node-1.example:8090", "wss://node-1.example:8090/"),
            ("10.0.0.7", "wss://10.0.0.7/"),
            ("", "wss://localhost/"),
            ("replica_2", "wss://localhost/"),
            ("client 7", "wss://localhost/"),
        ] {
            let request = client_request(peer).expect("upgrade request");
            assert_eq!(request.uri().to_string(), uri, "peer {peer:?}");
        }
    }

    #[compio::test]
    async fn given_more_queued_frames_than_max_batch_when_a_send_fails_should_report_one_full_batch()
     {
        let (server_config, cert_chain) = server_cfg();
        let client_role = TlsRole::Client {
            config: client_cfg_trusting(&cert_chain),
            server_name: "localhost".try_into().expect("server name"),
        };
        let (client_stream, server_stream) = connected_pair().await;
        let server_fd = server_stream.as_raw_fd();
        let client = async {
            let tls = tls_handshake(client_role, client_stream)
                .await
                .expect("client tls handshake");
            ws_handshake(tls, false, "localhost", WebSocketConfig::default())
                .await
                .expect("client upgrade")
        };
        let server = async {
            let tls = tls_handshake(TlsRole::Server(server_config), server_stream)
                .await
                .expect("server tls handshake");
            ws_handshake(tls, true, "localhost", WebSocketConfig::default())
                .await
                .expect("server upgrade")
        };
        let (_client_ws, mut server_ws) = futures::join!(client, server);
        shut_down_writes(server_fd);

        let ((), events) =
            logged_events_while(run_pump(&mut server_ws, context_with_queued_frames())).await;

        assert_eq!(failed_write_batch_lens(&events), ["2"], "{events:?}");
    }
}
