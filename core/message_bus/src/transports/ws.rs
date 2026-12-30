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

//! Plaintext WS transport: `compio_ws::WebSocketStream<TcpStream>`
//! driven by a single connection task per peer.
//!
//! # Architecture
//!
//! Replaces the prior post-handshake unwrap-to-bare-TcpStream + manual
//! RFC 6455 frame parser with the compio-native stack:
//!
//! 1. The HTTP-Upgrade handshake runs externally
//!    (`installer::install_client_ws_fd` calls
//!    `compio_ws::accept_async`); the resulting
//!    `WebSocketStream<TcpStream>` is handed to [`WsTransportConn::new_server`].
//! 2. A single connection task owns the `WebSocketStream` and
//!    `select!`s over the bus shutdown token, the outbound mailbox,
//!    and `ws.read()`.
//! 3. On shutdown the task sends a WS Close frame, flushes, and drops.
//!
//! # Cancel safety
//!
//! The pump is a concurrent duplex `select_biased!` over shutdown, the
//! outbound mailbox (`rx`), and an inbound `ws.read()`; the losing arm's
//! future is dropped each iteration. This is safe on `compio_ws` 0.4 /
//! `compio-io >= 0.10`:
//!
//! * `WebSocketStream::read` lifts the decoded `Message` into the
//!   stream's `next_item` cancel-buffer before any flush await, so a
//!   dropped `read()` never loses an already-decoded frame.
//! * `compio-io 0.10`'s `SyncStream` restores its read buffer on drop,
//!   fixing the 0.9.1 bug where a cancelled `fill_read_buf` left the
//!   buffer `None` and the next read panicked
//!   `"buffer was submitted for io and never returned"`.
//!
//! (History: under the 0.3.1 / 0.9.1 stack the read was NOT cancel-safe,
//! so this pump had to run serialized request->reply with an out-of-band
//! `libc::shutdown(SHUT_RD)` watchdog to avoid ever dropping the read.
//! The 0.4 bump removed both workarounds.)
//!
//! `rx.recv()` and the shutdown future are likewise cancel-safe. Sends
//! run to completion outside the `select!`.
//!
//! # Pings
//!
//! Inbound `Message::Ping` is queued by tungstenite as an auto-Pong
//! reply; the `WebSocketStream::read` flush before delivery drains the
//! queue, so the application code only needs to ignore Pings. No
//! explicit Pong send required.

use super::{ActorContext, DEFAULT_CLOSE_GRACE, TransportConn};
use crate::lifecycle::BusMessage;
use async_channel::Sender;
use bytes::Bytes;
use compio::net::TcpStream;
use compio::ws::WebSocketStream;
use compio::ws::tungstenite::{self, Message as WsMessage};
use futures::FutureExt;
use iggy_binary_protocol::{GenericHeader, read_size_field};
use server_common::{MESSAGE_ALIGN, Message};
use std::ops::ControlFlow;
use std::pin::pin;
use std::time::Duration;
use tracing::{debug, warn};

/// Errors decoded from a WS `Message::Binary` payload.
#[derive(Debug)]
enum FrameDecodeError {
    BadHeader,
    BadSize,
}

/// Decode one consensus `Message<GenericHeader>` from a raw WS Binary
/// payload. Used by [`run_pump`] for both WS and WSS connections.
///
/// `max_message_size` is the per-bus wire cap threaded through
/// [`ActorContext::max_message_size`]; an operator-lowered limit must
/// reject the same way TCP/QUIC paths do (see `framing::read_message`).
fn decode_consensus_frame(
    body: &[u8],
    max_message_size: usize,
) -> Result<Message<GenericHeader>, FrameDecodeError> {
    if body.len() < iggy_binary_protocol::HEADER_SIZE {
        return Err(FrameDecodeError::BadHeader);
    }
    let total_size = read_size_field(body).ok_or(FrameDecodeError::BadHeader)? as usize;
    if !(iggy_binary_protocol::HEADER_SIZE..=max_message_size).contains(&total_size)
        || total_size != body.len()
    {
        return Err(FrameDecodeError::BadSize);
    }
    // `Message<GenericHeader>` requires `MESSAGE_ALIGN`-aligned backing
    // memory; the alignment exists so storage-path reads can land
    // straight into io_uring O_DIRECT buffers without a bounce copy. WS
    // payloads have no alignment guarantee, so the only way to satisfy
    // the invariant is one allocate-and-copy here.
    let owned = server_common::iobuf::Owned::<MESSAGE_ALIGN>::copy_from_slice(body);
    Message::<GenericHeader>::try_from(owned).map_err(|_| FrameDecodeError::BadHeader)
}

/// A single WebSocket connection.
///
/// Holds an already-upgraded `WebSocketStream<TcpStream>`. Construct
/// with [`Self::new_server`] for accepted server-role connections or
/// [`Self::new_client`] for outbound dialer paths / tests.
pub struct WsTransportConn {
    stream: WebSocketStream<TcpStream>,
    close_grace: Duration,
}

impl WsTransportConn {
    /// A server-role connection on a stream the listener already upgraded.
    #[must_use]
    pub const fn new_server(stream: WebSocketStream<TcpStream>) -> Self {
        Self {
            stream,
            close_grace: DEFAULT_CLOSE_GRACE,
        }
    }

    /// A client-role connection on a stream the dialer already upgraded.
    #[must_use]
    pub const fn new_client(stream: WebSocketStream<TcpStream>) -> Self {
        Self {
            stream,
            close_grace: DEFAULT_CLOSE_GRACE,
        }
    }

    /// Override the wall-clock bound on the close sequence.
    #[must_use]
    pub const fn with_close_grace(mut self, close_grace: Duration) -> Self {
        self.close_grace = close_grace;
        self
    }
}

impl TransportConn for WsTransportConn {
    async fn run(self, ctx: ActorContext) {
        let label = ctx.label;
        let peer = ctx.peer.clone();
        let mut ws = self.stream;
        run_pump(&mut ws, ctx, "ws").await;
        drive_close(&mut ws, self.close_grace, label, &peer).await;
    }
}

/// Per-iteration outcome of the single-task select.
enum PumpAction {
    Shutdown,
    Send(BusMessage),
    Recv(Result<WsMessage, tungstenite::Error>),
    MailboxClosed,
}

#[derive(Clone, Copy)]
struct WsPumpLog<'a> {
    transport: &'static str,
    label: &'static str,
    peer: &'a str,
}

/// Drive a WS or WSS connection until shutdown, peer Close, or an
/// unrecoverable error. `transport` (`"ws"` or `"wss"`) identifies the
/// plane in logs.
///
/// Concurrent duplex pump: a single `select_biased!` races the shutdown
/// token, the outbound mailbox (`rx`), and an inbound `ws.read()`. The
/// losing arm's future is dropped each iteration.
///
/// Cancel safety: `compio_ws::WebSocketStream::read` (0.4) is cancel-safe:
/// it lifts the decoded `Message` into the stream's `next_item` buffer
/// before any flush await, and the underlying `compio-io >= 0.10`
/// `SyncStream` restores its read buffer on drop. Dropping the read
/// future when the `recv`/`shutdown` arm wins therefore neither loses a
/// decoded frame nor poisons the buffer. `rx.recv()` and the shutdown
/// future are likewise cancel-safe. Sends run to completion outside the
/// `select!`.
pub(in crate::transports) async fn run_pump(
    ws: &mut WebSocketStream<TcpStream>,
    ctx: ActorContext,
    transport: &'static str,
) {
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
    let log = WsPumpLog {
        transport,
        label,
        peer: &peer,
    };
    let mut shutdown_fut = pin!(shutdown.wait().fuse());
    let mut batch: Vec<BusMessage> = Vec::with_capacity(max_batch);
    let mut write_receipts = Vec::new();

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
                debug!(%label, %peer, "{transport} pump: shutdown observed");
                return;
            }
            PumpAction::MailboxClosed => {
                debug!(%label, %peer, "{transport} pump: mailbox closed");
                return;
            }
            PumpAction::Send(first) => {
                // Drain mailbox up to `max_batch` and flush once.
                // tungstenite buffers each `send` into its outbound queue;
                // a single trailing `flush` coalesces the writev / TLS records.
                batch.push(first);
                while batch.len() < max_batch {
                    match rx.try_recv() {
                        Ok(m) => batch.push(m),
                        Err(_) => break,
                    }
                }
                write_receipts.extend(batch.iter_mut().filter_map(BusMessage::take_write_receipt));
                if send_ws_batch(ws, &mut batch, log).await.is_break() {
                    return;
                }
                #[expect(
                    clippy::iter_with_drain,
                    reason = "`drain(..)` keeps the receipt allocation for the next round"
                )]
                for receipt in write_receipts.drain(..) {
                    receipt.complete();
                }
            }
            PumpAction::Recv(Ok(msg)) => {
                if handle_ws_message(msg, &in_tx, max_message_size, log)
                    .await
                    .is_break()
                {
                    return;
                }
            }
            PumpAction::Recv(Err(e)) => {
                debug!(%label, %peer, error = ?e, "{transport} reader: read error");
                return;
            }
        }
    }
}

async fn send_ws_batch(
    ws: &mut WebSocketStream<TcpStream>,
    batch: &mut Vec<BusMessage>,
    log: WsPumpLog<'_>,
) -> ControlFlow<()> {
    let WsPumpLog {
        transport,
        label,
        peer,
    } = log;
    let drained = batch.len();
    // One WS frame per message: tungstenite takes a single payload
    // buffer, so a multi-fragment frame is joined here (the only
    // record copy left on this plane; single-fragment frames move).
    for msg in batch.drain(..) {
        let payload = Bytes::from_owner(msg.into_contiguous());
        if let Err(e) = ws.send(WsMessage::Binary(payload)).await {
            warn!(%label, %peer, error = ?e, batch_len = drained, "{transport} writer: send failed");
            return ControlFlow::Break(());
        }
    }
    if let Err(e) = ws.flush().await {
        warn!(%label, %peer, error = ?e, batch_len = drained, "{transport} writer: flush failed");
        return ControlFlow::Break(());
    }
    ControlFlow::Continue(())
}

async fn handle_ws_message(
    msg: WsMessage,
    in_tx: &Sender<Message<GenericHeader>>,
    max_message_size: usize,
    log: WsPumpLog<'_>,
) -> ControlFlow<()> {
    let WsPumpLog {
        transport,
        label,
        peer,
    } = log;
    match msg {
        WsMessage::Binary(bytes) => match decode_consensus_frame(&bytes, max_message_size) {
            Ok(frame) => {
                if in_tx.send(frame).await.is_err() {
                    debug!(%label, %peer, "{transport} reader: inbound queue dropped");
                    return ControlFlow::Break(());
                }
            }
            Err(e) => {
                warn!(%label, %peer, error = ?e, "{transport} reader: bad consensus frame");
                return ControlFlow::Break(());
            }
        },
        WsMessage::Ping(_) | WsMessage::Pong(_) => {
            // Tungstenite queues an auto-Pong for inbound Pings;
            // `read()` flushes before delivery so no explicit reply.
        }
        WsMessage::Close(_) => {
            debug!(%label, %peer, "{transport} reader: peer initiated close");
            return ControlFlow::Break(());
        }
        WsMessage::Text(_) | WsMessage::Frame(_) => {
            warn!(%label, %peer, "{transport} reader: unexpected text/raw frame, closing");
            return ControlFlow::Break(());
        }
    }
    ControlFlow::Continue(())
}

/// Best-effort cooperative close: send WS Close frame, flush, then drop
/// the stream. Bounded by `close_grace`; on timeout the OS sends RST.
async fn drive_close(
    ws: &mut WebSocketStream<TcpStream>,
    close_grace: Duration,
    label: &'static str,
    peer: &str,
) {
    if compio::time::timeout(close_grace, async {
        // Best effort: a peer that is gone cannot take the close frame.
        let _: Option<()> = ws.close(None).await.ok();
        let _: Option<()> = ws.flush().await.ok();
    })
    .await
    .is_err()
    {
        warn!(
            %label,
            %peer,
            grace_ms = close_grace.as_millis(),
            "ws close: grace exceeded"
        );
    }
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]
mod tests {
    use super::*;
    use crate::framing;
    use crate::lifecycle::Shutdown;
    use crate::transports::batch_test_support::{
        context_with_queued_frames, failed_write_batch_lens, shut_down_writes,
    };
    use async_channel::{Receiver, Sender, bounded};
    use compio::net::TcpListener;
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use server_common::Message;
    use server_common::iobuf::Frozen;
    use server_common::tracing_capture::logged_events_while;
    use std::os::fd::{AsRawFd, RawFd};
    use std::time::Duration;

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

    async fn ws_pair() -> (WebSocketStream<TcpStream>, WebSocketStream<TcpStream>) {
        let (client, server, _server_fd) = ws_pair_with_server_fd().await;
        (client, server)
    }

    /// The raw fd is the server's socket, which the stream hides.
    async fn ws_pair_with_server_fd() -> (
        WebSocketStream<TcpStream>,
        WebSocketStream<TcpStream>,
        RawFd,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let connect = async {
            let stream = TcpStream::connect(addr).await.expect("connect");
            let (ws, _resp) = compio_ws::client_async("ws://127.0.0.1/", stream)
                .await
                .expect("client_async");
            ws
        };
        let accept = async {
            let (stream, _peer) = listener.accept().await.expect("accept");
            let fd = stream.as_raw_fd();
            (
                compio_ws::accept_async(stream).await.expect("accept_async"),
                fd,
            )
        };
        let (client, (server, server_fd)) = futures::join!(connect, accept);
        (client, server, server_fd)
    }

    fn drive(
        conn: WsTransportConn,
    ) -> (
        Sender<BusMessage>,
        Receiver<Message<GenericHeader>>,
        Shutdown,
        compio::runtime::JoinHandle<()>,
    ) {
        drive_with_cap(conn, framing::MAX_MESSAGE_SIZE)
    }

    fn drive_with_cap(
        conn: WsTransportConn,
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
            peer: "test".to_owned(),
        };
        let handle = compio::runtime::spawn(async move { conn.run(ctx).await });
        (out_tx, in_rx, shutdown, handle)
    }

    /// Raw-send a consensus frame over a client `WebSocketStream` (the
    /// production WS transport is server-role only, so tests drive the
    /// client side directly rather than through `run()`).
    async fn raw_send(ws: &mut WebSocketStream<TcpStream>, frame: Frozen<MESSAGE_ALIGN>) {
        ws.send(WsMessage::Binary(Bytes::from_owner(frame)))
            .await
            .expect("client raw send");
    }

    /// Raw-read one consensus frame from a client `WebSocketStream`.
    async fn raw_recv(ws: &mut WebSocketStream<TcpStream>) -> Message<GenericHeader> {
        loop {
            match ws.read().await.expect("client raw read") {
                WsMessage::Binary(bytes) => {
                    return decode_consensus_frame(&bytes, framing::MAX_MESSAGE_SIZE)
                        .expect("decode client frame");
                }
                WsMessage::Ping(_) | WsMessage::Pong(_) => {}
                other @ (WsMessage::Text(_) | WsMessage::Close(_) | WsMessage::Frame(_)) => {
                    panic!("unexpected client ws frame: {other:?}")
                }
            }
        }
    }

    #[compio::test]
    async fn ws_loopback_round_trip() {
        let (mut client_ws, server_ws) = ws_pair().await;
        let server_conn = WsTransportConn::new_server(server_ws);
        let (server_out, server_in, server_shutdown, server_handle) = drive(server_conn);

        // Client raw-sends a Request; the server pump reads it.
        raw_send(&mut client_ws, header_only(Command::Request)).await;
        let received = compio::time::timeout(Duration::from_secs(5), server_in.recv())
            .await
            .expect("server recv within 5 s")
            .expect("server frame");
        assert_eq!(received.header().command, Command::Request);

        // Server replies via its outbound mailbox; the pump writes the
        // reply back on the WebSocket stream and the client reads it.
        server_out
            .send(header_only(Command::Reply).into())
            .await
            .expect("server send");
        let reply = compio::time::timeout(Duration::from_secs(5), raw_recv(&mut client_ws))
            .await
            .expect("client recv within 5 s");
        assert_eq!(reply.header().command, Command::Reply);

        server_shutdown.trigger();
        let _ = compio::time::timeout(Duration::from_secs(5), server_handle).await;
    }

    #[compio::test]
    async fn ws_large_frame_round_trip() {
        const BODY_SIZE: usize = 1024 * 1024;
        let total = HEADER_SIZE + BODY_SIZE;

        let (mut client_ws, server_ws) = ws_pair().await;
        let server_conn = WsTransportConn::new_server(server_ws);
        let (_server_out, server_in, server_shutdown, server_handle) = drive(server_conn);

        raw_send(&mut client_ws, padded(Command::Request, total)).await;
        let received = compio::time::timeout(Duration::from_secs(15), server_in.recv())
            .await
            .expect("server recv within 15 s")
            .expect("server frame");
        assert_eq!(received.header().command, Command::Request);
        assert_eq!(received.header().size as usize, total);

        server_shutdown.trigger();
        let _ = compio::time::timeout(Duration::from_secs(10), server_handle).await;
    }

    #[compio::test]
    async fn ws_rejects_oversize_against_custom_cap() {
        const CUSTOM_CAP: usize = HEADER_SIZE + 1024;
        const OVER_CAP: usize = HEADER_SIZE + 64 * 1024;

        let (mut client_ws, server_ws) = ws_pair().await;
        let server_conn = WsTransportConn::new_server(server_ws);
        let (_server_out, server_in, _server_shutdown, server_handle) =
            drive_with_cap(server_conn, CUSTOM_CAP);

        raw_send(&mut client_ws, padded(Command::Request, OVER_CAP)).await;

        // Decode rejection tears the server pump down; join must complete
        // within the grace window and no frame must surface to in_rx.
        let join_res = compio::time::timeout(Duration::from_secs(5), server_handle).await;
        assert!(
            join_res.is_ok(),
            "server pump must exit on frame above max_message_size"
        );
        let recv_res = compio::time::timeout(Duration::from_millis(50), server_in.recv()).await;
        assert!(
            recv_res.is_err() || recv_res.expect("timeout outer").is_err(),
            "no frame should surface above the configured cap"
        );
    }

    #[compio::test]
    async fn given_server_conn_when_shut_down_should_send_a_close_frame() {
        let (mut client_ws, server_ws) = ws_pair().await;
        let (_server_out, _server_in, server_shutdown, server_handle) =
            drive(WsTransportConn::new_server(server_ws));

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
    async fn ws_shutdown_exits_promptly() {
        let (client_ws, server_ws) = ws_pair().await;
        let server_conn = WsTransportConn::new_server(server_ws);
        let client_conn = WsTransportConn::new_client(client_ws);

        let (_server_out, _server_in, server_shutdown, server_handle) = drive(server_conn);
        let (_client_out, _client_in, client_shutdown, client_handle) = drive(client_conn);

        server_shutdown.trigger();
        client_shutdown.trigger();
        let server_done = compio::time::timeout(Duration::from_secs(5), server_handle).await;
        let client_done = compio::time::timeout(Duration::from_secs(5), client_handle).await;
        assert!(
            server_done.is_ok(),
            "server must exit within 5 s of shutdown"
        );
        assert!(
            client_done.is_ok(),
            "client must exit within 5 s of shutdown"
        );
    }

    #[compio::test]
    async fn given_more_queued_frames_than_max_batch_when_a_send_fails_should_report_one_full_batch()
     {
        let (_client, mut server, server_fd) = ws_pair_with_server_fd().await;
        shut_down_writes(server_fd);

        let ((), events) =
            logged_events_while(run_pump(&mut server, context_with_queued_frames(), "ws")).await;

        assert_eq!(failed_write_batch_lens(&events), ["2"], "{events:?}");
    }
}
