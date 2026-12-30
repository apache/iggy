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

//! Transport abstraction for the `message_bus` wire planes.
//!
//! # Trait family
//!
//! - [`TransportListener`] binds a local address and yields inbound
//!   [`TransportConn`]s on `accept`.
//! - [`TransportConn`] is a single byte-oriented connection. Each
//!   transport owns its own internal task topology behind a single
//!   [`TransportConn::run`] entry point that consumes the connection,
//!   pushes inbound consensus frames into [`ActorContext::in_tx`], and
//!   drains outbound frames from [`ActorContext::rx`] until the bus tears
//!   the connection down.
//!
//! # Invariants the trait surface must preserve
//!
//! - **No-yield on caller-side**: producers call
//!   [`MessageBus::send_to_client`](crate::MessageBus::send_to_client) /
//!   [`send_to_replica`](crate::MessageBus::send_to_replica), which push
//!   onto a bounded `async_channel` and return `Ready` on the first
//!   poll. The single yield point in the wire path lives inside the
//!   transport's `run` body, invoked by the per-peer task.
//! - **Batch ordering**: each transport drains the per-peer
//!   `BusReceiver` in FIFO order, but the dispatch shape differs:
//!     * **TCP (vectored batch)** assembles up to `max_batch` frames
//!       (every fragment of each [`BusMessage`](crate::BusMessage), chunked at `IOV_MAX`
//!       iovecs) into `write_vectored_all` calls. The kernel may
//!       short-write the iovec set (so `writev` is not atomic), but FIFO
//!       order across the batch is preserved and any short or failed
//!       write tears the connection down rather than retrying on a
//!       half-written batch.
//!     * **TCP-TLS, WS, WSS (drain-and-flush)** drain the same
//!       `max_batch` window into a `Vec<BusMessage>` and then write
//!       each frame through the per-record API (`AsyncWriteExt::write_all`
//!       per fragment for TLS, `WebSocketStream::send` for WS / WSS, which
//!       joins a multi-fragment frame into one payload first) followed by
//!       ONE trailing `flush()` per batch. This avoids per-frame TCP/TLS
//!       record overhead while staying inside the per-record API
//!       constraints of those transports.
//!     * **QUIC (per-frame)** answers each request on its own
//!       bidirectional stream, and serves the streams of a peer at once.
//!       It writes each `BusMessage` fragment with a separate
//!       `SendStream::write_all` call; quinn coalesces at the datagram
//!       layer.
//!
//!   On TCP, TCP-TLS and WS / WSS, any write failure tears the connection
//!   down. On QUIC, it ends only the stream of that request.
//! - **Zero-copy `Frozen` ownership**: outbound frames are handed to
//!   the kernel without intermediate copies on plaintext TCP. WS / QUIC
//!   / TLS planes pay structural copies in their record layers; see the
//!   per-transport module rustdoc.
//!
//! # Design notes
//!
//! - `'static` bound on [`TransportConn`]: the conn is moved into a
//!   `compio::runtime::spawn`'d task by the installer, which requires
//!   owned data.
//! - fd-delegation (`F_DUPFD_CLOEXEC`) stays TCP-only and lives outside
//!   this trait (see [`crate::fd_transfer`]). Other transports terminate
//!   on shard 0 and forward `Frozen<MESSAGE_ALIGN>` over the inter-shard
//!   crossfire channel via [`crate::ReplicaForwardFn`].
//!
//! Per-transport impls live in
//! `transports/{tcp,tcp_tls,ws,wss,quic,ipc}.rs`.

#[cfg(target_os = "linux")]
pub mod ipc;
pub mod quic;
pub mod tcp;
pub mod tcp_tls;
pub mod tls;
pub mod ws;
pub mod wss;

use crate::lifecycle::{BusMessage, BusReceiver, FusedShutdown};
use async_channel::Sender;
use iggy_binary_protocol::GenericHeader;
use server_common::Message;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

/// Default wall-clock bound on a transport's cooperative close sequence.
/// Mirrors [`crate::MessageBusConfig::close_grace`]; single-connection callers
/// and tests that bypass the installer get the same default.
pub(in crate::transports) const DEFAULT_CLOSE_GRACE: Duration = Duration::from_secs(2);

/// Default wall-clock bound on a transport's pre-pump handshake. Mirrors
/// [`crate::MessageBusConfig::handshake_grace`]; single-connection callers and
/// tests that bypass the installer get the same DoS-hardening default.
pub(in crate::transports) const DEFAULT_HANDSHAKE_GRACE: Duration = Duration::from_secs(10);

/// Inbound listener. The accept loops in [`crate::replica::listener`]
/// and [`crate::client_listener`] invoke `accept` inside a `select!`
/// against the bus-wide shutdown token.
#[expect(
    async_fn_in_trait,
    reason = "implementors and callers run on one compio shard thread, so the futures need \
              no `Send` bound"
)]
pub trait TransportListener {
    /// Connection type produced by this listener.
    type Conn: TransportConn;

    /// Accept the next inbound connection.
    ///
    /// Returns once a peer has completed the transport-level handshake
    /// (TCP SYN/ACK; TLS; QUIC handshake). On the replica plane a
    /// plaintext `Ping` frame announcing `replica_id` runs on the
    /// returned connection, after this call.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] on socket faults. The caller logs and
    /// continues; a fatal error must be surfaced by dropping the
    /// listener rather than through this return value.
    async fn accept(&self) -> io::Result<(Self::Conn, SocketAddr)>;
}

/// Per-connection runtime context the bus hands to [`TransportConn::run`].
///
/// The transport is the single producer for `in_tx` (inbound framed
/// messages) and the single consumer of `rx` (outbound consensus frames
/// scheduled by the bus's `send_to_*` path). `shutdown` is a fused
/// signal merged from the bus-wide shutdown and the per-connection
/// shutdown that the installer triggers on insert-race.
pub struct ActorContext {
    /// Inbound channel: the transport pushes one decoded
    /// [`Message<GenericHeader>`] per received frame. The receiver side
    /// is owned by the installer's dispatch task, which forwards each
    /// message to the bus's per-plane handler (`MessageHandler` /
    /// `RequestHandler`).
    pub in_tx: Sender<Message<GenericHeader>>,
    /// Outbound channel: the bus's `send_to_*` path pushes [`BusMessage`](crate::BusMessage)
    /// frames into the matching `Sender`; the transport drains here.
    pub rx: BusReceiver,
    /// Cooperative cancellation. Fires on bus shutdown OR on
    /// per-connection shutdown (insert race); the transport must
    /// observe it on every blocking await on the wire, except that a
    /// write that already started may finish. If the peer does not read,
    /// the bus drops the task at the end of the drain budget.
    pub shutdown: FusedShutdown,
    /// Trigger handle for the per-connection shutdown that
    /// [`Self::shutdown`] folds in. Held by transports whose writer
    /// task wants to wake the reader on its own exit (panic or
    /// I/O failure) rather than waiting for the bus-wide token: a
    /// scopeguard inside the writer calls
    /// [`crate::lifecycle::Shutdown::trigger`] on exit, the watchdog
    /// observes the conn-side fire, and `libc::shutdown(SHUT_RD)`
    /// breaks the reader's parked `io_uring` read.
    pub conn_shutdown: crate::lifecycle::Shutdown,
    /// Maximum number of `BusMessage` entries coalesced into a single
    /// transport-level write. Capped at `IOV_MAX / 2` on plaintext TCP
    /// so the worst-case writev stays inside the syscall limit.
    pub max_batch: usize,
    /// Wire-level cap on a single framed message, in bytes. The
    /// transport rejects undersize / oversize frames and tears the
    /// connection down.
    pub max_message_size: usize,
    /// Plane label for tracing (`"replica"` or `"client"`). Static so
    /// tracing macros can format without an allocation.
    pub label: &'static str,
    /// Peer identifier for tracing (replica id as decimal, client id as
    /// `0x..` hex). Owned `String` because client ids serialize to 34
    /// chars and replicas to ≤ 3 chars; the cost is one allocation per
    /// installed connection.
    pub peer: String,
}

/// Single-connection handle produced by [`TransportListener::accept`]
/// or by a transport-specific dialer (`TcpStream::connect`, etc.).
///
/// `'static` so the conn can move into a `compio::runtime::spawn`'d
/// task.
#[expect(
    async_fn_in_trait,
    reason = "implementors and callers run on one compio shard thread, so the futures need \
              no `Send` bound"
)]
pub trait TransportConn: 'static {
    /// Take ownership of the connection, drive its internal reader and
    /// writer tasks until shutdown, EOF, or an unrecoverable I/O error.
    ///
    /// The transport must:
    ///
    /// - Push every decoded inbound frame into [`ActorContext::in_tx`]
    ///   in order.
    /// - Drain [`ActorContext::rx`] FIFO and write each batch to the
    ///   wire preserving that order; any short or failed write must
    ///   tear the connection down rather than continue on a partially
    ///   written batch.
    /// - Observe [`ActorContext::shutdown`] as its doc says, so the bus's
    ///   tear-down completes within the configured drain budget.
    ///
    /// Returns when the connection has terminated. Errors are logged
    /// internally; the join handle's `Result<()>` is the bus's only
    /// signal that the conn ended.
    async fn run(self, ctx: ActorContext);
}

/// Push `first` into `batch`, then greedily drain ready messages from `rx` up
/// to `max_batch` without yielding.
pub(in crate::transports) fn drain_batch(
    rx: &BusReceiver,
    first: BusMessage,
    max_batch: usize,
    batch: &mut Vec<BusMessage>,
) {
    batch.push(first);
    while batch.len() < max_batch {
        match rx.try_recv() {
            Ok(msg) => batch.push(msg),
            Err(_) => break,
        }
    }
}

/// Drives a pump into a failed write with more frames queued than one batch
/// holds, so the `batch_len` of the failure warning shows the batch size.
#[cfg(test)]
pub(crate) mod batch_test_support {
    use super::ActorContext;
    use crate::framing;
    use crate::lifecycle::{BusMessage, FusedShutdown, Shutdown};
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use server_common::Message;
    use server_common::tracing_capture::LoggedEvent;
    use std::os::fd::RawFd;

    pub const MAX_BATCH: usize = 2;
    /// One more than [`MAX_BATCH`], so a correct pump writes two batches.
    pub const QUEUED_FRAMES: usize = 3;

    /// A pump context with [`QUEUED_FRAMES`] frames in its mailbox and the
    /// sender dropped, so a pump whose writes succeed ends once they are out.
    pub fn context_with_queued_frames() -> ActorContext {
        let (out_tx, out_rx) = async_channel::bounded::<BusMessage>(QUEUED_FRAMES);
        for _ in 0..QUEUED_FRAMES {
            let frame = Message::<GenericHeader>::new(HEADER_SIZE).transmute_header(
                |_, header: &mut GenericHeader| {
                    header.command = Command::Prepare;
                    header.size = u32::try_from(HEADER_SIZE).expect("a header fits in u32");
                },
            );
            out_tx
                .try_send(frame.into_frozen().into())
                .expect("the mailbox holds every queued frame");
        }
        let (in_tx, _in_rx) = async_channel::bounded::<Message<GenericHeader>>(1);
        let (shutdown, token) = Shutdown::new();
        ActorContext {
            in_tx,
            rx: out_rx,
            shutdown: FusedShutdown::single(token),
            conn_shutdown: shutdown,
            max_batch: MAX_BATCH,
            max_message_size: framing::MAX_MESSAGE_SIZE,
            label: "test",
            peer: "test".to_owned(),
        }
    }

    /// Every later write on `fd` fails with `EPIPE`, while reads still wait
    /// for the peer.
    #[expect(
        unsafe_code,
        reason = "shutdown(2) changes only the state of the socket that the caller's stream \
                  owns and keeps open"
    )]
    pub fn shut_down_writes(fd: RawFd) {
        // SAFETY: shutdown(2) changes only the state of the socket that the
        // caller's stream owns and keeps open.
        let rc = unsafe { libc::shutdown(fd, libc::SHUT_WR) };
        assert_eq!(rc, 0, "SHUT_WR: {}", std::io::Error::last_os_error());
    }

    /// The `batch_len` of every warning about a failed write.
    pub fn failed_write_batch_lens(events: &[LoggedEvent]) -> Vec<&str> {
        events
            .iter()
            .filter(|event| event.level == tracing::Level::WARN)
            .filter_map(|event| event.field("batch_len"))
            .collect()
    }
}

/// Shared loopback test helpers for transport unit tests.
#[cfg(test)]
pub(in crate::transports) mod test_support {
    use super::{ActorContext, TransportConn};
    use crate::framing;
    use crate::lifecycle::{BusMessage, FusedShutdown, Shutdown};
    use async_channel::{Receiver, Sender, bounded};
    use compio::net::{TcpListener, TcpStream};
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use server_common::iobuf::Frozen;
    use server_common::{MESSAGE_ALIGN, Message};

    pub type DrivenConn = (
        Sender<BusMessage>,
        Receiver<Message<GenericHeader>>,
        Shutdown,
        compio::runtime::JoinHandle<()>,
    );

    #[expect(clippy::cast_possible_truncation, reason = "`HEADER_SIZE` is 256")]
    pub fn header_only(command: Command) -> Frozen<MESSAGE_ALIGN> {
        Message::<GenericHeader>::new(HEADER_SIZE)
            .transmute_header(|_, h: &mut GenericHeader| {
                h.command = command;
                h.size = HEADER_SIZE as u32;
            })
            .into_frozen()
    }

    pub fn padded(command: Command, total_size: usize) -> Frozen<MESSAGE_ALIGN> {
        Message::<GenericHeader>::new(total_size)
            .transmute_header(|_, h: &mut GenericHeader| {
                h.command = command;
                h.size = u32::try_from(total_size).expect("test frame size fits u32");
            })
            .into_frozen()
    }

    pub async fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let connect = TcpStream::connect(addr);
        let accept = listener.accept();
        let (client_res, accept_res) = futures::join!(connect, accept);
        let (server, _peer) = accept_res.expect("accept");
        (client_res.expect("connect"), server)
    }

    pub fn drive<C: TransportConn>(conn: C) -> DrivenConn {
        drive_with_cap(conn, framing::MAX_MESSAGE_SIZE)
    }

    pub fn drive_with_cap<C: TransportConn>(conn: C, max_message_size: usize) -> DrivenConn {
        let (out_tx, out_rx) = bounded::<BusMessage>(16);
        let (in_tx, in_rx) = bounded::<Message<GenericHeader>>(16);
        let (shutdown, token) = Shutdown::new();
        let ctx = ActorContext {
            in_tx,
            rx: out_rx,
            shutdown: FusedShutdown::single(token),
            conn_shutdown: shutdown.clone(),
            max_batch: 16,
            max_message_size,
            label: "test",
            peer: "localhost".to_owned(),
        };
        let handle = compio::runtime::spawn(async move { conn.run(ctx).await });
        (out_tx, in_rx, shutdown, handle)
    }
}
