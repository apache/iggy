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

//! TCP impl of the [`super::TransportConn`] / [`super::TransportListener`]
//! traits.
//!
//! Behavior-preserving wrappers around `compio::net::TcpListener` and
//! `compio::net::TcpStream`. `TcpTransportConn::run` splits the stream
//! into owned read / write halves, spawns a reader task that calls
//! [`framing::read_message`] and forwards each decoded frame to
//! `ActorContext::in_tx`, and a writer task that drains
//! `ActorContext::rx`, batches up to `max_batch` frames per submission,
//! and emits them via `compio::io::AsyncWriteExt::write_vectored_all`
//! (one writev in the common case, looping on short writes; zero
//! intermediate copies of `Frozen`).
//!
//! The replica plane wraps its read half through
//! `TcpTransportConn::with_replica_read`: socket reads are counted on
//! every link, and above a nonzero `replica_read_buffer_size` one read
//! fills a buffer the framing layer then decodes many frames out of. The
//! client plane keeps the bare read half.

use super::{ActorContext, TransportConn, TransportListener};
use crate::ReplicaReadStats;
use crate::framing;
use crate::lifecycle::BusMessage;
use compio::BufResult;
use compio::buf::IoBufMut;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use compio::runtime::fd::PollFd;
use futures::FutureExt;
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::{Frozen, IOV_MAX};
use std::io;
use std::mem;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::pin::pin;
use std::rc::Rc;
use tracing::{debug, error, trace};

/// Inbound TCP listener wrapper.
///
/// Constructed from an already-bound [`TcpListener`] so the caller
/// keeps control over socket options (`SO_REUSEPORT`, `nodelay`,
/// `keepalive`) via `compio::net::SocketOpts`. See
/// [`crate::replica::listener::bind`] and
/// [`crate::client_listener::tcp::bind`] for the canonical construction.
///
/// Currently only used by trait-conformance tests; production `accept`
/// loops in [`crate::replica::listener`] / [`crate::client_listener`]
/// drive a raw `TcpListener` directly. Kept `pub(crate)` so the
/// `TransportListener` impl below is actually exercisable; the
/// `dead_code` expectation is intentional and will fall away when the listener
/// loops migrate behind the trait.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "only the trait-conformance tests build it until the accept loops move \
                  behind the trait"
    )
)]
pub(crate) struct TcpTransportListener {
    inner: TcpListener,
}

impl TcpTransportListener {
    #[must_use]
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "only the trait-conformance tests build it until the accept loops move \
                      behind the trait"
        )
    )]
    pub(crate) const fn new(inner: TcpListener) -> Self {
        Self { inner }
    }
}

impl TransportListener for TcpTransportListener {
    type Conn = TcpTransportConn;

    async fn accept(&self) -> io::Result<(Self::Conn, SocketAddr)> {
        let (stream, addr) = self.inner.accept().await?;
        Ok((TcpTransportConn::new(stream), addr))
    }
}

/// Single TCP connection.
///
/// Produced by [`TcpTransportListener::accept`] or by wrapping the
/// result of a `TcpStream::connect` on the dialer path. Takes ownership
/// of the stream; [`TransportConn::run`] consumes it and drives both
/// reader and writer tasks internally.
pub(crate) struct TcpTransportConn {
    stream: TcpStream,
    /// Replica plane only: read-ahead capacity in bytes (0 selects the
    /// unbuffered path) paired with the link's socket-read counters.
    /// `None` on the client plane, which never wraps its read half.
    replica_read: Option<(usize, Rc<ReplicaReadStats>)>,
}

impl TcpTransportConn {
    #[must_use]
    pub(crate) const fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            replica_read: None,
        }
    }

    /// Count socket reads on this link, and read ahead into a buffer of
    /// `capacity` bytes when that is nonzero.
    ///
    /// Called only from the replica installer. The client installer
    /// stays on [`Self::new`], so no client connection pays for either.
    #[must_use]
    pub(crate) fn with_replica_read(
        mut self,
        capacity: usize,
        stats: Rc<ReplicaReadStats>,
    ) -> Self {
        self.replica_read = Some((capacity, stats));
        self
    }
}

impl TransportConn for TcpTransportConn {
    async fn run(self, ctx: ActorContext) {
        let Self {
            stream,
            replica_read,
        } = self;
        // Capture a refcounted poll fd BEFORE `into_split` so the
        // shutdown watchdog can wake the reader's parked io_uring read
        // SQE via `libc::shutdown(SHUT_RD)`. No `select!` over a TCP
        // read on a still-alive connection: the in-flight read returns
        // `Ok(0)` naturally rather than being cancelled (compio's
        // io_uring read is not cancel-safe in the protocol sense).
        // compio 0.19 dropped `TcpStream::to_shared_fd`; `to_poll_fd`
        // gives an equivalently refcounted fd handle (PollFd: AsRawFd).
        let poll_fd = stream.to_poll_fd().ok();
        let (read_half, write_half) = stream.into_split();
        let ActorContext {
            in_tx,
            rx,
            shutdown,
            conn_shutdown,
            max_batch,
            max_message_size,
            label,
            peer,
        } = ctx;

        if let Some(poll_fd) = poll_fd {
            spawn_shutdown_watchdog(poll_fd, shutdown.clone(), label, peer.clone());
        }

        let writer_shutdown = shutdown;
        let reader_peer = peer.clone();
        let reader_handle = match replica_read {
            Some((capacity, stats)) => compio::runtime::spawn(reader_loop(
                ReadAhead::new(capacity, CountingRead::new(read_half, Rc::clone(&stats))),
                in_tx,
                max_message_size,
                Some(stats),
                "tcp",
                label,
                reader_peer,
            )),
            None => compio::runtime::spawn(reader_loop(
                read_half,
                in_tx,
                max_message_size,
                None,
                "tcp",
                label,
                reader_peer,
            )),
        };
        let writer_handle = compio::runtime::spawn(writer_loop(
            write_half,
            rx,
            writer_shutdown,
            conn_shutdown,
            max_batch,
            label,
            peer,
        ));
        // compio catches a panic of either task; the scopeguards of the
        // installer clean up after it, so the payload is not needed here.
        let _: Option<()> = reader_handle.await.ok();
        let _: Option<()> = writer_handle.await.ok();
    }
}

/// Spawn a detached watchdog that calls `libc::shutdown(fd, SHUT_RD)`
/// when the shutdown token fires. The reader's pending `io_uring`
/// read SQE then completes with `Ok(0)`, the reader observes EOF, and the
/// reader loop exits without ever sitting inside a `select!` over a
/// TCP read.
///
/// On a natural-EOF run (peer closed first) the watchdog stays parked
/// until the bus-wide shutdown token ultimately fires; the resulting
/// `libc::shutdown` on a fd whose socket is already closed is benign
/// (returns ENOTCONN). All TCP-family transports converge on this
/// shutdown model: the reader never sits inside a `select!` against the
/// shutdown token; the watchdog wakes the parked `io_uring` read instead.
#[expect(
    unsafe_code,
    reason = "`poll_fd` keeps the kernel fd open across the shutdown(2) call, and SHUT_RD \
              only wakes the parked read"
)]
fn spawn_shutdown_watchdog(
    poll_fd: PollFd<socket2::Socket>,
    shutdown: crate::lifecycle::FusedShutdown,
    label: &'static str,
    peer: String,
) {
    compio::runtime::spawn(async move {
        shutdown.wait().await;
        // SAFETY: `poll_fd` is a refcounted handle obtained from the
        // still-live `TcpStream` before `into_split`; the matching
        // clones in both owned halves keep the kernel fd open. The
        // watchdog's handle independently keeps it open across this
        // syscall.
        let raw_fd = poll_fd.as_raw_fd();
        let rc = unsafe { libc::shutdown(raw_fd, libc::SHUT_RD) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            // ENOTCONN is expected when the peer closed first.
            if err.raw_os_error() != Some(libc::ENOTCONN) {
                debug!(%label, %peer, error = ?err, "tcp watchdog: SHUT_RD returned");
            }
        }
    })
    .detach();
}

/// [`AsyncRead`] adapter that counts completed reads of the inner
/// source.
///
/// Sits under the [`ReadAhead`] buffer, so it sees socket reads rather
/// than the buffer hits the framing layer makes against the buffer.
/// Wraps the replica read half even when read-ahead is off, so the
/// unbuffered arm of an A/B run reports a ratio rather than zeros.
pub(crate) struct CountingRead<R> {
    inner: R,
    stats: Rc<ReplicaReadStats>,
}

impl<R> CountingRead<R> {
    pub(crate) const fn new(inner: R, stats: Rc<ReplicaReadStats>) -> Self {
        Self { inner, stats }
    }
}

impl<R: AsyncRead> AsyncRead for CountingRead<R> {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        let res = self.inner.read(buf).await;
        // Counted regardless of outcome: an error and an `Ok(0)` each
        // cost the same submit and completion as a full read. Recorded
        // after the read so a link force-cancelled at teardown does not
        // count a read that never completed.
        self.stats.record_read();
        res
    }
}

/// Replica read half that reads ahead into a buffer while keeping large
/// reads off it.
///
/// Socket reads land in the buffer, so the framing layer decodes every
/// complete frame one fill delivered: a burst of small frames costs one
/// read instead of one or two per frame. A read at least one buffer long
/// goes straight to the socket instead, because a fill cannot deliver
/// more than `capacity`: a larger frame would cross the buffer in
/// buffer-sized pieces, which costs one extra pass over the payload and
/// one socket read per piece. `capacity == 0` buffers nothing, because
/// every read is then at least one buffer long.
///
/// A fill moves the buffer into the inner read and restores it when that
/// read completes, so a fill future dropped mid-read leaves the buffer
/// empty rather than half-filled. Only tearing the peer down drops a
/// fill, and that drops the whole read half with it.
pub(crate) struct ReadAhead<R> {
    inner: R,
    capacity: usize,
    buf: Vec<u8>,
    /// Bytes of `buf` already handed to the caller.
    pos: usize,
}

impl<R> ReadAhead<R> {
    pub(crate) fn new(capacity: usize, inner: R) -> Self {
        Self {
            inner,
            capacity,
            buf: Vec::with_capacity(capacity),
            pos: 0,
        }
    }
}

impl<R: AsyncRead> ReadAhead<R> {
    /// Refill the buffer from the socket. A short read is normal and
    /// means the socket held nothing more.
    async fn fill(&mut self) -> io::Result<()> {
        self.buf.clear();
        self.pos = 0;
        // No-op unless a dropped fill left the buffer without capacity.
        self.buf.reserve_exact(self.capacity);
        let buf = mem::take(&mut self.buf);
        let BufResult(res, buf) = self.inner.read(buf).await;
        self.buf = buf;
        res.map(|_| ())
    }
}

impl<R: AsyncRead> AsyncRead for ReadAhead<R> {
    async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
        if self.pos == self.buf.len() {
            // The caller left room for a whole buffer or more, so the
            // buffer would only add a copy on the way through.
            if buf.buf_capacity() >= self.capacity {
                return self.inner.read(buf).await;
            }
            if let Err(e) = self.fill().await {
                return BufResult(Err(e), buf);
            }
        }
        let mut src: &[u8] = &self.buf[self.pos..];
        let BufResult(res, buf) = src.read(buf).await;
        if let Ok(n) = res {
            self.pos += n;
        }
        BufResult(res, buf)
    }
}

/// Read framed consensus messages off the wire and forward each to
/// [`ActorContext::in_tx`]. Exits on EOF, framing error, or send-side
/// closure.
///
/// Generic over the read half so the replica plane can hand in a
/// [`ReadAhead`] wrapping [`CountingRead`] while the client plane hands
/// in the bare `TcpStream`, and the TCP-TLS pump its TLS read half.
/// `stats` is `Some` on every plaintext replica link and counts decoded
/// frames against the socket reads `CountingRead` counts. `transport`
/// tells the transports that share this loop apart in the log.
///
/// No `select!` over the plaintext TCP read. Cooperative shutdown is delivered
/// via [`spawn_shutdown_watchdog`], which calls `libc::shutdown(SHUT_RD)`
/// when the bus token fires; the in-flight read returns `Ok(0)` and
/// `framing::read_message` surfaces it as an EOF error on the next
/// iteration. Frames already complete in the read-ahead buffer are still
/// decoded and handed to the dispatcher before that happens.
pub(crate) async fn reader_loop<R: AsyncRead>(
    mut read_half: R,
    in_tx: async_channel::Sender<server_common::Message<iggy_binary_protocol::GenericHeader>>,
    max_message_size: usize,
    stats: Option<Rc<ReplicaReadStats>>,
    transport: &'static str,
    label: &'static str,
    peer: String,
) {
    loop {
        match framing::read_message(&mut read_half, max_message_size).await {
            Ok(msg) => {
                if let Some(stats) = &stats {
                    stats.record_frame();
                }
                if in_tx.send(msg).await.is_err() {
                    debug!(%label, %peer, "{transport} reader: inbound queue dropped");
                    return;
                }
            }
            Err(e) => {
                debug!(%label, %peer, error = ?e, "{transport} reader: read error");
                return;
            }
        }
    }
}

/// Drain [`ActorContext::rx`], coalesce up to `max_batch` frames into a
/// single `writev_all` syscall, exit on shutdown, channel close, or
/// write error.
///
/// On exit (clean OR panic via compio's `catch_unwind`) the scopeguard
/// triggers the per-connection [`crate::lifecycle::Shutdown`]. The
/// transport's watchdog observes the conn-side fire and calls
/// `libc::shutdown(SHUT_RD)`, breaking the reader's parked `io_uring`
/// read so the reader exits and the installer's
/// `transport_handle` scopeguard can evict the registry slot. Without
/// this trigger, a writer-task panic would leave the reader parked
/// indefinitely on the live socket.
async fn writer_loop(
    mut write_half: TcpStream,
    rx: crate::lifecycle::BusReceiver,
    shutdown: crate::lifecycle::FusedShutdown,
    conn_shutdown: crate::lifecycle::Shutdown,
    max_batch: usize,
    label: &'static str,
    peer: String,
) {
    let _wake_reader = scopeguard::guard(conn_shutdown, |s| s.trigger());
    let mut batch: Vec<BusMessage> = Vec::with_capacity(max_batch);
    let mut iovecs: Vec<Frozen<MESSAGE_ALIGN>> = Vec::with_capacity(max_batch);
    // Sized by the first wide batch; most connections never need it.
    let mut scratch: Vec<Frozen<MESSAGE_ALIGN>> = Vec::new();
    let mut write_receipts = Vec::new();
    let mut shutdown_fut = pin!(shutdown.wait().fuse());

    loop {
        let first = futures::select! {
            () = shutdown_fut.as_mut() => {
                debug!(%label, %peer, "tcp writer: shutdown observed");
                return;
            }
            msg = rx.recv().fuse() => {
                if let Ok(m) = msg {
                    m
                } else {
                    debug!(%label, %peer, "tcp writer: channel closed");
                    return;
                }
            }
        };

        batch.push(first);
        while batch.len() < max_batch {
            match rx.try_recv() {
                Ok(m) => batch.push(m),
                Err(_) => break,
            }
        }

        let drained = batch.len();
        trace!(%label, %peer, batch = drained, "writev batch");

        #[expect(
            clippy::iter_with_drain,
            reason = "`drain(..)` keeps the batch allocation for the next round"
        )]
        for mut frame in batch.drain(..) {
            write_receipts.extend(frame.take_write_receipt());
            iovecs.extend(frame.into_fragments());
        }
        let result = write_iovecs(&mut write_half, &mut iovecs, &mut scratch).await;

        if let Err(e) = result {
            error!(
                %label,
                %peer,
                error = ?e,
                batch_len = drained,
                "tcp writer: writev failed, dropping batch"
            );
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
}

/// `write_vectored_all` over `iovecs`, at most `IOV_MAX` entries per call so
/// a frame fragmented past the syscall limit (a wide poll reply) cannot fail
/// with `EMSGSIZE` (the socket path is `io_uring` `sendmsg(2)`). `scratch`
/// carries each chunk in flight. Leaves both vecs empty with their
/// allocations intact for the next batch.
async fn write_iovecs(
    write_half: &mut TcpStream,
    iovecs: &mut Vec<Frozen<MESSAGE_ALIGN>>,
    scratch: &mut Vec<Frozen<MESSAGE_ALIGN>>,
) -> io::Result<()> {
    if iovecs.len() <= IOV_MAX {
        let compio::BufResult(result, mut returned) =
            write_half.write_vectored_all(mem::take(iovecs)).await;
        result?;
        returned.clear();
        *iovecs = returned;
        return Ok(());
    }
    // A full-range drain shifts nothing, so the batch moves into `scratch` in
    // O(n). Draining `IOV_MAX` at a time from the front would memmove the tail
    // per syscall, O(n^2) over a client-chosen n (an unclamped poll count fans
    // out to 1-2 iovecs per batch) on the shard's single-threaded executor.
    let mut source = iovecs.drain(..);
    loop {
        scratch.extend(source.by_ref().take(IOV_MAX));
        if scratch.is_empty() {
            return Ok(());
        }
        let compio::BufResult(result, mut returned) =
            write_half.write_vectored_all(mem::take(scratch)).await;
        result?;
        returned.clear();
        *scratch = returned;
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
    use crate::lifecycle::{FusedShutdown, Shutdown};
    use crate::transports::batch_test_support::context_with_queued_frames;
    use async_channel::bounded;
    use compio::driver::SharedFd;
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE, SIZE_FIELD_OFFSET};
    use server_common::MESSAGE_ALIGN;
    use server_common::Message;
    use server_common::iobuf::Frozen;
    use server_common::tracing_capture::{LoggedEvent, logged_events_while};
    use std::io::Read;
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

    async fn local_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connect = TcpStream::connect(addr);
        let accept = listener.accept();
        let (client_res, accept_res) = futures::join!(connect, accept);
        let (server, _) = accept_res.unwrap();
        (client_res.unwrap(), server)
    }

    /// The shipped default, so a bump in `config.toml` is exercised here
    /// rather than pinned to a stale literal.
    fn default_replica_read_buffer() -> usize {
        crate::MessageBusConfig::default().replica_read_buffer_size
    }

    fn drive(
        conn: TcpTransportConn,
    ) -> (
        async_channel::Sender<BusMessage>,
        async_channel::Receiver<Message<GenericHeader>>,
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
            max_message_size: framing::MAX_MESSAGE_SIZE,
            label: "test",
            peer: "test".to_owned(),
        };
        let handle = compio::runtime::spawn(async move { conn.run(ctx).await });
        (out_tx, in_rx, shutdown, handle)
    }

    #[compio::test]
    async fn listener_accept_yields_conn() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let wrapped = TcpTransportListener::new(listener);

        let connect = TcpStream::connect(addr);
        let accept = wrapped.accept();
        let (_client, accept_res) = futures::join!(connect, accept);
        let (_conn, _peer_addr) = accept_res.expect("accept via trait");
    }

    #[compio::test]
    async fn run_pumps_three_frames_through_writev() {
        let (client, server) = local_pair().await;
        let (client_out, _client_in, client_shutdown, client_handle) =
            drive(TcpTransportConn::new(client));
        let (_server_out, server_in, server_shutdown, server_handle) =
            drive(TcpTransportConn::new(server));

        for cmd in [Command::Ping, Command::Prepare, Command::Request] {
            client_out.send(header_only(cmd).into()).await.unwrap();
        }

        let recv_with_timeout = |rx: &async_channel::Receiver<Message<GenericHeader>>| {
            let rx = rx.clone();
            async move {
                compio::time::timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .expect("recv within 2s")
                    .expect("ok")
            }
        };
        let a = recv_with_timeout(&server_in).await;
        let b = recv_with_timeout(&server_in).await;
        let c = recv_with_timeout(&server_in).await;
        assert_eq!(a.header().command, Command::Ping);
        assert_eq!(b.header().command, Command::Prepare);
        assert_eq!(c.header().command, Command::Request);

        client_shutdown.trigger();
        server_shutdown.trigger();
        let _ = client_handle.await;
        let _ = server_handle.await;
    }

    /// Same contract as the plaintext twin above, with the replica
    /// plane's read-ahead buffer at the configured default, plus the
    /// counters the A/B run reads.
    #[compio::test]
    async fn run_pumps_three_frames_through_buffered_reader() {
        let (client, server) = local_pair().await;
        let stats = Rc::new(ReplicaReadStats::default());
        let (client_out, _client_in, client_shutdown, client_handle) =
            drive(TcpTransportConn::new(client));
        let (_server_out, server_in, server_shutdown, server_handle) = drive(
            TcpTransportConn::new(server)
                .with_replica_read(default_replica_read_buffer(), Rc::clone(&stats)),
        );

        for cmd in [Command::Ping, Command::Prepare, Command::Request] {
            client_out.send(header_only(cmd).into()).await.unwrap();
        }

        let recv_with_timeout = |rx: &async_channel::Receiver<Message<GenericHeader>>| {
            let rx = rx.clone();
            async move {
                compio::time::timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .expect("recv within 2s")
                    .expect("ok")
            }
        };
        let a = recv_with_timeout(&server_in).await;
        let b = recv_with_timeout(&server_in).await;
        let c = recv_with_timeout(&server_in).await;
        assert_eq!(a.header().command, Command::Ping);
        assert_eq!(b.header().command, Command::Prepare);
        assert_eq!(c.header().command, Command::Request);

        let counts = stats.take();
        assert_eq!(counts.frames, 3);
        assert!(
            counts.reads >= 1,
            "three frames cannot arrive in zero reads"
        );

        client_shutdown.trigger();
        server_shutdown.trigger();
        let _ = client_handle.await;
        let _ = server_handle.await;
    }

    /// Capacity 0 keeps the unbuffered read path and still counts, so the
    /// baseline arm of an A/B run reports the same ratio as the buffered
    /// arms instead of zeros.
    #[compio::test]
    async fn unbuffered_replica_read_still_counts() {
        let (client, server) = local_pair().await;
        let stats = Rc::new(ReplicaReadStats::default());
        let (client_out, _client_in, client_shutdown, client_handle) =
            drive(TcpTransportConn::new(client));
        let (_server_out, server_in, server_shutdown, server_handle) =
            drive(TcpTransportConn::new(server).with_replica_read(0, Rc::clone(&stats)));

        for cmd in [Command::Ping, Command::Prepare, Command::Request] {
            client_out.send(header_only(cmd).into()).await.unwrap();
            let read = compio::time::timeout(Duration::from_secs(2), server_in.recv())
                .await
                .expect("recv within 2s")
                .expect("ok");
            assert_eq!(read.header().command, cmd);
        }

        let counts = stats.take();
        assert_eq!(counts.frames, 3);
        assert!(
            counts.reads >= counts.frames,
            "the unbuffered path costs at least one read per frame, got {} for {}",
            counts.reads,
            counts.frames
        );

        client_shutdown.trigger();
        server_shutdown.trigger();
        let _ = client_handle.await;
        let _ = server_handle.await;
    }

    /// A frame fragmented to `IOV_MAX` or past it must reach the peer whole
    /// and in order: `sendmsg` rejects more than `IOV_MAX` iovecs with
    /// `EMSGSIZE`, so the writer has to chunk the flattened batch instead of
    /// failing it. Each frame goes out alone in its batch (the follow-up frame
    /// is sent only once the peer has it), so the iovec count is exactly the
    /// fragment count and the chunk boundaries land where the cases say.
    #[compio::test]
    async fn run_writes_frames_fragmented_at_and_past_iov_max() {
        let (client, server) = local_pair().await;
        let (client_out, _client_in, client_shutdown, client_handle) =
            drive(TcpTransportConn::new(client));
        let (_server_out, server_in, server_shutdown, server_handle) =
            drive(TcpTransportConn::new(server));
        let recv_with_timeout = || async {
            compio::time::timeout(Duration::from_secs(2), server_in.recv())
                .await
                .expect("recv within 2s")
                .expect("ok")
        };

        // One connection for all cases so a chunked batch is followed by both
        // a single-iovec one and a wider one. A full single chunk, one iovec
        // over it, the original `2 * IOV_MAX`-byte repro, and an exact multiple
        // of the chunk size.
        for fragment_count in [
            IOV_MAX,
            IOV_MAX + 1,
            2 * IOV_MAX - HEADER_SIZE + 1,
            2 * IOV_MAX,
        ] {
            // Header whole in the first fragment (the frame contract), body as
            // one byte per fragment.
            let frame_len = HEADER_SIZE + fragment_count - 1;
            let whole = Message::<GenericHeader>::new(frame_len)
                .transmute_header(|_, h: &mut GenericHeader| {
                    h.command = Command::Ping;
                    h.size = u32::try_from(frame_len).expect("test frame size fits u32");
                })
                .into_frozen();
            let mut fragments = server_common::ResponseFragments::with_capacity(fragment_count);
            fragments.push(whole.slice(..HEADER_SIZE));
            fragments.extend((HEADER_SIZE..frame_len).map(|at| whole.slice(at..=at)));
            assert_eq!(fragments.len(), fragment_count);
            let fragmented =
                Message::<GenericHeader, server_common::ResponseBacking>::try_from(fragments)
                    .expect("fragments form a valid frame")
                    .into_inner();
            client_out.send(fragmented).await.unwrap();

            let ping = recv_with_timeout().await;
            assert_eq!(
                ping.header().command,
                Command::Ping,
                "{fragment_count} fragments"
            );
            assert_eq!(
                ping.header().size as usize,
                frame_len,
                "{fragment_count} fragments"
            );
            assert_eq!(
                ping.as_slice(),
                whole.as_slice(),
                "{fragment_count} fragments"
            );

            client_out
                .send(header_only(Command::Request).into())
                .await
                .unwrap();
            let request = recv_with_timeout().await;
            assert_eq!(
                request.header().command,
                Command::Request,
                "{fragment_count} fragments"
            );
        }

        client_shutdown.trigger();
        server_shutdown.trigger();
        let _ = client_handle.await;
        let _ = server_handle.await;
    }

    #[compio::test]
    async fn run_exits_on_shutdown_signal() {
        let (client, _server) = local_pair().await;
        let (_out_tx, _in_rx, shutdown, handle) = drive(TcpTransportConn::new(client));
        shutdown.trigger();
        let res = compio::time::timeout(Duration::from_secs(2), handle).await;
        assert!(res.is_ok(), "run must exit within 2s of shutdown");
    }

    /// The `SHUT_RD` watchdog still tears the reader down when its read
    /// half sits under a `ReadAhead`.
    #[compio::test]
    async fn buffered_run_exits_on_shutdown_signal() {
        let (client, _server) = local_pair().await;
        let conn = TcpTransportConn::new(client).with_replica_read(
            default_replica_read_buffer(),
            Rc::new(ReplicaReadStats::default()),
        );
        let (_out_tx, _in_rx, shutdown, handle) = drive(conn);
        shutdown.trigger();
        let res = compio::time::timeout(Duration::from_secs(2), handle).await;
        assert!(res.is_ok(), "run must exit within 2s of shutdown");
    }

    #[compio::test]
    async fn run_reports_oversize_frame_and_exits() {
        let (mut client, server) = local_pair().await;
        let (_out, server_in, server_shutdown, server_handle) =
            drive(TcpTransportConn::new(server));

        let mut buf = vec![0u8; HEADER_SIZE];
        let bogus = u32::try_from(framing::MAX_MESSAGE_SIZE + 1)
            .unwrap_or(u32::MAX)
            .to_le_bytes();
        buf[SIZE_FIELD_OFFSET..SIZE_FIELD_OFFSET + 4].copy_from_slice(&bogus);
        client.write_all(buf).await.0.unwrap();

        let recv = compio::time::timeout(Duration::from_secs(2), server_in.recv()).await;
        assert!(
            recv.is_ok(),
            "in_rx should close within 2s on framing error"
        );
        assert!(
            recv.unwrap().is_err(),
            "framing error tears the reader down and closes in_tx"
        );
        server_shutdown.trigger();
        let _ = server_handle.await;
    }

    const WATCHDOG_MESSAGE: &str = "tcp watchdog: SHUT_RD returned";
    const WATCHDOG_WAIT: Duration = Duration::from_secs(2);

    /// Fires the watchdog of `socket` and returns the socket, once the
    /// watchdog has made its call and let go of it, with the logged events.
    async fn fire_watchdog(socket: socket2::Socket) -> (socket2::Socket, Vec<LoggedEvent>) {
        let shared = SharedFd::new(socket);
        let poll_fd = PollFd::from_shared_fd(shared.clone()).expect("poll fd");
        let (shutdown, token) = Shutdown::new();
        logged_events_while(async {
            spawn_shutdown_watchdog(
                poll_fd,
                FusedShutdown::single(token),
                "test",
                "test".to_owned(),
            );
            shutdown.trigger();
            compio::time::timeout(WATCHDOG_WAIT, shared.take())
                .await
                .expect("the watchdog exits")
                .expect("the socket is ours again")
        })
        .await
    }

    fn watchdog_logs(events: &[LoggedEvent]) -> Vec<&LoggedEvent> {
        events
            .iter()
            .filter(|event| event.field("message") == Some(WATCHDOG_MESSAGE))
            .collect()
    }

    #[compio::test]
    async fn given_connected_socket_when_watchdog_fires_should_shut_reads_down_without_a_log() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)
            .expect("socket");
        socket
            .connect(&listener.local_addr().expect("local_addr").into())
            .expect("connect");

        let (socket, events) = fire_watchdog(socket).await;

        assert!(watchdog_logs(&events).is_empty(), "{events:?}");
        // The peer sends nothing, so a read side left open fails with
        // `WouldBlock` here instead of blocking the test forever.
        socket.set_nonblocking(true).expect("set_nonblocking");
        let read = std::net::TcpStream::from(socket)
            .read(&mut [0; 1])
            .expect("read after SHUT_RD");
        assert_eq!(read, 0, "the shut down read side reports the end of stream");
    }

    /// A peer that closed first leaves the socket unconnected, and its
    /// `ENOTCONN` is expected.
    #[compio::test]
    async fn given_unconnected_socket_when_watchdog_fires_should_not_log_enotconn() {
        let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)
            .expect("socket");

        let (socket, events) = fire_watchdog(socket).await;

        assert!(watchdog_logs(&events).is_empty(), "{events:?}");
        assert_eq!(
            socket
                .shutdown(std::net::Shutdown::Read)
                .expect_err("an unconnected socket refuses SHUT_RD")
                .raw_os_error(),
            Some(libc::ENOTCONN)
        );
    }

    /// Netlink sockets do not support shutdown(2), so the call fails with
    /// an error other than `ENOTCONN`. Only Linux has them.
    #[cfg(target_os = "linux")]
    #[compio::test]
    async fn given_socket_that_refuses_shutdown_when_watchdog_fires_should_log_the_error() {
        let socket = socket2::Socket::new(
            socket2::Domain::from(libc::AF_NETLINK),
            socket2::Type::RAW,
            Some(socket2::Protocol::from(libc::NETLINK_ROUTE)),
        )
        .expect("netlink socket");

        let (_socket, events) = fire_watchdog(socket).await;

        let logs = watchdog_logs(&events);
        assert_eq!(logs.len(), 1, "{events:?}");
        assert_eq!(logs[0].level, tracing::Level::DEBUG);
        assert_eq!(logs[0].field("label"), Some("test"));
        assert_eq!(logs[0].field("peer"), Some("test"));
        assert_eq!(
            logs[0].field("error"),
            Some(format!("{:?}", io::Error::from_raw_os_error(libc::EOPNOTSUPP)).as_str())
        );
    }

    #[compio::test]
    async fn given_more_queued_frames_than_max_batch_when_writing_should_write_full_batches_first()
    {
        let (_client, server) = local_pair().await;
        let ActorContext {
            rx,
            shutdown,
            conn_shutdown,
            max_batch,
            label,
            peer,
            ..
        } = context_with_queued_frames();

        let ((), events) = logged_events_while(writer_loop(
            server,
            rx,
            shutdown,
            conn_shutdown,
            max_batch,
            label,
            peer,
        ))
        .await;

        let batches: Vec<_> = events
            .iter()
            .filter(|event| event.field("message") == Some("writev batch"))
            .map(|event| event.field("batch"))
            .collect();
        assert_eq!(batches, [Some("2"), Some("1")]);
    }
}
