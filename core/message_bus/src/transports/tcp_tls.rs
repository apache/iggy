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

//! TCP-TLS transport: `compio_tls::TlsStream<TcpStream>` driven by a
//! single connection task per peer.
//!
//! # Design
//!
//! One task owns the `TlsStream`, split into a read half and a write half.
//! It runs one frame reader for the whole life of the connection, next to
//! a loop that takes outbound batches from the mailbox and writes them.
//! The reader keeps going while a write waits for the peer. Two replicas
//! can both send more than the sockets hold, and each write then finishes
//! only if the other end reads.
//!
//! The reader is dropped only when the connection ends. So no read is
//! canceled and resumed, which `framing::read_message` does not support.
//!
//! Bus shutdown stops the writer between batches. A peer can end its TLS
//! writes and still read replies. On clean EOF the pump closes the mailbox
//! to new sends and drains the accepted replies. The in-flight write, queued
//! replies, flush and close share one `close_grace` budget from EOF.
//!
//! # Frozen ownership
//!
//! Plaintext TCP preserves `Frozen<MESSAGE_ALIGN>` ownership end-to-end.
//! The TLS plane structurally cannot: rustls's encrypt step copies
//! plaintext into outbound ciphertext along with per-record AEAD tags, so
//! the wire bytes are a distinct allocation owned by rustls. The receive
//! path pays exactly one structural memcpy (rustls's `Reader::read` from
//! `received_plaintext.chunks[0]` into the buffer of the frame).

use super::tcp::reader_loop;
use super::tls::{TlsRole, with_tls_buffers};
use super::{ActorContext, TransportConn};
use crate::lifecycle::{BusMessage, BusReceiver, FusedShutdown};
use compio::buf::{BufResult, IntoInner, IoBuf, IoBufMut, SetLen};
use compio::io::AsyncRead;
use compio::net::TcpStream;
use compio::tls::{TlsAcceptor, TlsConnector, TlsStream};
use futures::io::{ReadHalf, WriteHalf};
use futures::{AsyncReadExt, AsyncWriteExt, FutureExt};
use rustls::pki_types::ServerName;
use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

/// Default wall-clock bound on the close sequence.
const DEFAULT_CLOSE_GRACE: Duration = Duration::from_secs(2);

/// Default wall-clock bound on the rustls handshake. Mirrors
/// [`crate::MessageBusConfig::handshake_grace`]; set independently
/// here so test / single-conn callers that do not go through the
/// installer get the same DoS-hardening default.
const DEFAULT_HANDSHAKE_GRACE: Duration = Duration::from_secs(10);

/// Most bytes that one read asks for: the plaintext of one full TLS record.
///
/// The TLS stream takes only initialized memory, so each read zeroes what it
/// asks for, and it returns about one record. A read that asks for the rest of
/// a large frame zeroes that rest again for every record.
const MAX_READ_LEN: usize = 16 * 1024;

/// In-process TCP-TLS transport: a [`TcpStream`] paired with a
/// role-specific rustls configuration, or an already-handshaken
/// [`TlsStream`].
///
/// Construct with [`Self::new_server`] / [`Self::new_client`] (the
/// rustls handshake then runs inside [`TransportConn::run`]) or with
/// [`Self::from_established`] when the caller has already completed the
/// handshake itself (the replica plane does: it runs the PSK handshake
/// over the TLS stream before installing). Override the close grace via
/// [`Self::with_close_grace`] and the handshake grace via
/// [`Self::with_handshake_grace`].
pub struct TcpTlsTransportConn {
    state: ConnState,
    close_grace: Duration,
    handshake_grace: Duration,
}

/// Handshake progress at construction time.
enum ConnState {
    /// Raw TCP; `run` performs the role-specific rustls handshake under
    /// `handshake_grace` before entering the pump.
    Pending { stream: TcpStream, role: TlsRole },
    /// Handshake already completed by the caller; `run` enters the pump
    /// directly and `handshake_grace` is unused. Boxed: a `TlsStream`
    /// carries the full rustls connection state inline and would
    /// otherwise dwarf the `Pending` variant.
    Established(Box<TlsStream<TcpStream>>),
}

impl TcpTlsTransportConn {
    /// Server-side connection: drive the rustls server state machine
    /// against `config` and the bytes flowing on `stream`.
    #[must_use]
    pub const fn new_server(stream: TcpStream, config: Arc<rustls::ServerConfig>) -> Self {
        Self {
            state: ConnState::Pending {
                stream,
                role: TlsRole::Server(config),
            },
            close_grace: DEFAULT_CLOSE_GRACE,
            handshake_grace: DEFAULT_HANDSHAKE_GRACE,
        }
    }

    /// Client-side connection: drive the rustls client state machine
    /// against `config` and the bytes flowing on `stream`, presenting
    /// `server_name` in SNI.
    #[must_use]
    pub const fn new_client(
        stream: TcpStream,
        config: Arc<rustls::ClientConfig>,
        server_name: ServerName<'static>,
    ) -> Self {
        Self {
            state: ConnState::Pending {
                stream,
                role: TlsRole::Client {
                    config,
                    server_name,
                },
            },
            close_grace: DEFAULT_CLOSE_GRACE,
            handshake_grace: DEFAULT_HANDSHAKE_GRACE,
        }
    }

    /// Wrap an already-handshaken TLS stream; [`TransportConn::run`]
    /// enters the steady-state pump directly.
    #[must_use]
    pub fn from_established(tls: TlsStream<TcpStream>) -> Self {
        Self {
            state: ConnState::Established(Box::new(tls)),
            close_grace: DEFAULT_CLOSE_GRACE,
            handshake_grace: DEFAULT_HANDSHAKE_GRACE,
        }
    }

    /// Limit the time for a final flush and TLS shutdown. After a clean
    /// peer EOF this also covers any replies still in the mailbox.
    /// Intended for tests; the installer plumbs
    /// `MessageBusConfig::close_grace` in production.
    #[must_use]
    pub const fn with_close_grace(mut self, close_grace: Duration) -> Self {
        self.close_grace = close_grace;
        self
    }

    /// Override the wall-clock bound on the rustls handshake. The
    /// installer plumbs `MessageBusConfig::handshake_grace` in
    /// production; tests may shrink the budget to drive the timeout
    /// path deterministically. No effect on connections built via
    /// [`Self::from_established`]: the handshake has already run.
    #[must_use]
    pub const fn with_handshake_grace(mut self, handshake_grace: Duration) -> Self {
        self.handshake_grace = handshake_grace;
        self
    }
}

impl TransportConn for TcpTlsTransportConn {
    async fn run(self, ctx: ActorContext) {
        let label = ctx.label;
        let peer = ctx.peer.clone();
        let handshake_grace = self.handshake_grace;

        let mut tls = match self.state {
            ConnState::Established(tls) => *tls,
            ConnState::Pending { stream, role } => {
                let outcome = futures::select_biased! {
                    () = ctx.shutdown.wait().fuse() => return,
                    outcome = compio::time::timeout(handshake_grace, handshake(role, stream)).fuse() => outcome,
                };
                match outcome {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => {
                        warn!(
                            %label,
                            %peer,
                            error = ?e,
                            "TLS handshake failed; closing connection"
                        );
                        return;
                    }
                    Err(_elapsed) => {
                        warn!(
                            %label,
                            %peer,
                            grace = ?handshake_grace,
                            "TLS handshake exceeded handshake_grace; closing connection"
                        );
                        return;
                    }
                }
            }
        };

        run_pump(&mut tls, ctx, self.close_grace).await;
    }
}

/// Perform the role-specific rustls handshake on `stream` and return
/// the encrypted [`TlsStream`].
async fn handshake(role: TlsRole, stream: TcpStream) -> std::io::Result<TlsStream<TcpStream>> {
    match role {
        TlsRole::Server(cfg) => {
            TlsAcceptor::from(cfg)
                .accept_compat(with_tls_buffers(stream))
                .await
        }
        TlsRole::Client {
            config,
            server_name,
        } => {
            let domain = server_name.to_str();
            TlsConnector::from(config)
                .connect_compat(&domain, with_tls_buffers(stream))
                .await
        }
    }
}

/// The read half of a [`TlsStream`], for the frame reader of plain TCP.
struct TlsReader<'tls> {
    inner: ReadHalf<&'tls mut TlsStream<TcpStream>>,
    clean_eof: bool,
}

impl AsyncRead for TlsReader<'_> {
    #[expect(
        unsafe_code,
        reason = "`ensure_init` initialized the whole slice, and a read that reports more than \
                  its length is an error"
    )]
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        let mut record = buf.slice(..MAX_READ_LEN);
        let unfilled = record.ensure_init();
        let capacity = unfilled.len();
        let result = match self.inner.read(unfilled).await {
            // Framing maps both close_notify and a truncated TLS stream to
            // ConnectionClosed. Only the former permits a reply drain.
            Ok(0) => {
                self.clean_eof = true;
                Ok(0)
            }
            // Clamping `len` would drop bytes that the stream already handed
            // out, and the next frame would start at the wrong byte.
            Ok(len) if len > capacity => Err(io::Error::other(
                "TLS read reported more bytes than its buffer holds",
            )),
            result => result,
        };
        if let Ok(len) = result {
            // SAFETY: `ensure_init` initialized every byte of `record`, and
            // the match above makes `len` at most its length.
            unsafe { record.advance_to(len) };
        }
        BufResult(result, record.into_inner())
    }
}

async fn run_pump(tls: &mut TlsStream<TcpStream>, ctx: ActorContext, close_grace: Duration) {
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

    // The halves of this `futures` split take their lock for one poll. The
    // split of compio holds it across a pending read, which would stop every
    // write behind a read that waits for the peer.
    let (read_half, mut write_half) = tls.split();
    let mut reader = pin!(
        async {
            let mut stream = TlsReader {
                inner: read_half,
                clean_eof: false,
            };
            reader_loop(
                &mut stream,
                in_tx,
                max_message_size,
                None,
                "tls",
                label,
                peer.clone(),
            )
            .await;
            stream.clean_eof
        }
        .fuse()
    );
    let mut writer = pin!(
        async {
            write_replies(&mut write_half, &rx, shutdown, max_batch, label, &peer).await;
            write_half
        }
        .fuse()
    );

    let finished = futures::select_biased! {
        output = writer.as_mut() => Some(output),
        clean_eof = reader.as_mut() => {
            if clean_eof {
                let _: bool = rx.close();
            } else {
                conn_shutdown.trigger();
            }
            None
        }
    };
    let result = compio::time::timeout(close_grace, async {
        let mut output = match finished {
            Some(half) => half,
            None => writer.await,
        };
        if let Err(e) = output.flush().await {
            debug!(%label, %peer, error = ?e, "tls close: flush error");
        }
        if let Err(e) = output.close().await {
            debug!(%label, %peer, error = ?e, "tls close: shutdown error");
        }
    })
    .await;
    if result.is_err() {
        warn!(
            %label,
            %peer,
            grace_ms = close_grace.as_millis(),
            "tls close: grace exceeded"
        );
    }
}

async fn write_replies(
    writer: &mut WriteHalf<&mut TlsStream<TcpStream>>,
    rx: &BusReceiver,
    shutdown: FusedShutdown,
    max_batch: usize,
    label: &'static str,
    peer: &str,
) {
    let mut shutdown_fut = pin!(shutdown.wait().fuse());
    let mut batch: Vec<BusMessage> = Vec::with_capacity(max_batch);
    let mut write_receipts = Vec::new();

    loop {
        let first = futures::select_biased! {
            () = shutdown_fut.as_mut() => {
                debug!(%label, %peer, "tls pump: shutdown observed");
                return;
            }
            msg = rx.recv().fuse() => {
                if let Ok(msg) = msg {
                    msg
                } else {
                    debug!(%label, %peer, "tls pump: mailbox closed");
                    return;
                }
            }
        };
        batch.push(first);
        while batch.len() < max_batch {
            match rx.try_recv() {
                Ok(msg) => batch.push(msg),
                Err(_) => break,
            }
        }

        write_receipts.extend(batch.iter_mut().filter_map(BusMessage::take_write_receipt));
        if write_batch(writer, &mut batch, label, peer).await.is_err() {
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

/// Write every frame of `batch`, then flush once.
///
/// rustls seals at least one TLS record per `write_all` call. One flush for the
/// whole batch sends these records with one wakeup of the TCP writer.
async fn write_batch(
    writer: &mut WriteHalf<&mut TlsStream<TcpStream>>,
    batch: &mut Vec<BusMessage>,
    label: &'static str,
    peer: &str,
) -> io::Result<()> {
    let batch_len = batch.len();
    for fragment in batch.drain(..).flat_map(BusMessage::into_fragments) {
        writer
            .write_all(fragment.as_slice())
            .await
            .inspect_err(|e| {
                warn!(
                    %label,
                    %peer,
                    error = ?e,
                    bytes = fragment.buf_len(),
                    batch_len,
                    "tls writer: write_all failed"
                );
            })?;
    }
    writer.flush().await.inspect_err(|e| {
        warn!(
            %label,
            %peer,
            error = ?e,
            batch_len,
            "tls writer: flush failed"
        );
    })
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
    use compio::io::compat::AsyncStream;
    use compio::net::TcpListener;
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use rustls::RootCertStore;
    use server_common::tracing_capture::logged_events_while;
    use server_common::{MESSAGE_ALIGN, Message, iobuf::Frozen};
    use socket2::SockRef;
    use std::net::SocketAddr;
    use std::os::fd::AsRawFd;
    use std::pin::Pin;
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

    fn client_cfg_with_empty_roots() -> Arc<rustls::ClientConfig> {
        ensure_provider();
        Arc::new(
            client_config_builder()
                .expect("client config builder")
                .with_root_certificates(Arc::new(RootCertStore::empty()))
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

    fn drive(
        conn: TcpTlsTransportConn,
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
            max_message_size: framing::MAX_MESSAGE_SIZE,
            label: "test",
            peer: "test".to_owned(),
        };
        let handle = compio::runtime::spawn(async move { conn.run(ctx).await });
        (out_tx, in_rx, shutdown, handle)
    }

    #[compio::test]
    async fn loopback_round_trip_with_self_signed_cert() {
        let (server_config, cert_chain) = server_cfg();
        let client_config = client_cfg_trusting(&cert_chain);
        let server_name: ServerName<'static> = "localhost".try_into().expect("server name");

        let (client_stream, server_stream) = connected_pair().await;
        let server_conn = TcpTlsTransportConn::new_server(server_stream, server_config);
        let client_conn =
            TcpTlsTransportConn::new_client(client_stream, client_config, server_name);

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

    const WAIT: Duration = Duration::from_secs(5);
    /// Long enough for the server to read one record before the next one
    /// arrives.
    const SPLIT_PAUSE: Duration = Duration::from_millis(50);

    /// A raw futures-rustls client, so the test controls every record it
    /// writes, and a session the server ends without `close_notify` reads
    /// as an error instead of the end of the stream.
    async fn raw_client(
        stream: TcpStream,
        server_cert_chain: &[rustls::pki_types::CertificateDer<'static>],
    ) -> futures_rustls::client::TlsStream<Pin<Box<AsyncStream<TcpStream>>>> {
        futures_rustls::TlsConnector::from(client_cfg_trusting(server_cert_chain))
            .connect(
                "localhost".try_into().expect("server name"),
                Box::pin(AsyncStream::new(stream)),
            )
            .await
            .expect("client handshake")
    }

    #[compio::test]
    async fn given_header_split_before_its_size_field_when_read_should_deliver_the_frame() {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair().await;
        let (_server_out, server_in, server_shutdown, server_handle) = drive(
            TcpTlsTransportConn::new_server(server_stream, server_config),
        );
        let mut client = raw_client(client_stream, &cert_chain).await;

        let frame = header_only(Command::Request);
        let records: [&[u8]; 2] = frame.as_slice().split_at(1).into();
        for record in records {
            client.write_all(record).await.expect("client write");
            client.flush().await.expect("client flush");
            compio::time::sleep(SPLIT_PAUSE).await;
        }

        let received = compio::time::timeout(WAIT, server_in.recv())
            .await
            .expect("server recv in time")
            .expect("server frame");
        assert_eq!(received.header().command, Command::Request);
        server_shutdown.trigger();
        let _ = compio::time::timeout(WAIT, server_handle).await;
    }

    #[compio::test]
    async fn given_server_conn_when_shut_down_should_end_the_tls_session_cleanly() {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair().await;
        let (_server_out, server_in, server_shutdown, server_handle) = drive(
            TcpTlsTransportConn::new_server(server_stream, server_config),
        );
        let mut client = raw_client(client_stream, &cert_chain).await;
        // A frame through proves the server left its handshake, which a
        // shutdown abandons without a close.
        client
            .write_all(header_only(Command::Request).as_slice())
            .await
            .expect("client write");
        client.flush().await.expect("client flush");
        compio::time::timeout(WAIT, server_in.recv())
            .await
            .expect("server recv in time")
            .expect("server frame");

        server_shutdown.trigger();
        compio::time::timeout(WAIT, server_handle)
            .await
            .expect("server exits in time")
            .expect("server task does not panic");

        let mut byte = [0u8; 1];
        let read = compio::time::timeout(WAIT, client.read(&mut byte))
            .await
            .expect("client read in time");
        assert_eq!(read.expect("a close_notify, not a truncated session"), 0);
    }

    #[compio::test]
    async fn given_a_client_that_ends_the_session_when_read_should_log_the_tls_reader_error() {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair().await;
        let (_server_out, _server_in, _server_shutdown, server_handle) = drive(
            TcpTlsTransportConn::new_server(server_stream, server_config),
        );

        let ((), events) = logged_events_while(async {
            let mut client = raw_client(client_stream, &cert_chain).await;
            client.close().await.expect("client ends the session");
            compio::time::timeout(WAIT, server_handle)
                .await
                .expect("server exits in time")
                .expect("server task does not panic");
        })
        .await;

        let errors: Vec<_> = events
            .iter()
            .filter(|event| event.field("message") == Some("tls reader: read error"))
            .map(|event| event.field("error"))
            .collect();
        assert_eq!(errors, [Some("ConnectionClosed")], "{events:?}");
    }

    #[compio::test]
    async fn wrong_cert_handshake_fails_cleanly() {
        let (server_config, _cert_chain) = server_cfg();
        let client_config = client_cfg_with_empty_roots();
        let server_name: ServerName<'static> = "localhost".try_into().expect("server name");

        let (client_stream, server_stream) = connected_pair().await;
        let server_conn = TcpTlsTransportConn::new_server(server_stream, server_config);
        let client_conn =
            TcpTlsTransportConn::new_client(client_stream, client_config, server_name);

        let (_server_out, server_in, _server_shutdown, server_handle) = drive(server_conn);
        let (_client_out, client_in, _client_shutdown, client_handle) = drive(client_conn);

        let server_recv = compio::time::timeout(Duration::from_secs(5), server_in.recv()).await;
        let client_recv = compio::time::timeout(Duration::from_secs(5), client_in.recv()).await;
        assert!(
            matches!(server_recv, Ok(Err(_))),
            "server in_rx must close cleanly on handshake reject, got {server_recv:?}"
        );
        assert!(
            matches!(client_recv, Ok(Err(_))),
            "client in_rx must close cleanly on handshake reject, got {client_recv:?}"
        );

        let _ = compio::time::timeout(Duration::from_secs(5), server_handle).await;
        let _ = compio::time::timeout(Duration::from_secs(5), client_handle).await;
    }

    #[compio::test]
    async fn large_frame_round_trip_through_tls() {
        const BODY_SIZE: usize = 1024 * 1024;
        let total = HEADER_SIZE + BODY_SIZE;

        let (server_config, cert_chain) = server_cfg();
        let client_config = client_cfg_trusting(&cert_chain);
        let server_name: ServerName<'static> = "localhost".try_into().expect("server name");

        let (client_stream, server_stream) = connected_pair().await;
        let server_conn = TcpTlsTransportConn::new_server(server_stream, server_config);
        let client_conn =
            TcpTlsTransportConn::new_client(client_stream, client_config, server_name);

        let (_server_out, server_in, server_shutdown, server_handle) = drive(server_conn);
        let (client_out, _client_in, client_shutdown, client_handle) = drive(client_conn);

        let frame = patterned_frame(Command::Request, total);
        client_out
            .send(frame.clone().into())
            .await
            .expect("client send 1 MiB");
        let received = compio::time::timeout(Duration::from_secs(10), server_in.recv())
            .await
            .expect("server recv within 10 s")
            .expect("server frame");
        assert_eq!(received.header().command, Command::Request);
        assert_eq!(received.header().size as usize, total);
        assert!(
            received.as_slice() == frame.as_slice(),
            "the frame arrived with other bytes than the client sent"
        );

        server_shutdown.trigger();
        client_shutdown.trigger();
        let _ = compio::time::timeout(Duration::from_secs(10), server_handle).await;
        let _ = compio::time::timeout(Duration::from_secs(10), client_handle).await;
    }

    /// A frame of `total` bytes, and a body that differs at every record and
    /// read boundary because 251 is prime.
    fn patterned_frame(command: Command, total: usize) -> Frozen<MESSAGE_ALIGN> {
        let mut frame =
            Message::<GenericHeader>::new(total).transmute_header(|_, h: &mut GenericHeader| {
                h.command = command;
                h.size = u32::try_from(total).expect("test frame size fits u32");
            });
        for (at, byte) in frame.as_mut_slice()[HEADER_SIZE..].iter_mut().enumerate() {
            *byte = u8::try_from(at % 251).expect("below 251");
        }
        frame.into_frozen()
    }

    /// Socket buffers far smaller than [`BLOCKING_FRAME`], so one write of it
    /// has to wait until the other end reads.
    const SMALL_SOCKET_BUFFER: usize = 64 * 1024;
    const BLOCKING_FRAME: usize = 4 * 1024 * 1024;

    async fn connected_pair_with_small_buffers() -> (TcpStream, TcpStream) {
        let (client, server) = connected_pair().await;
        for stream in [&client, &server] {
            let socket = SockRef::from(stream);
            socket
                .set_send_buffer_size(SMALL_SOCKET_BUFFER)
                .expect("send buffer size");
            socket
                .set_recv_buffer_size(SMALL_SOCKET_BUFFER)
                .expect("receive buffer size");
        }
        (client, server)
    }

    #[compio::test]
    async fn given_both_ends_writing_large_frames_when_the_sockets_are_full_should_deliver_both() {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair_with_small_buffers().await;
        let (server_out, server_in, server_shutdown, server_handle) = drive(
            TcpTlsTransportConn::new_server(server_stream, server_config),
        );
        let (client_out, client_in, client_shutdown, client_handle) =
            drive(TcpTlsTransportConn::new_client(
                client_stream,
                client_cfg_trusting(&cert_chain),
                "localhost".try_into().expect("server name"),
            ));

        let request = patterned_frame(Command::Request, BLOCKING_FRAME);
        let reply = patterned_frame(Command::Reply, BLOCKING_FRAME);
        client_out
            .try_send(request.clone().into())
            .expect("room in the client mailbox");
        server_out
            .try_send(reply.clone().into())
            .expect("room in the server mailbox");

        let (at_server, at_client) = compio::time::timeout(WAIT, async {
            futures::join!(server_in.recv(), client_in.recv())
        })
        .await
        .expect("each end reads while it writes");
        assert!(at_server.expect("request").as_slice() == request.as_slice());
        assert!(at_client.expect("reply").as_slice() == reply.as_slice());

        server_shutdown.trigger();
        client_shutdown.trigger();
        let _ = compio::time::timeout(WAIT, server_handle).await;
        let _ = compio::time::timeout(WAIT, client_handle).await;
    }

    #[compio::test]
    async fn given_a_write_in_flight_when_the_peer_ends_its_side_should_drain_queued_replies() {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair_with_small_buffers().await;
        let (server_out, server_in, _server_shutdown, server_handle) = drive(
            TcpTlsTransportConn::new_server(server_stream, server_config),
        );
        let mut client = raw_client(client_stream, &cert_chain).await;

        let reply = patterned_frame(Command::Reply, BLOCKING_FRAME);
        let mut message: BusMessage = reply.clone().into();
        let mut receipt = message.track_write();
        server_out
            .try_send(message)
            .expect("room in the server mailbox");
        // One byte proves that the write is in flight before the client ends its side.
        let mut received = vec![0u8; BLOCKING_FRAME];
        client
            .read_exact(&mut received[..1])
            .await
            .expect("first byte");
        assert_eq!(receipt.try_recv(), Ok(None), "the frame is still leaving");
        let next_reply = header_only(Command::Reply);
        let mut queued: BusMessage = next_reply.clone().into();
        let mut queued_receipt = queued.track_write();
        server_out.try_send(queued).expect("queue the second reply");
        client.close().await.expect("client ends its side");
        compio::time::timeout(WAIT, server_in.recv())
            .await
            .expect("server sees EOF during the write")
            .expect_err("no inbound frames");
        assert!(server_out.is_closed(), "no new replies after EOF");
        assert_eq!(queued_receipt.try_recv(), Ok(None));

        compio::time::timeout(WAIT, client.read_exact(&mut received[1..]))
            .await
            .expect("the rest of the frame in time")
            .expect("the whole frame, not a cut one");
        assert!(received == reply.as_slice());
        compio::time::timeout(WAIT, client.read_exact(&mut received[..HEADER_SIZE]))
            .await
            .expect("queued reply in time")
            .expect("queued reply");
        assert_eq!(&received[..HEADER_SIZE], next_reply.as_slice());
        compio::time::timeout(WAIT, server_handle)
            .await
            .expect("server exits after the write")
            .expect("server task does not panic");
        assert_eq!(receipt.try_recv(), Ok(Some(())), "the whole frame left");
        assert_eq!(queued_receipt.try_recv(), Ok(Some(())));
    }

    #[compio::test]
    async fn given_a_peer_that_stops_reading_when_it_half_closes_should_bound_the_drain() {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair_with_small_buffers().await;
        let (server_out, _server_in, _shutdown, handle) = drive(
            TcpTlsTransportConn::new_server(server_stream, server_config)
                .with_close_grace(Duration::from_millis(100)),
        );
        let mut client = raw_client(client_stream, &cert_chain).await;
        let mut reply: BusMessage = patterned_frame(Command::Reply, BLOCKING_FRAME).into();
        let mut receipt = reply.track_write();
        server_out.try_send(reply).expect("room for a large reply");
        client.read_exact(&mut [0u8]).await.expect("first byte");
        client.close().await.expect("client ends its side");
        compio::time::timeout(WAIT, handle)
            .await
            .expect("close grace bounds the blocked write")
            .expect("server task does not panic");
        assert!(receipt.try_recv().is_err(), "incomplete reply");
    }

    #[compio::test]
    async fn given_a_write_in_flight_when_the_peer_drops_the_connection_should_cancel_its_receipt()
    {
        let (server_config, cert_chain) = server_cfg();
        let (client_stream, server_stream) = connected_pair_with_small_buffers().await;
        let (server_out, _server_in, _server_shutdown, server_handle) = drive(
            TcpTlsTransportConn::new_server(server_stream, server_config),
        );
        let mut client = raw_client(client_stream, &cert_chain).await;

        let mut message: BusMessage = patterned_frame(Command::Reply, BLOCKING_FRAME).into();
        let mut receipt = message.track_write();
        server_out
            .try_send(message)
            .expect("room in the server mailbox");
        client.read_exact(&mut [0u8]).await.expect("first byte");
        drop(client);

        compio::time::timeout(WAIT, server_handle)
            .await
            .expect("server exits after the failed write")
            .expect("server task does not panic");
        assert!(receipt.try_recv().is_err(), "the frame never left whole");
    }

    #[compio::test]
    async fn from_established_via_futures_rustls_exporter_route() {
        // Tripwire for the replica plane's channel-binding path: it
        // handshakes with futures-rustls directly (the only way to reach
        // `export_keying_material`), then converts into the compio
        // `TlsStream` the pump runs on through compio-tls's public
        // `From` impls over `Pin<Box<AsyncStream<S>>>`. A compio-tls
        // bump that closes the From route or changes the compat shape
        // breaks this test at compile time; a bump that breaks exporter
        // symmetry fails the assertions.
        use crate::replica::auth::{EXPORTER_LABEL, EXPORTER_LEN};

        let (server_config, cert_chain) = server_cfg();
        let client_config = client_cfg_trusting(&cert_chain);
        let server_name: ServerName<'static> = "localhost".try_into().expect("server name");

        let (client_stream, server_stream) = connected_pair().await;
        let accept_fut = futures_rustls::TlsAcceptor::from(server_config)
            .accept(Box::pin(AsyncStream::new(server_stream)));
        let connect_fut = futures_rustls::TlsConnector::from(client_config)
            .connect(server_name, Box::pin(AsyncStream::new(client_stream)));
        let (server_res, client_res) = futures::join!(accept_fut, connect_fut);
        let server_tls = server_res.expect("futures-rustls accept");
        let client_tls = client_res.expect("futures-rustls connect");

        let server_exporter = server_tls
            .get_ref()
            .1
            .export_keying_material([0u8; EXPORTER_LEN], EXPORTER_LABEL, None)
            .expect("server exporter");
        let client_exporter = client_tls
            .get_ref()
            .1
            .export_keying_material([0u8; EXPORTER_LEN], EXPORTER_LABEL, None)
            .expect("client exporter");
        assert_eq!(
            server_exporter, client_exporter,
            "exporter must be symmetric across the two ends of one session"
        );
        assert_ne!(
            server_exporter, [0u8; EXPORTER_LEN],
            "exporter must not be all-zero (zero aliases the plaintext binding)"
        );

        // The From route, then a frame through the steady-state pump.
        let server_conn = TcpTlsTransportConn::from_established(TlsStream::from(server_tls));
        let client_conn = TcpTlsTransportConn::from_established(TlsStream::from(client_tls));

        let (_server_out, server_in, server_shutdown, server_handle) = drive(server_conn);
        let (client_out, _client_in, client_shutdown, client_handle) = drive(client_conn);

        client_out
            .send(header_only(Command::Request).into())
            .await
            .expect("client send");
        let received = compio::time::timeout(Duration::from_secs(5), server_in.recv())
            .await
            .expect("server recv within 5 s")
            .expect("server frame");
        assert_eq!(received.header().command, Command::Request);

        server_shutdown.trigger();
        client_shutdown.trigger();
        let _ = compio::time::timeout(Duration::from_secs(5), server_handle).await;
        let _ = compio::time::timeout(Duration::from_secs(5), client_handle).await;
    }

    #[compio::test]
    async fn given_more_queued_frames_than_max_batch_when_a_write_fails_should_report_one_full_batch()
     {
        let (server_config, cert_chain) = server_cfg();
        let client_role = TlsRole::Client {
            config: client_cfg_trusting(&cert_chain),
            server_name: "localhost".try_into().expect("server name"),
        };
        let (client_stream, server_stream) = connected_pair().await;
        let server_fd = server_stream.as_raw_fd();
        let (client_tls, server_tls) = futures::join!(
            handshake(client_role, client_stream),
            handshake(TlsRole::Server(server_config), server_stream),
        );
        let _client_tls = client_tls.expect("client handshake");
        let mut server_tls = server_tls.expect("server handshake");
        shut_down_writes(server_fd);

        let ((), events) = logged_events_while(run_pump(
            &mut server_tls,
            context_with_queued_frames(),
            DEFAULT_CLOSE_GRACE,
        ))
        .await;

        assert_eq!(failed_write_batch_lens(&events), ["2"], "{events:?}");
    }
}
