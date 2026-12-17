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

//! Shared helpers for integration tests of the `message_bus` crate.
//!
//! Each integration test binary in `tests/` includes this module via
//! `mod common;` and uses the helpers to keep the tests compact.
//!
//! Note: integration tests live in separate binaries, so each binary that
//! does not consume every helper triggers `dead_code`. The module-level
//! `#![expect(dead_code)]` below is intentional.

#![expect(dead_code, reason = "each test binary uses a subset of the helpers")]

use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use compio::runtime::JoinHandle;
use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
use message_bus::ConnectionInstaller;
use message_bus::client_listener::RequestHandler;
use message_bus::replica::auth::{ChannelBinding, LinkPlacement, ReplicaAuth};
use message_bus::replica::directory::PeerDirectory;
use message_bus::replica::handshake::{
    CompatibleRelease, ReplicaHandshakeCtx, ReplicaTlsCtx, acceptor_handshake, binary_identity,
};
use message_bus::replica::listener::{self, MessageHandler};
use message_bus::replica::preamble::{Preamble, read_preamble};
use message_bus::transports::tls::{
    AcceptAnyServerCert, REPLICA_ALPN, default_crypto_provider, install_default_crypto_provider,
    self_signed_for_loopback,
};
use message_bus::{
    AcceptedClientFn, AcceptedQuicClientFn, AcceptedQuicConn, AcceptedReplicaFn,
    AcceptedTlsClientFn, AcceptedWsClientFn, AcceptedWssClientFn, ClientConnMeta,
    ClientTransportKind, ConnectionCap, ConnectionPermit, DialedReplicaFn, IggyMessageBus,
    fd_transfer, installer,
};
use rustls::pki_types::ServerName;
use server_common::Message;
use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

const CLIENT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);
const STORAGE_FORMAT: &[u8] = b"test-storage";
const CLIENT_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Build a stub [`ClientConnMeta`] for tests that don't care about
/// peer addr / transport details. Uses `127.0.0.1:0` and the given
/// transport kind. Production install paths would surface the real
/// `SocketAddr` from the accept call site.
#[must_use]
pub fn test_client_meta(client_id: u128, transport: ClientTransportKind) -> ClientConnMeta {
    ClientConnMeta::new(client_id, "127.0.0.1:0".parse().unwrap(), transport)
}

/// Loopback address with OS-chosen port.
#[must_use]
pub fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Build a header-only consensus message with the given command.
///
/// Used by tests to fabricate `Request`, `Reply`, `Ping`, etc. directly.
#[must_use]
#[expect(clippy::cast_possible_truncation, reason = "`HEADER_SIZE` is 256")]
pub fn header_only(command: Command, cluster: u128, replica: u8) -> Message<GenericHeader> {
    Message::<GenericHeader>::new(HEADER_SIZE).transmute_header(|_, h: &mut GenericHeader| {
        h.command = command;
        h.cluster = cluster;
        h.replica = replica;
        h.size = HEADER_SIZE as u32;
    })
}

/// Install the replica handshake identity on a test bus. Production
/// bootstrap does this once per shard; tests call it before wiring the
/// listener / connector callbacks below.
pub fn set_replica_ctx(
    bus: &IggyMessageBus,
    cluster_id: u128,
    self_id: u8,
    replica_count: u8,
    auth: Option<ReplicaAuth>,
) {
    install_replica_ctx(
        bus,
        cluster_id,
        self_id,
        replica_count,
        auth,
        None,
        ([0x5a; 32], Rc::default()),
    );
}

/// A release a test node runs, with what its row of the release
/// compatibility table lists.
#[derive(Clone, Copy)]
pub struct TestRelease<'a> {
    pub release: &'a str,
    pub compatible_with: &'a [&'a str],
}

/// [`set_replica_ctx`] for a node that runs `release`.
pub fn set_replica_ctx_of_release(
    bus: &IggyMessageBus,
    cluster_id: u128,
    self_id: u8,
    replica_count: u8,
    auth: Option<ReplicaAuth>,
    tls: Option<Rc<ReplicaTlsCtx>>,
    release: TestRelease<'_>,
) {
    let identity = release_identity(release.release);
    let compatible_releases = release
        .compatible_with
        .iter()
        .copied()
        .map(compatible_release)
        .collect();
    install_replica_ctx(
        bus,
        cluster_id,
        self_id,
        replica_count,
        auth,
        tls,
        (identity, compatible_releases),
    );
}

fn install_replica_ctx(
    bus: &IggyMessageBus,
    cluster_id: u128,
    self_id: u8,
    replica_count: u8,
    auth: Option<ReplicaAuth>,
    tls: Option<Rc<ReplicaTlsCtx>>,
    (binary_identity, compatible_releases): ([u8; 32], Rc<[CompatibleRelease]>),
) {
    bus.set_replica_handshake_ctx(ReplicaHandshakeCtx {
        binary_identity,
        compatible_releases,
        cluster_id,
        self_id,
        replica_count,
        heartbeat: message_bus::replica::auth::HeartbeatTimings::default(),
        auth: auth.map(Rc::new),
        tls,
    });
}

/// The build identity of a test node that runs `release`.
#[must_use]
pub fn release_identity(release: &str) -> [u8; 32] {
    binary_identity(release, STORAGE_FORMAT)
}

/// The entry for `release` in the compatibility row of a test node.
#[must_use]
pub fn compatible_release(release: &str) -> CompatibleRelease {
    CompatibleRelease::new(release, STORAGE_FORMAT)
}

/// [`set_replica_ctx`] variant with a replica TLS context attached.
pub fn set_replica_ctx_with_tls(
    bus: &IggyMessageBus,
    cluster_id: u128,
    self_id: u8,
    replica_count: u8,
    auth: Option<ReplicaAuth>,
    tls: Rc<ReplicaTlsCtx>,
) {
    install_replica_ctx(
        bus,
        cluster_id,
        self_id,
        replica_count,
        auth,
        Some(tls),
        ([0x5a; 32], Rc::default()),
    );
}

/// Build a self-signed-mode replica TLS context mirroring the production
/// `cluster.tls.self_signed` shape: TLS 1.3 only, `iggy-replica` ALPN,
/// throwaway per-node certificate, accept-any dialer verifier.
#[must_use]
pub fn self_signed_replica_tls_ctx(replica_count: u8) -> Rc<ReplicaTlsCtx> {
    install_default_crypto_provider();
    let creds = self_signed_for_loopback();
    let mut server = rustls::ServerConfig::builder_with_provider(default_crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("TLS 1.3 protocol version")
        .with_no_client_auth()
        .with_single_cert(creds.cert_chain, creds.key_der)
        .expect("server config from self-signed credentials");
    server.alpn_protocols = vec![REPLICA_ALPN.to_vec()];
    let mut client = rustls::ClientConfig::builder_with_provider(default_crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("TLS 1.3 protocol version")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
        .with_no_client_auth();
    client.alpn_protocols = vec![REPLICA_ALPN.to_vec()];
    let peer_names = (0..replica_count)
        .map(|replica_id| {
            (
                replica_id,
                ServerName::try_from("localhost").expect("static server name"),
            )
        })
        .collect();
    Rc::new(ReplicaTlsCtx {
        voter_certificates: Vec::new(),
        server: Arc::new(server),
        client: Arc::new(client),
        peer_names,
    })
}

/// Build an [`AcceptedReplicaFn`] that runs the owning-shard inbound
/// path (acceptor handshake + install) locally on the given bus,
/// bypassing the coordinator but exercising the same admission (cap
/// slot + placement preamble) and handshake code the production shards
/// run. The handshake ack refreshes the bundle, so a single-shard bus
/// brings the peer Up. Requires [`set_replica_ctx`] on the bus.
#[must_use]
pub fn install_replicas_locally(
    bus: Rc<IggyMessageBus>,
    on_message: MessageHandler,
) -> AcceptedReplicaFn {
    Rc::new(move |stream| {
        let install_bus = Rc::clone(&bus);
        let on_message = on_message.clone();
        listener::admit_inbound(&bus, stream, move |stream, link, _owner, slot, deadline| {
            let done_bus = Rc::clone(&install_bus);
            installer::install_replica_inbound(
                &install_bus,
                stream,
                link,
                deadline,
                on_message,
                Box::new(move || done_bus.replica_inbound_handshake_done(slot, link)),
            );
        });
    })
}

/// Build a [`DialedReplicaFn`] that runs the owning-shard outbound path
/// (preamble + dialer handshake + install) locally on the given bus,
/// including the pending-dial mark and the handshake ack the production
/// shard-0 callback and router perform. Requires [`set_replica_ctx`] on
/// the bus.
#[must_use]
pub fn install_dialed_replicas_locally(
    bus: Rc<IggyMessageBus>,
    on_message: MessageHandler,
) -> DialedReplicaFn {
    Rc::new(move |stream, link, _owner| {
        bus.mark_dial_pending(link.replica, link.link);
        let done_bus = Rc::clone(&bus);
        installer::install_replica_outbound(
            &bus,
            link,
            stream,
            on_message.clone(),
            Box::new(move || done_bus.replica_outbound_handshake_done(link)),
        );
    })
}

/// Bind a raw replica `self_id` that admits each dialed link with the real
/// acceptor handshake and then never reads again, so the dialer's frames
/// back up in the kernel buffers of both ends. The cluster, the build
/// identity and the link layout come from `template`, a bus of the same
/// cluster. Dropping the returned task closes the held links.
pub async fn spawn_stalled_replica(
    template: &IggyMessageBus,
    self_id: u8,
) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind(loopback())
        .await
        .expect("bind the stalled replica");
    let addr = listener.local_addr().expect("stalled replica address");
    let ctx = ReplicaHandshakeCtx {
        self_id,
        ..template
            .replica_handshake_ctx()
            .expect("template bus has a replica handshake ctx")
            .clone()
    };
    let layout = template.link_layout();
    let grace = template.config().handshake_grace;
    let accept = compio::runtime::spawn(async move {
        // Held only to keep the links open; the stalled replica never reads.
        #[expect(
            clippy::collection_is_never_read,
            reason = "the vector only keeps the accepted sockets open"
        )]
        let mut held = Vec::new();
        while let Ok((mut stream, _)) = listener.accept().await {
            let bytes = read_preamble(&mut stream, grace)
                .await
                .expect("dialer must send its preamble");
            let preamble = Preamble::admit(bytes, self_id, ctx.replica_count, layout.links())
                .expect("valid preamble");
            acceptor_handshake(
                &mut stream,
                &ctx,
                &PeerDirectory::default(),
                preamble.dialer,
                LinkPlacement {
                    links: layout.links(),
                    link: preamble.link,
                },
                ChannelBinding::Plaintext,
            )
            .await
            .expect("stalled replica must complete replica admission");
            held.push(stream);
        }
    });
    (addr, accept)
}

/// A slot in an uncapped connection cap, for installs that do not test the cap.
pub fn test_permit() -> ConnectionPermit {
    ConnectionCap::new(None)
        .try_acquire()
        .expect("an uncapped cap admits every socket")
}

/// Build an [`AcceptedClientFn`] that mints a local client id (top 16 bits =
/// `shard_id`, bottom 112 bits = per-call counter) and installs the client
/// stream directly on the given bus. Tests use this to bypass the shard-0
/// coordinator while keeping the same install plumbing the production path
/// exercises.
#[must_use]
pub fn install_clients_locally(
    bus: Rc<IggyMessageBus>,
    on_request: RequestHandler,
) -> AcceptedClientFn {
    let counter: Rc<Cell<u128>> = Rc::new(Cell::new(1));
    let shard_id = u128::from(bus.shard_id());
    Rc::new(move |stream| {
        let seq = counter.get();
        counter.set(seq.wrapping_add(1));
        let client_id = (shard_id << 112) | seq;
        let meta = test_client_meta(client_id, ClientTransportKind::Tcp);
        installer::install_client_tcp(&bus, meta, stream, test_permit(), on_request.clone());
    })
}

/// Build an [`AcceptedQuicClientFn`] that mints a local client id and
/// installs the QUIC connection directly on the given bus. Mirror of
/// [`install_clients_locally`] for the QUIC plane.
#[must_use]
pub fn install_quic_clients_locally(
    bus: Rc<IggyMessageBus>,
    on_request: RequestHandler,
) -> AcceptedQuicClientFn {
    let counter: Rc<Cell<u128>> = Rc::new(Cell::new(1));
    let shard_id = u128::from(bus.shard_id());
    Rc::new(move |conn: AcceptedQuicConn| {
        let seq = counter.get();
        counter.set(seq.wrapping_add(1));
        let client_id = (shard_id << 112) | seq;
        let meta = test_client_meta(client_id, ClientTransportKind::Quic);
        installer::install_client_quic(&bus, meta, conn, on_request.clone());
    })
}

/// Build an [`AcceptedWsClientFn`] that mints a local client id, dups
/// the accepted fd (mirroring the production cross-shard fd-ship
/// path), and hands it to [`ConnectionInstaller::install_client_ws_fd`]
/// on the given bus. Single-shard tests bypass the inter-shard
/// channel by dup'ing locally; the install path runs `accept_async`
/// and `install_client_ws` exactly as the production
/// owning-shard router would.
#[must_use]
pub fn install_ws_clients_locally(
    bus: Rc<IggyMessageBus>,
    on_request: RequestHandler,
) -> AcceptedWsClientFn {
    let counter: Rc<Cell<u128>> = Rc::new(Cell::new(1));
    let shard_id = u128::from(bus.shard_id());
    Rc::new(move |stream| {
        let seq = counter.get();
        counter.set(seq.wrapping_add(1));
        let client_id = (shard_id << 112) | seq;
        let fd = fd_transfer::dup_fd(&stream).expect("dup_fd");
        drop(stream);
        let meta = test_client_meta(client_id, ClientTransportKind::Ws);
        bus.install_client_ws_fd(fd, meta, test_permit(), on_request.clone());
    })
}

/// Build an [`AcceptedTlsClientFn`] that mints a local client id and
/// duplicates the raw TCP-TLS fd into the owning-shard installer. This
/// exercises fd wrapping locally; server integration tests cover routing
/// from the production accept callback to a different shard.
#[must_use]
pub fn install_tls_clients_locally(
    bus: Rc<IggyMessageBus>,
    on_request: RequestHandler,
) -> AcceptedTlsClientFn {
    let counter: Rc<Cell<u128>> = Rc::new(Cell::new(1));
    let shard_id = u128::from(bus.shard_id());
    Rc::new(move |stream, config| {
        let seq = counter.get();
        counter.set(seq.wrapping_add(1));
        let client_id = (shard_id << 112) | seq;
        let meta = test_client_meta(client_id, ClientTransportKind::TcpTls);
        let fd = fd_transfer::dup_fd(&stream).expect("dup_fd");
        drop(stream);
        bus.install_client_tcp_tls_fd(fd, meta, config, test_permit(), on_request.clone());
    })
}

/// Build an [`AcceptedWssClientFn`] that mints a local client id and
/// duplicates the raw WSS fd into the owning-shard installer. The
/// install path drives both the rustls handshake and the WS HTTP-Upgrade
/// inside the transport's `run` body.
#[must_use]
pub fn install_wss_clients_locally(
    bus: Rc<IggyMessageBus>,
    on_request: RequestHandler,
) -> AcceptedWssClientFn {
    let counter: Rc<Cell<u128>> = Rc::new(Cell::new(1));
    let shard_id = u128::from(bus.shard_id());
    Rc::new(move |stream, config| {
        let seq = counter.get();
        counter.set(seq.wrapping_add(1));
        let client_id = (shard_id << 112) | seq;
        let meta = test_client_meta(client_id, ClientTransportKind::Wss);
        let fd = fd_transfer::dup_fd(&stream).expect("dup_fd");
        drop(stream);
        bus.install_client_wss_fd(fd, meta, config, test_permit(), on_request.clone());
    })
}

pub async fn wait_for_client_count(bus: &IggyMessageBus, count: usize) {
    compio::time::timeout(CLIENT_CLEANUP_TIMEOUT, async {
        while bus.clients().len() != count {
            compio::time::sleep(CLIENT_POLL_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected {count} clients, got {}", bus.clients().len()));
}

pub async fn assert_failed_tls_installs_are_removed(transport: ClientTransportKind) {
    const OWNER: u16 = 1;
    const FIRST_CLIENT_ID: u128 = (OWNER as u128) << 112 | 1;
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);
    let bus = Rc::new(IggyMessageBus::new(OWNER));
    let request_seen = Rc::new(Cell::new(false));
    let seen_by_handler = Rc::clone(&request_seen);
    let on_request: RequestHandler = Rc::new(move |_, _| seen_by_handler.set(true));
    let credentials = self_signed_for_loopback();
    let (listener, config, address, accepted) = match transport {
        ClientTransportKind::TcpTls => {
            let (listener, config, address) =
                message_bus::client_listener::tcp_tls::bind(loopback(), credentials).unwrap();
            (
                listener,
                config,
                address,
                install_tls_clients_locally(Rc::clone(&bus), on_request),
            )
        }
        ClientTransportKind::Wss => {
            let (listener, config, address) =
                message_bus::client_listener::wss::bind(loopback(), credentials).unwrap();
            (
                listener,
                config,
                address,
                install_wss_clients_locally(Rc::clone(&bus), on_request),
            )
        }
        ClientTransportKind::Tcp | ClientTransportKind::Ws | ClientTransportKind::Quic | _ => {
            panic!("expected encrypted TCP transport")
        }
    };

    let mut invalid = TcpStream::connect(address).await.unwrap();
    accepted(listener.accept().await.unwrap().0, Arc::clone(&config));
    assert!(bus.client_meta(FIRST_CLIENT_ID).is_some());
    invalid
        .write_all(b"GET / HTTP/1.1\r\n\r\n")
        .await
        .0
        .unwrap();
    wait_for_client_count(&bus, 0).await;
    assert!(bus.client_meta(FIRST_CLIENT_ID).is_none());

    let stalled = TcpStream::connect(address).await.unwrap();
    accepted(listener.accept().await.unwrap().0, Arc::clone(&config));
    assert!(bus.client_meta(FIRST_CLIENT_ID + 1).is_some());
    // Poll the spawned transport so shutdown interrupts a pending handshake.
    compio::time::sleep(CLIENT_POLL_INTERVAL).await;
    assert_eq!(
        bus.shutdown(SHUTDOWN_TIMEOUT).await.force,
        0,
        "stalled {transport:?} handshake must observe shutdown without force-cancellation"
    );
    assert!(bus.clients().is_empty());
    assert!(bus.client_meta(FIRST_CLIENT_ID + 1).is_none());

    let late = TcpStream::connect(address).await.unwrap();
    accepted(listener.accept().await.unwrap().0, config);
    assert!(
        bus.clients().is_empty(),
        "setup after shutdown must be rejected"
    );
    assert!(bus.client_meta(FIRST_CLIENT_ID + 2).is_none());
    for mut peer in [stalled, late] {
        let result = compio::time::timeout(CLIENT_CLEANUP_TIMEOUT, peer.read(vec![0]))
            .await
            .expect("shutdown must close pending and late handshake sockets")
            .0;
        assert_eq!(result.unwrap(), 0);
    }
    assert!(
        !request_seen.get(),
        "failed handshakes must not dispatch requests"
    );
}
