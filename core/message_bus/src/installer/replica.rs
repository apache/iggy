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

//! Replica plane install paths. TCP only by design.

use super::common::drain_rejected_registration;
use crate::lifecycle::{FusedShutdown, InstanceToken, Shutdown, ShutdownToken};
use crate::replica::auth::{ChannelBinding, EXPORTER_LABEL, EXPORTER_LEN, LinkPlacement};
use crate::replica::directory::roster_slot_available;
use crate::replica::handshake::ReplicaTlsCtx;
use crate::replica::handshake::{self, ReplicaHandshakeCtx};
use crate::replica::listener::MessageHandler;
use crate::replica::preamble::{Preamble, write_preamble};
use crate::socket_opts::apply_replica_socket_options;
use crate::transports::tcp::TcpTransportConn;
use crate::transports::tcp_tls::TcpTlsTransportConn;
use crate::transports::tls::with_tls_buffers;
use crate::transports::{ActorContext, TransportConn};
use crate::{IggyMessageBus, ReplicaHandshakeDoneFn, ReplicaLinkId};
use async_channel::Receiver;
use compio::io::{AsyncRead, AsyncWrite};
use compio::net::TcpStream;
use compio::runtime::JoinHandle;
use compio::tls::TlsStream;
use futures::FutureExt;
use iggy_binary_protocol::GenericHeader;
use server_common::Message;
use std::cell::Cell;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Shared scaffold for both delegated install directions: shutdown
/// gate, handshake ctx fetch, socket options, then the direction's
/// handshake future (built by `make`) spawned to end by `deadline`, the
/// end of the link's one `handshake_grace` budget. Fires `on_done` (the
/// shard-0 outcome ack) on every exit path. The handshake runs in its own spawned task so a
/// slow or hostile peer never stalls the shard's frame pump; handshake
/// failures are logged at their cause site, only the grace timeout is
/// logged here.
///
/// The shutdown gate skips handshake work during teardown; a shutdown
/// that begins mid-handshake is caught again by the pre-install checks
/// in [`accept_and_install`] / [`dial_and_install`].
///
/// Linux does not propagate `TCP_NODELAY` from the listener to the
/// accepted fd, so we toggle it here on every installed stream, with the
/// keepalive and the user timeout that clear a dead link (see
/// [`apply_replica_socket_options`]). A miss is logged, not a failure.
fn spawn_replica_install<Fut>(
    bus: &Rc<IggyMessageBus>,
    stream: TcpStream,
    peer: String,
    deadline: Instant,
    on_done: ReplicaHandshakeDoneFn,
    make: impl FnOnce(Rc<IggyMessageBus>, ReplicaHandshakeCtx, TcpStream, String) -> Fut,
) where
    Fut: Future<Output = Result<(), ()>> + 'static,
{
    if bus.is_shutting_down() {
        on_done();
        return;
    }
    let Some(ctx) = bus.replica_handshake_ctx().cloned() else {
        warn!(
            peer = %peer,
            "dropping delegated replica connection: no handshake ctx installed"
        );
        on_done();
        return;
    };
    if let Err(e) = apply_replica_socket_options(&stream, bus.config().replica_user_timeout) {
        warn!(peer = %peer, "socket options failed on delegated replica fd: {e}");
    }
    let grace = bus.config().handshake_grace;
    let fut = make(Rc::clone(bus), ctx, stream, peer.clone());
    let bus_for_task = Rc::clone(bus);
    let handle = compio::runtime::spawn(async move {
        let budget = deadline.saturating_duration_since(Instant::now());
        let outcome = compio::time::timeout(budget, fut).await;
        if outcome.is_err() {
            warn!(
                peer = %peer,
                grace = ?grace,
                "delegated replica handshake exceeded handshake_grace; closing connection"
            );
        }
        if !matches!(outcome, Ok(Ok(()))) {
            bus_for_task.count_link_event(|stats| stats.handshake_failures += 1);
        }
        on_done();
    });
    bus.track_background(handle);
}

/// Owning-shard entry for a delegated INBOUND replica link.
///
/// When `cluster.tls` is configured, wraps the raw stream as a TLS
/// server first; the acceptor handshake then runs over the encrypted
/// stream. The preamble read on shard 0, the TLS wrap and the replica
/// handshake share ONE `handshake_grace` budget, which ends at
/// `deadline`, so a peer cannot stretch admission to two grace windows
/// by stalling between the steps.
///
/// Shard 0 placed the link from its preamble, so `link` names the peer
/// and the link the hello must announce; the acceptor refuses any other.
pub fn install_replica_inbound(
    bus: &Rc<IggyMessageBus>,
    stream: TcpStream,
    link: ReplicaLinkId,
    deadline: Instant,
    on_message: MessageHandler,
    on_done: ReplicaHandshakeDoneFn,
) {
    let peer = stream
        .peer_addr()
        .map_or_else(|_| "unknown".to_string(), |addr| addr.to_string());
    spawn_replica_install(
        bus,
        stream,
        peer,
        deadline,
        on_done,
        |bus, ctx, stream, peer| {
            async move {
                match ctx.tls.clone() {
                    None => {
                        let read_buffer = bus.config().replica_read_buffer_size;
                        let read_stats = bus.replica_read_stats();
                        accept_and_install(
                            &bus,
                            stream,
                            AcceptParams {
                                ctx: &ctx,
                                link,
                                binding: ChannelBinding::Plaintext,
                            },
                            move |stream| {
                                TcpTransportConn::new(stream)
                                    .with_replica_read(read_buffer, read_stats)
                            },
                            on_message,
                            &peer,
                        )
                        .await
                    }
                    Some(tls) => {
                        // Handshake with futures-rustls directly (compio-tls's
                        // TlsAcceptor hides the rustls connection, so the
                        // exporter is unreachable through it), mirroring
                        // compio-tls's own adapter: compat-wrap, pin, accept,
                        // then convert into the compio TlsStream the pump runs
                        // on via compio-tls's public From impls.
                        let tls_stream = futures_rustls::TlsAcceptor::from(Arc::clone(&tls.server))
                            .accept(Box::pin(with_tls_buffers(stream)))
                            .await
                            .map_err(|e| warn!(peer = %peer, "replica TLS accept failed: {e}"))?;
                        if !tls.certificate_matches_slot(
                            link.replica,
                            ReplicaTlsCtx::certificate_digest(
                                tls_stream.get_ref().1.peer_certificates(),
                            ),
                            bus.peer_directory(),
                        ) {
                            warn!(
                                replica = link.replica,
                                "Replica certificate does not match the announced slot"
                            );
                            return Err(());
                        }
                        let binding = exporter_binding(tls_stream.get_ref().1)
                            .map_err(|e| warn!(peer = %peer, "replica TLS exporter failed: {e}"))?;
                        let close_grace = bus.config().close_grace;
                        accept_and_install(
                            &bus,
                            TlsStream::from(tls_stream),
                            AcceptParams {
                                ctx: &ctx,
                                link,
                                binding,
                            },
                            |tls_stream| {
                                TcpTlsTransportConn::from_established(tls_stream)
                                    .with_close_grace(close_grace)
                            },
                            on_message,
                            &peer,
                        )
                        .await
                    }
                }
            }
        },
    );
}

/// The acceptor handshake inputs of one inbound link.
struct AcceptParams<'a> {
    ctx: &'a ReplicaHandshakeCtx,
    /// The peer and the link that shard 0 placed from the preamble.
    link: ReplicaLinkId,
    /// What every MAC of the handshake binds, see [`ChannelBinding`].
    binding: ChannelBinding,
}

/// Shared tail of the inbound path: run the acceptor handshake over
/// `stream` (plaintext or TLS) and install the connection built by
/// `make_conn` as `params.link`.
async fn accept_and_install<S, C, F>(
    bus: &Rc<IggyMessageBus>,
    mut stream: S,
    params: AcceptParams<'_>,
    make_conn: F,
    on_message: MessageHandler,
    peer: &str,
) -> Result<(), ()>
where
    S: AsyncRead + AsyncWrite,
    C: TransportConn,
    F: FnOnce(S) -> C,
{
    let AcceptParams { ctx, link, binding } = params;
    handshake::acceptor_handshake(
        &mut stream,
        ctx,
        bus.peer_directory(),
        link.replica,
        placement(bus, link),
        binding,
    )
    .await
    .map_err(|e| warn!(peer = %peer, "delegated replica handshake failed: {e}"))?;
    if !bus.is_shutting_down() {
        install_replica_conn(bus, link, make_conn(stream), on_message);
    }
    Ok(())
}

/// What the hello of `link` carries: this node's layout and the link.
fn placement(bus: &IggyMessageBus, link: ReplicaLinkId) -> LinkPlacement {
    LinkPlacement {
        links: bus.link_layout().links(),
        link: link.link,
    }
}

/// Derive the PSK channel binding from an established rustls session.
///
/// Both ends call this with the same label and empty context, so the
/// values agree exactly when the two PSK handshake halves run inside the
/// SAME TLS session; a relay MITM terminates two sessions and the MACs
/// fail. TLS 1.3 (the only version the replica plane negotiates) defines
/// the exporter for every session, so an error here is unexpected and
/// drops the connection.
pub(crate) fn exporter_binding<Data>(
    conn: &rustls::ConnectionCommon<Data>,
) -> Result<ChannelBinding, rustls::Error> {
    let exporter = conn.export_keying_material([0u8; EXPORTER_LEN], EXPORTER_LABEL, None)?;
    Ok(ChannelBinding::Tls(exporter))
}

/// Owning-shard entry for a delegated OUTBOUND replica link: write the
/// placement preamble, run the dialer handshake under `handshake_grace`
/// and install on success.
///
/// The preamble goes out on the raw socket, ahead of any TLS byte, so
/// shard 0 of the peer can read it and delegate the socket before TLS
/// starts. When `cluster.tls` is configured the dialer then wraps the raw
/// stream as a TLS client (SNI + certificate-verify name from the roster
/// via `ReplicaTlsCtx::peer_names`); preamble, TLS wrap and replica
/// handshake share ONE `handshake_grace` budget. The peer id is known
/// upfront (configured roster); failures are log-only - the shard-0
/// reconnect sweep redials once the ack clears the pending entry.
/// A directory peer's id comes from the directory, and its admitted IP names and verifies it.
pub fn install_replica_outbound(
    bus: &Rc<IggyMessageBus>,
    link: ReplicaLinkId,
    stream: TcpStream,
    on_message: MessageHandler,
    on_done: ReplicaHandshakeDoneFn,
) {
    let peer_id = link.replica;
    let peer = format!("replica {peer_id} link {}", link.link);
    let deadline = Instant::now() + bus.config().handshake_grace;
    spawn_replica_install(
        bus,
        stream,
        peer,
        deadline,
        on_done,
        move |bus, ctx, mut stream, peer| {
            async move {
                let preamble = Preamble {
                    dialer: ctx.self_id,
                    link: link.link,
                };
                write_preamble(&mut stream, preamble)
                    .await
                    .map_err(|e| warn!(peer = %peer, "replica preamble write failed: {e}"))?;
                match ctx.tls.clone() {
                    None => {
                        let read_buffer = bus.config().replica_read_buffer_size;
                        let read_stats = bus.replica_read_stats();
                        dial_and_install(
                            &bus,
                            stream,
                            &ctx,
                            link,
                            ChannelBinding::Plaintext,
                            move |stream| {
                                TcpTransportConn::new(stream)
                                    .with_replica_read(read_buffer, read_stats)
                            },
                            on_message,
                        )
                        .await
                    }
                    Some(tls) => {
                        let (peers, released) = bus.peer_directory().snapshot();
                        let name = match peers.iter().find(|entry| entry.slot == peer_id) {
                            Some(occupant) => rustls::pki_types::ServerName::try_from(
                                occupant.endpoint.host().to_string(),
                            )
                            .ok(),
                            None if roster_slot_available(released, peer_id) => {
                                tls.peer_names.get(&peer_id).cloned()
                            }
                            None => None,
                        };
                        let Some(peer_name) = name else {
                            warn!(
                                peer = %peer,
                                "no TLS peer name for replica id; dropping dialed connection"
                            );
                            return Err(());
                        };
                        // Direct futures-rustls handshake for exporter access;
                        // see the inbound twin for the rationale.
                        let tls_stream =
                            futures_rustls::TlsConnector::from(Arc::clone(&tls.client))
                                .connect(peer_name, Box::pin(with_tls_buffers(stream)))
                                .await
                                .map_err(
                                    |e| warn!(peer = %peer, "replica TLS connect failed: {e}"),
                                )?;
                        if !tls.certificate_matches_slot(
                            link.replica,
                            ReplicaTlsCtx::certificate_digest(
                                tls_stream.get_ref().1.peer_certificates(),
                            ),
                            bus.peer_directory(),
                        ) {
                            warn!(
                                replica = link.replica,
                                "Replica certificate does not match the announced slot"
                            );
                            return Err(());
                        }
                        let binding = exporter_binding(tls_stream.get_ref().1)
                            .map_err(|e| warn!(peer = %peer, "replica TLS exporter failed: {e}"))?;
                        let close_grace = bus.config().close_grace;
                        dial_and_install(
                            &bus,
                            TlsStream::from(tls_stream),
                            &ctx,
                            link,
                            binding,
                            |tls_stream| {
                                TcpTlsTransportConn::from_established(tls_stream)
                                    .with_close_grace(close_grace)
                            },
                            on_message,
                        )
                        .await
                    }
                }
            }
        },
    );
}

/// Shared tail of the outbound path: run the dialer handshake over
/// `stream` (plaintext or TLS) and install the connection built by
/// `make_conn` as `link`.
async fn dial_and_install<S, C, F>(
    bus: &Rc<IggyMessageBus>,
    mut stream: S,
    ctx: &ReplicaHandshakeCtx,
    link: ReplicaLinkId,
    binding: ChannelBinding,
    make_conn: F,
    on_message: MessageHandler,
) -> Result<(), ()>
where
    S: AsyncRead + AsyncWrite,
    C: TransportConn,
    F: FnOnce(S) -> C,
{
    handshake::dialer_handshake(
        &mut stream,
        ctx,
        bus.peer_directory(),
        link.replica,
        placement(bus, link),
        binding,
    )
    .await?;
    if !bus.is_shutting_down() {
        install_replica_conn(bus, link, make_conn(stream), on_message);
    }
    Ok(())
}

/// Install a pre-wrapped replica connection on the bus.
///
/// Generic over [`TransportConn`] so alternate transports (WS via
/// shard-0 TLS terminator, QUIC via `compio-quic`) plug in behind the
/// same registry-insert + instance-token fencing + install-race
/// handling. TCP-specific socket options live in the
/// `spawn_replica_install` scaffold; transports with no equivalent
/// layer call this entry directly with their already-configured
/// connection.
pub fn install_replica_conn<C: TransportConn>(
    bus: &Rc<IggyMessageBus>,
    link: ReplicaLinkId,
    conn: C,
    on_message: MessageHandler,
) {
    let peer_id = link.replica;
    if bus.replicas().contains(peer_id) {
        debug!(
            replica = peer_id,
            link = link.link,
            "a link to this replica is already registered on this shard, dropping delegated fd"
        );
        drop(conn);
        return;
    }

    // Atomically claim the link's owner-table slot before spawning any
    // task. The claim only takes a free slot, so a second connection for
    // an installed (peer, link) is refused here without ever touching the
    // local registry: no orphan post-loop and no need for
    // `RejectedRegistration`-style drain on this path. The live link stays.
    // A half-open one goes away through keepalive, its user timeout or the
    // peer's RST, which frees the slot for the next redial.
    if !bus.mark_replica_owned(link) {
        warn!(
            replica = peer_id,
            link = link.link,
            epoch = link.epoch,
            current = ?bus.owner_table().claim(peer_id, link.link),
            "replica link already installed, refusing the new connection"
        );
        drop(conn);
        return;
    }

    let (tx, rx) = async_channel::bounded(bus.peer_queue_capacity());
    let (in_tx, in_rx) =
        async_channel::bounded::<Message<GenericHeader>>(bus.peer_queue_capacity());

    // Writer and reader both observe abnormal close and used to fire
    // `notify_connection_lost` twice per disconnect, double-clearing the
    // owner-table slot and double-firing any installed test callback.
    // Shared one-shot guard: whichever post-loop runs first wins.
    let notified = Rc::new(Cell::new(false));
    // If the registry insert below races with a concurrent install for
    // the same peer id and loses, both spawned halves must skip their
    // post-loop cleanup: the loser's `replicas().remove` /
    // `close_peer_if_token_matches` calls would no-op against the winner's
    // generation token (so they can't evict the live entry), but the loser
    // also drives `replica_dispatch_loop`, which must never hand the
    // winner's replica id to `on_message`.
    let install_aborted = Rc::new(Cell::new(false));

    // Generation token published by the registry on a successful insert.
    // Writer and reader post-loops release the slot only when the stored
    // token matches; a stale-install exit that wakes up after a later
    // reinstall would otherwise evict the new slot.
    let install_token: Rc<Cell<Option<InstanceToken>>> = Rc::new(Cell::new(None));

    // Per-connection shutdown used to kick the transport off its
    // `io_uring` read SQE when the registry insert below loses a race.
    // The bus-wide token cannot be triggered here (it would tear down
    // every other connection); closing the bus-side outbound sender
    // also does not reach a reader blocked on
    // [`crate::framing::read_message`]. The `Shutdown` is moved into
    // the registry entry on success so its `Sender` survives the
    // connection's lifetime: dropping the `Shutdown` would close the
    // broadcast channel and falsely wake the `ShutdownToken`'s
    // listeners. On insert race the loser receives the `Shutdown` back
    // via `RejectedRegistration` and triggers it before draining the
    // orphan tasks.
    let (conn_shutdown, conn_token) = Shutdown::new();

    // The transport observes a single fused shutdown signal in its
    // `ActorContext`. `FusedShutdown::wait` resolves on either the
    // bus-wide token or the per-connection token, with no spawned bridge
    // task and no third broadcast channel: the merge is folded into the
    // await site. The per-connection `Shutdown` (the producer half) is
    // moved into the registry entry on success so its `Sender` survives
    // the connection's lifetime and is triggered explicitly by the
    // insert-race rejection path.
    let transport_shutdown = FusedShutdown::new(bus.token(), conn_token.clone());

    let label: &'static str = "replica";
    let peer_fmt = format!("{peer_id}");
    let ctx = ActorContext {
        in_tx,
        rx,
        shutdown: transport_shutdown,
        conn_shutdown: conn_shutdown.clone(),
        max_batch: bus.config().max_batch,
        max_message_size: bus.config().max_message_size,
        label,
        peer: peer_fmt,
    };

    let cells = InstallCells {
        notified: &notified,
        install_aborted: &install_aborted,
        install_token: &install_token,
    };
    let transport_handle = spawn_replica_transport(bus, link, conn, ctx, cells);
    let close_peer_timeout = bus.config().close_peer_timeout;
    let dispatch_handle = spawn_replica_dispatch(
        bus,
        link,
        in_rx,
        on_message,
        conn_token,
        cells,
        close_peer_timeout,
    );

    match bus.replicas().insert(
        peer_id,
        tx,
        transport_handle,
        dispatch_handle,
        conn_shutdown,
    ) {
        Ok(token) => {
            // Owner-table slot was already claimed at the top of this
            // function; nothing more to publish here. The matching
            // release runs from `IggyMessageBus::notify_connection_lost`
            // on either of the post-loop guards firing. Shard 0 learns of
            // the install from the handshake ack and counts it towards
            // the bundle of the peer.
            install_token.set(Some(token));
            info!(
                replica = peer_id,
                link = link.link,
                epoch = link.epoch,
                "replica link installed"
            );
        }
        Err(rejected) => {
            // Defensive: on single-threaded compio there is no `.await`
            // between the contains-check above and this insert, so a
            // same-shard parallel install cannot interleave and this
            // branch is unreachable. Kept as belt-and-suspenders in case
            // a future refactor inserts an `.await` in the synchronous
            // setup block: we own the owner-table slot from the CAS at
            // the top, so unstamp it before draining the orphan to
            // avoid an owner-table entry with no live registry.
            install_aborted.set(true);
            let _: bool = bus.clear_replica_owned(link);
            warn!(replica = peer_id, "replica registry insert raced");
            // Allow bounded cooperative cleanup of the losing connection.
            // Track the drain so bus shutdown awaits it; dropping its
            // handle would cancel that cleanup.
            let drain_handle =
                compio::runtime::spawn(drain_rejected_registration(rejected, close_peer_timeout));
            bus.track_background(drain_handle);
        }
    }
}

/// The cells that [`install_replica_conn`] shares with the transport and
/// dispatch tasks of one connection. Each one is described at its
/// creation there.
#[derive(Clone, Copy)]
struct InstallCells<'a> {
    notified: &'a Rc<Cell<bool>>,
    install_aborted: &'a Rc<Cell<bool>>,
    install_token: &'a Rc<Cell<Option<InstanceToken>>>,
}

/// Spawn the transport task of a replica connection. On exit, also on a
/// panic, it evicts the registry slot and reports the lost link once.
fn spawn_replica_transport<C: TransportConn>(
    bus: &Rc<IggyMessageBus>,
    link: ReplicaLinkId,
    conn: C,
    ctx: ActorContext,
    cells: InstallCells<'_>,
) -> JoinHandle<()> {
    let peer_id = link.replica;
    let bus_for_transport = Rc::clone(bus);
    let aborted_transport = Rc::clone(cells.install_aborted);
    let token_for_transport = Rc::clone(cells.install_token);
    let notified_transport = Rc::clone(cells.notified);
    compio::runtime::spawn(async move {
        // Scopeguard so registry eviction + connection-lost notification fire
        // on PANIC as well as clean exit. compio's `spawn` wraps the future
        // with `AssertUnwindSafe(future).catch_unwind()` which silently
        // swallows panics; without this guard a panicking transport would
        // leak its registry slot and `notify_connection_lost` would never
        // fire, leaving the bus convinced the peer is still up until a
        // higher-layer timeout fallback notices.
        // Order-independent vs the dispatch-side scopeguard: `notified`
        // is a single shared `Cell<bool>` whose `replace(true)` runs at
        // most one `notify_connection_lost` regardless of which guard
        // unwinds first. Per F13 retraction.
        let _cleanup = scopeguard::guard((), |()| {
            if aborted_transport.get() || bus_for_transport.is_shutting_down() {
                return;
            }
            let Some(token) = token_for_transport.get() else {
                return;
            };
            if !bus_for_transport
                .replicas()
                .remove_if_token_matches(peer_id, token)
            {
                return;
            }
            if !notified_transport.replace(true) {
                bus_for_transport.notify_connection_lost(link, "transport task exited");
            }
        });
        conn.run(ctx).await;
    })
}

/// Spawn the dispatch task of a replica connection: it hands each inbound
/// message to `on_message` and closes the link when the loop ends.
fn spawn_replica_dispatch(
    bus: &Rc<IggyMessageBus>,
    link: ReplicaLinkId,
    in_rx: Receiver<Message<GenericHeader>>,
    on_message: MessageHandler,
    conn_token: ShutdownToken,
    cells: InstallCells<'_>,
    close_peer_timeout: Duration,
) -> JoinHandle<()> {
    let peer_id = link.replica;
    let bus_for_dispatch = Rc::clone(bus);
    let bus_for_dispatch_guard = Rc::clone(bus);
    let bus_token_dispatch = bus.token();
    let bus_token_dispatch_guard = bus.token();
    let conn_token_dispatch = conn_token;
    let aborted_dispatch = Rc::clone(cells.install_aborted);
    let aborted_dispatch_guard = Rc::clone(cells.install_aborted);
    let token_for_dispatch = Rc::clone(cells.install_token);
    let token_for_dispatch_guard = Rc::clone(cells.install_token);
    let notified_dispatch = Rc::clone(cells.notified);
    let notified_dispatch_guard = Rc::clone(cells.notified);
    compio::runtime::spawn(async move {
        // Scopeguard mirroring the transport-side cleanup so a panic
        // inside the dispatch loop (most likely from a panicking
        // `on_message` handler) still evicts the registry slot and fires
        // `notify_connection_lost`. compio's `spawn` wraps the future in
        // `AssertUnwindSafe(future).catch_unwind()` which silently
        // swallows panics; without this guard the bus would believe the
        // peer is still up until the transport notices a half-open
        // socket (peer EOF) or the bus-wide shutdown fires.
        //
        // Sync subset only: drop the registry entry (its stored
        // `Shutdown` drops with it, closing the per-connection broadcast
        // channel and waking the transport's `FusedShutdown.wait()`)
        // plus `notify_connection_lost`. The async drain
        // (`close_peer_if_token_matches`, which awaits the writer handle
        // under `close_peer_timeout`) runs only on clean exit below;
        // when both paths run, the second observes the registry slot
        // already gone and the `notified` flag already set, so it
        // becomes a no-op.
        // Order-independent vs the transport-side scopeguard: see the
        // matching note above; `notified.replace(true)` dedups across
        // both paths regardless of unwind order.
        let _dispatch_cleanup = scopeguard::guard((), |()| {
            if aborted_dispatch_guard.get() || bus_token_dispatch_guard.is_triggered() {
                return;
            }
            let Some(token) = token_for_dispatch_guard.get() else {
                return;
            };
            if bus_for_dispatch_guard
                .replicas()
                .remove_if_token_matches(peer_id, token)
                && !notified_dispatch_guard.replace(true)
            {
                bus_for_dispatch_guard
                    .notify_connection_lost(link, "dispatch task panicked or aborted");
            }
        });

        replica_dispatch_loop(
            link,
            in_rx,
            &on_message,
            &bus_token_dispatch,
            &conn_token_dispatch,
            &aborted_dispatch,
        )
        .await;
        if aborted_dispatch.get() {
            debug!(
                replica = peer_id,
                "aborted replica install: skipping post-loop cleanup"
            );
            return;
        }
        if !bus_token_dispatch.is_triggered() {
            let Some(token) = token_for_dispatch.get() else {
                return;
            };
            let reason = if conn_token_dispatch.is_triggered() {
                "closed with its torn down bundle"
            } else {
                "dispatch loop ended (inbound channel closed)"
            };
            let closed = bus_for_dispatch
                .replicas()
                .close_peer_if_token_matches(peer_id, token, close_peer_timeout)
                .await;
            if closed && !notified_dispatch.replace(true) {
                bus_for_dispatch.notify_connection_lost(link, reason);
            }
        }
        info!(replica = peer_id, "peer replica disconnected");
    })
}

/// Dispatch loop for a delegated replica connection. Pulls inbound
/// consensus messages from the transport's per-connection inbound
/// channel and hands each off to the bus-installed handler.
///
/// `aborted` is set by the installer when the registry insert loses a
/// duplicate-replica-id race. The loop checks it before dispatching
/// each message so the losing dispatcher can never invoke `on_message`
/// with the replica id owned by the winning install — otherwise two
/// physical peers would feed the same VSR slot and break replication
/// safety.
///
/// `conn_token` is a per-connection shutdown the installer triggers
/// from the insert-race path; alongside the bus-wide token, both wake
/// this loop without waiting for the transport to drop its
/// `Sender<Message>`.
async fn replica_dispatch_loop(
    link: ReplicaLinkId,
    in_rx: Receiver<Message<GenericHeader>>,
    on_message: &MessageHandler,
    token: &ShutdownToken,
    conn_token: &ShutdownToken,
    aborted: &Cell<bool>,
) {
    let replica_id = link.replica;
    loop {
        futures::select! {
            () = token.wait().fuse() => {
                debug!(replica = replica_id, "replica dispatch loop shutting down");
                return;
            }
            () = conn_token.wait().fuse() => {
                debug!(replica = replica_id, "replica dispatch loop aborted by per-connection shutdown");
                return;
            }
            result = in_rx.recv().fuse() => {
                let Ok(msg) = result else {
                    debug!(replica = replica_id, "replica dispatch: inbound queue closed");
                    return;
                };
                if aborted.get() {
                    return;
                }
                on_message(link, msg);
            }
        }
    }
}
