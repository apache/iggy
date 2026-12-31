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

//! Connect listener for shared memory clients. Runs only on shard 0.
//!
//! A client that holds a TCP link sends a [`ConnectRequest`] over the
//! connect service of the server key and notifies the wake service of
//! that key. The listener hands each request to `on_request`, which
//! checks it, picks the owning shard and waits for that shard. The
//! listener holds the request until the reply exists.
//!
//! A client stops to wait after [`IPC_CONNECT_TIMEOUT`], so the listener
//! drops a request that has no reply by then. The connect service admits
//! one request for each client process, which bounds the requests in
//! flight.

use crate::lifecycle::ShutdownToken;
use crate::transports::ipc::IpcEndpoint;
use compio::runtime::fd::PollFd;
use futures::future::LocalBoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use iggy_ipc::config::ServerService;
use iggy_ipc::connect::{self, ConnectServer, ConnectServiceError, HeldConnectRequest};
use iggy_ipc::handshake::{ConnectReply, ConnectRequest};
use iggy_ipc::link::IPC_CONNECT_TIMEOUT;
use iggy_ipc::name::ServerKey;
use iggy_ipc::reserve::{IPC_SHM_HEADROOM, ReserveError, ensure_free_space};
use iggy_ipc::wake::{WakeError, WakeLimits, WakeListener};
use std::io;
use std::rc::Rc;
use thiserror::Error;
use tracing::{debug, error, info, warn};

/// Builds the reply to one request. It checks the request, sends it to
/// the owning shard and waits for the answer of that shard.
pub type IpcConnectFn = Rc<dyn Fn(&ConnectRequest) -> LocalBoxFuture<'static, ConnectReply>>;

/// A failure of [`bind`].
#[derive(Debug, Error)]
pub enum IpcListenError {
    /// The connect service or its server port fails. A live server with the
    /// same key is such a case.
    #[error(transparent)]
    Connect(#[from] ConnectServiceError),
    /// The connect wake service or its listener fails.
    #[error(transparent)]
    Wake(#[from] WakeError),
    /// The runtime cannot register the socket of the wake listener.
    #[error("cannot register the connect wake listener with the runtime: {0}")]
    Listener(io::Error),
    /// `/dev/shm` has no room for the connect services.
    #[error(
        "the connect service of the shared memory link cannot start. Free space in /dev/shm, \
         or set ipc.enabled = false: {0}"
    )]
    FreeSpace(ReserveError),
}

/// The server ports of the connect service and of its wake service.
#[derive(Debug)]
pub struct IpcConnectListener {
    server: ConnectServer<ServerService>,
    wake: PollFd<WakeListener<ServerService>>,
}

/// Opens or creates the connect service of `key` on the node of
/// `endpoint` and takes its one server port.
///
/// # Errors
///
/// Returns an error if `/dev/shm` has less than [`IPC_SHM_HEADROOM`] free,
/// or if a service or a port fails. A live server with the same key holds
/// the server port, so a second one fails here.
pub fn bind(endpoint: &IpcEndpoint, key: &ServerKey) -> Result<IpcConnectListener, IpcListenError> {
    // iceoryx2 writes a new segment through its mapping, and a full tmpfs
    // answers that write with SIGBUS.
    ensure_free_space(IPC_SHM_HEADROOM).map_err(IpcListenError::FreeSpace)?;
    let node = endpoint.node();
    let service = connect::open_or_create(node, key)?;
    let server = connect::server(&service)?;
    let wake = WakeLimits::CONNECT.open_or_create(node, &key.connect_wake())?;
    let wake = PollFd::new(WakeListener::new(&wake)?).map_err(IpcListenError::Listener)?;
    Ok(IpcConnectListener { server, wake })
}

/// Serves connect requests until the shutdown token fires.
///
/// If the wake listener fails, the loop ends and clients stay on TCP.
#[expect(
    clippy::future_not_send,
    reason = "compio runs each shard on one thread, so its futures never move"
)]
pub async fn run(listener: IpcConnectListener, token: ShutdownToken, on_request: IpcConnectFn) {
    info!("Client listener (IPC) serving connect requests");
    let mut pending = FuturesUnordered::new();
    loop {
        let ready = futures::select! {
            () = token.wait().fuse() => {
                debug!("Client listener (IPC) shutting down");
                return;
            }
            () = pending.select_next_some() => continue,
            ready = listener.wake.read_ready().fuse() => ready,
        };
        let drained = ready.map_err(|error| error.to_string()).and_then(|()| {
            listener
                .wake
                .drain(|_| {})
                .map_err(|error| error.to_string())
        });
        if let Err(error) = drained {
            error!(%error, "Client listener (IPC) stopped, new clients stay on TCP");
            return;
        }
        loop {
            match listener.server.receive() {
                Ok(Some(request)) => pending.push(answer(request, Rc::clone(&on_request))),
                Ok(None) => break,
                Err(error) => {
                    warn!(%error, "Client listener (IPC) cannot take a connect request");
                    break;
                }
            }
        }
    }
}

#[expect(
    clippy::future_not_send,
    reason = "compio runs each shard on one thread, so its futures never move"
)]
async fn answer(request: HeldConnectRequest<ServerService>, on_request: IpcConnectFn) {
    let nonce = request.payload().nonce;
    let Ok(reply) = compio::time::timeout(IPC_CONNECT_TIMEOUT, on_request(request.payload())).await
    else {
        warn!(nonce, "connect request got no reply in time");
        return;
    };
    // A reply to a client that left is no error, so this is the only sign.
    if !request.is_connected() {
        debug!(nonce, "client left before its connect reply");
        return;
    }
    if let Err(error) = request.send_copy(reply) {
        warn!(nonce, %error, "cannot send a connect reply");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_listener::RequestHandler;
    use crate::connection_cap::ConnectionCap;
    use crate::installer::ConnectionInstaller;
    use crate::installer::conn_info::{ClientConnMeta, ClientTransportKind};
    use crate::installer::ipc::{IpcAccepted, IpcClientSetup, IpcFrame};
    use crate::transports::ipc::tests::{DOWN, Dialer, LIMIT, Prefix, STEP, frame};
    use crate::{DrainOutcome, IggyMessageBus};
    use async_channel::{Receiver, bounded};
    use futures::channel::oneshot;
    use iggy_binary_protocol::{Command, GenericHeader, HEADER_SIZE};
    use iggy_ipc::config::ClientService;
    use iggy_ipc::connect::ConnectClient;
    use iggy_ipc::handshake::{Accepted, ConnectStatus};
    use iggy_ipc::iceoryx2::identifiers::UniqueNodeId;
    use iggy_ipc::iceoryx2::port::notifier::Notifier;
    use iggy_ipc::link::LinkSetupError;
    use iggy_ipc::name::ConnectionNames;
    use iggy_ipc::wake;
    use server_common::Message;
    use server_common::fs_utils::run_blocking;
    use std::cell::Cell;
    use std::future;
    use std::io;
    use std::net::SocketAddr;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    const REPLICA_ID: u8 = 0;
    const CLIENT_ID: u128 = 0x51;
    const CONSENSUS_CLIENT_ID: u128 = 7;
    const BOOT: u64 = 9;
    const CONNECT_EVENT_ID: usize = 0;
    /// Time in which a setup that did not wait for the blocking worker of
    /// the shard would answer.
    const QUIET: Duration = Duration::from_millis(100);

    fn key() -> ServerKey {
        ServerKey::new(REPLICA_ID, BOOT)
    }

    fn peer_addr() -> SocketAddr {
        "127.0.0.1:50000".parse().unwrap()
    }

    fn setup(
        dialer_node: UniqueNodeId,
        nonce: u128,
    ) -> (IpcFrame, Receiver<Result<IpcAccepted, ConnectStatus>>) {
        let (reply, answer) = bounded(1);
        let permit = ConnectionCap::new(None)
            .try_acquire()
            .expect("an uncapped node has a slot");
        let frame = IpcFrame::ClientSetup(Box::new(IpcClientSetup {
            meta: ClientConnMeta::new(CLIENT_ID, peer_addr(), ClientTransportKind::Ipc),
            nonce,
            client_node: dialer_node,
            permit,
            reply,
        }));
        (frame, answer)
    }

    /// Holds the blocking worker of this shard until the returned sender
    /// sends, so the reserve of a setup waits for it.
    async fn hold_blocking_worker() -> mpsc::Sender<()> {
        let (started, started_rx) = oneshot::channel();
        let (release, release_rx) = mpsc::channel();
        compio::runtime::spawn(run_blocking("iggy-test-hold", move || {
            let _: Option<()> = started.send(()).ok();
            release_rx.recv_timeout(LIMIT).map_err(io::Error::other)
        }))
        .detach();
        started_rx.await.unwrap();
        release
    }

    /// One shard that is also shard 0: its bus, its endpoint and the
    /// requests that reach the bus.
    struct Server {
        bus: Rc<IggyMessageBus>,
        requests: Receiver<Message<GenericHeader>>,
        handler: RequestHandler,
        prefix: Prefix,
    }

    impl Server {
        fn new() -> Self {
            let prefix = Prefix::new();
            let bus = Rc::new(IggyMessageBus::new(0));
            let (seen, requests) = bounded(16);
            let handler: RequestHandler = Rc::new(move |_, message| {
                seen.try_send(message).unwrap();
            });
            Self {
                bus,
                requests,
                handler,
                prefix,
            }
        }

        fn start(&self) -> Rc<IpcEndpoint> {
            self.bus
                .start_ipc(&self.prefix.config, key(), DOWN)
                .unwrap()
        }

        /// The reply function of shard 0 for a node with one shard: the
        /// setup goes to the bus of this shard.
        fn serve(&self, endpoint: &IpcEndpoint) {
            let listener = bind(endpoint, &key()).unwrap();
            let bus = Rc::clone(&self.bus);
            let handler = Rc::clone(&self.handler);
            let refused_by = endpoint.node_id();
            let on_request: IpcConnectFn = Rc::new(move |request: &ConnectRequest| {
                let bus = Rc::clone(&bus);
                let handler = Rc::clone(&handler);
                let (frame, answer) = setup(request.node_id, request.nonce);
                async move {
                    bus.on_ipc_frame(frame, handler);
                    match answer.recv().await {
                        Ok(Ok(accepted)) => ConnectReply::accepted(
                            accepted.node_id,
                            Accepted {
                                shard: 0,
                                slot: accepted.slot,
                                chunk: u32::try_from(DOWN.chunk().get()).unwrap(),
                                window: DOWN.window().get(),
                                borrow: DOWN.borrow(),
                            },
                        ),
                        Ok(Err(status)) => ConnectReply::refused(refused_by, status),
                        Err(_) => ConnectReply::refused(refused_by, ConnectStatus::Failed),
                    }
                }
                .boxed_local()
            });
            let token = self.bus.token();
            self.bus
                .track_background(compio::runtime::spawn(run(listener, token, on_request)));
        }
    }

    /// The handshake ports of a client process.
    struct Caller {
        client: ConnectClient<ClientService>,
        notifier: Notifier<ClientService>,
    }

    impl Caller {
        fn new(dialer: &Dialer) -> Self {
            let service = connect::open(&dialer.node, &key()).unwrap();
            let client = connect::client(&service).unwrap();
            let wake = WakeLimits::CONNECT
                .open(&dialer.node, &key().connect_wake())
                .unwrap();
            let notifier = wake::notifier(&wake, CONNECT_EVENT_ID).unwrap();
            Self { client, notifier }
        }

        fn request(dialer: &Dialer, nonce: u128) -> ConnectRequest {
            ConnectRequest::new(
                &ConnectionNames::new(nonce),
                CONSENSUS_CLIENT_ID,
                CLIENT_ID,
                dialer.node_id(),
            )
        }

        /// Sends the request and waits up to `limit` for its reply.
        #[expect(
            clippy::future_not_send,
            reason = "the compio test runtime runs on one thread, so its futures never move"
        )]
        async fn call(&self, request: &ConnectRequest, limit: Duration) -> Option<ConnectReply> {
            let pending = self.client.send_copy(*request).unwrap();
            let _: usize = self.notifier.notify().unwrap();
            let deadline = Instant::now() + limit;
            loop {
                if let Some(reply) = pending.receive().unwrap() {
                    return Some(*reply.payload());
                }
                if Instant::now() >= deadline {
                    return None;
                }
                compio::time::sleep(STEP).await;
            }
        }
    }

    #[compio::test]
    #[serial_test::serial(connection_cap)]
    async fn given_a_connect_request_when_the_shard_accepts_should_reply_and_carry_requests() {
        let server = Server::new();
        let endpoint = server.start();
        server.serve(&endpoint);
        let dialer = Dialer::new(&server.prefix.config, 1);
        let caller = Caller::new(&dialer);

        let reply = caller
            .call(&Caller::request(&dialer, 1), LIMIT)
            .await
            .expect("a reply inside the limit");

        assert_eq!(reply.status(), Ok(ConnectStatus::Ok));
        assert_eq!(reply.node_id, endpoint.node_id());
        let accepted = reply
            .accepted_values()
            .expect("the values of an accepted reply");
        assert_eq!(server.bus.ipc_key(), Some(key().to_string()));
        let meta = server
            .bus
            .client_meta(CLIENT_ID)
            .expect("an installed client");
        assert_eq!(meta.transport, ClientTransportKind::Ipc);
        assert_eq!(meta.peer_addr, peer_addr());

        let mut client = dialer
            .join(&key().shard_wake(0), accepted.slot as usize)
            .unwrap();
        let request = frame(Command::Request, HEADER_SIZE + 10);
        client.send(&request).await;
        let inbound = compio::time::timeout(LIMIT, server.requests.recv())
            .await
            .expect("a request inside the limit")
            .unwrap();
        assert_eq!(inbound.as_slice(), request.as_slice());

        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }

    #[compio::test]
    #[serial_test::serial(connection_cap)]
    async fn given_an_installed_client_when_its_node_is_dead_should_close_the_connection() {
        let server = Server::new();
        let endpoint = server.start();
        let dialer = Dialer::new(&server.prefix.config, 2);
        let (frame, answer) = setup(dialer.node_id(), 2);
        server.bus.on_ipc_frame(frame, Rc::clone(&server.handler));
        let accepted = answer.recv().await.unwrap().unwrap();
        assert_eq!(accepted.node_id, endpoint.node_id());
        let mut client = dialer
            .join(&key().shard_wake(0), accepted.slot as usize)
            .unwrap();

        server.bus.on_ipc_frame(
            IpcFrame::NodeDead(client.node_id()),
            Rc::clone(&server.handler),
        );

        client.wait_for_close().await;
        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }

    #[compio::test]
    #[serial_test::serial(connection_cap)]
    async fn given_a_bus_without_an_endpoint_when_a_setup_arrives_should_answer_failed() {
        let server = Server::new();
        let dialer = Dialer::new(&server.prefix.config, 3);
        let (frame, answer) = setup(dialer.node_id(), 3);

        server.bus.on_ipc_frame(frame, Rc::clone(&server.handler));

        assert_eq!(answer.try_recv().unwrap(), Err(ConnectStatus::Failed));
        assert!(server.bus.client_meta(CLIENT_ID).is_none());
    }

    #[compio::test]
    #[serial_test::serial(connection_cap)]
    async fn given_a_setup_that_shard_zero_gave_up_when_it_arrives_should_keep_no_connection() {
        let server = Server::new();
        let _endpoint = server.start();
        let dialer = Dialer::new(&server.prefix.config, 4);
        let (frame, answer) = setup(dialer.node_id(), 4);
        let _: bool = answer.close();

        server.bus.on_ipc_frame(frame, Rc::clone(&server.handler));
        // The setup holds the sender of the answer until it ends.
        let deadline = Instant::now() + LIMIT;
        while answer.sender_count() > 0 {
            assert!(Instant::now() < deadline, "the setup did not end");
            compio::time::sleep(STEP).await;
        }

        assert!(server.bus.client_meta(CLIENT_ID).is_none());
        // The services of the connection are gone with it.
        assert!(matches!(
            dialer.join(&key().shard_wake(0), 0),
            Err(LinkSetupError::Stream(_))
        ));
        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }

    #[compio::test]
    #[serial_test::serial(connection_cap)]
    async fn given_a_queued_reserve_when_the_handshake_expires_should_release_the_permit() {
        let server = Server::new();
        let _endpoint = server.start();
        let dialer = Dialer::new(&server.prefix.config, 8);
        let release = hold_blocking_worker().await;
        let (frame, answer) = setup(dialer.node_id(), 8);
        let cap = ConnectionCap::new(None);
        server.bus.on_ipc_frame(frame, Rc::clone(&server.handler));
        compio::time::sleep(STEP).await;
        assert_eq!(cap.live(), 1);
        drop(answer);

        compio::time::timeout(QUIET, async {
            while cap.live() != 0 {
                compio::time::sleep(STEP).await;
            }
        })
        .await
        .expect("an abandoned setup must release its permit before the worker is free");
        release.send(()).unwrap();
        assert!(server.bus.client_meta(CLIENT_ID).is_none());
        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }

    #[compio::test]
    #[serial_test::serial(connection_cap)]
    async fn given_a_busy_blocking_worker_when_a_setup_arrives_should_answer_after_the_reserve() {
        let server = Server::new();
        let endpoint = server.start();
        let dialer = Dialer::new(&server.prefix.config, 6);
        let (frame, answer) = setup(dialer.node_id(), 6);
        let release = hold_blocking_worker().await;

        server.bus.on_ipc_frame(frame, Rc::clone(&server.handler));
        compio::time::sleep(QUIET).await;

        assert!(
            answer.is_empty(),
            "the shard answered before it reserved the pool on the blocking worker"
        );
        release.send(()).unwrap();
        let accepted = answer.recv().await.unwrap().unwrap();
        assert_eq!(accepted.node_id, endpoint.node_id());
        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }

    #[compio::test]
    #[serial_test::serial(connection_cap)]
    async fn given_a_setup_that_waits_for_its_reserve_when_its_node_dies_should_answer_failed() {
        let server = Server::new();
        let _endpoint = server.start();
        let dialer = Dialer::new(&server.prefix.config, 7);
        let (frame, answer) = setup(dialer.node_id(), 7);
        let release = hold_blocking_worker().await;
        server.bus.on_ipc_frame(frame, Rc::clone(&server.handler));

        server.bus.on_ipc_frame(
            IpcFrame::NodeDead(dialer.node_id()),
            Rc::clone(&server.handler),
        );
        release.send(()).unwrap();

        assert_eq!(answer.recv().await.unwrap(), Err(ConnectStatus::Failed));
        assert!(server.bus.client_meta(CLIENT_ID).is_none());
        // The services of the connection are gone with it.
        assert!(matches!(
            dialer.join(&key().shard_wake(0), 0),
            Err(LinkSetupError::Stream(_))
        ));
        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }

    #[compio::test]
    async fn given_a_request_without_a_reply_when_the_timeout_passes_should_drop_the_request() {
        let server = Server::new();
        let endpoint = server.start();
        let listener = bind(&endpoint, &key()).unwrap();
        let calls = Rc::new(Cell::new(0));
        let seen = Rc::clone(&calls);
        let refused_by = endpoint.node_id();
        // Never answers the first request and refuses every later one.
        let on_request: IpcConnectFn = Rc::new(move |_| {
            seen.set(seen.get() + 1);
            if seen.get() == 1 {
                future::pending().boxed_local()
            } else {
                future::ready(ConnectReply::refused(refused_by, ConnectStatus::Busy)).boxed_local()
            }
        });
        let token = server.bus.token();
        server
            .bus
            .track_background(compio::runtime::spawn(run(listener, token, on_request)));
        let dialer = Dialer::new(&server.prefix.config, 5);
        let caller = Caller::new(&dialer);

        let first = caller
            .call(
                &Caller::request(&dialer, 5),
                IPC_CONNECT_TIMEOUT + Duration::from_millis(500),
            )
            .await;
        assert!(first.is_none());

        // A client port has one request at a time, so this one passes only
        // after the listener dropped the first.
        let second = caller
            .call(&Caller::request(&dialer, 6), LIMIT)
            .await
            .expect("a reply inside the limit");
        assert_eq!(second.status(), Ok(ConnectStatus::Busy));
        assert_eq!(calls.get(), 2);
        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }

    #[compio::test]
    async fn given_a_served_key_when_a_second_listener_binds_it_should_fail() {
        let server = Server::new();
        let endpoint = server.start();
        let _listener = bind(&endpoint, &key()).unwrap();

        assert!(matches!(
            bind(&endpoint, &key()),
            Err(IpcListenError::Connect(ConnectServiceError::Server(_)))
        ));
        let _: DrainOutcome = server.bus.shutdown(LIMIT).await;
    }
}
