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

use super::*;
use crate::links::mux::ipc::tests::{
    DOWN, LIMIT, Prefix, REQUEST_DEADLINE, SESSION, SETUP, SLOT, STEP, Server, ShardWake, listen,
    round_trip, woken,
};
use crate::links::test_support::request;
use futures_util::FutureExt;
use iggy_common::IggyError;
use iggy_ipc::config::ServerService;
use iggy_ipc::connect::{ConnectServer, ConnectService, HeldConnectRequest};
use iggy_ipc::handshake::{Accepted, ConnectReply, IPC_VERSION};
use iggy_ipc::iceoryx2::prelude::{Path as IceoryxPath, PortFactory, SemanticString};
use iggy_ipc::nodes::NodeSweep;
use nix::errno::Errno;
use nix::fcntl::{Flock, FlockArg, OFlag, open};
use nix::sys::stat::Mode;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::mpsc;
use tempfile::TempDir;
use tokio::io::{duplex, split};
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep, timeout};

const CLUSTER_NAME: &str = "cluster";
const REPLICA_ID: u8 = 2;
const CLIENT_ID: u128 = 0x51;
const BOOT: u64 = 9;
const SHARD: u16 = 3;
const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const TARGET: UpgradeTarget<'static> = UpgradeTarget {
    cluster_name: CLUSTER_NAME,
    replica_id: REPLICA_ID,
    ipc_name: "",
    server_addr: SocketAddr::new(LOCAL, 8090),
    client_id: CLIENT_ID,
};
/// Time in which a handshake that must wait for its turn would show up
/// at the server if it did not wait.
const QUIET: Duration = Duration::from_millis(100);
/// Ticks of the timer that a link of a live server must outlive. Each one
/// costs a second of real time.
const TICKS: u32 = 3;
/// Bytes of the in-memory stream under a link that no test reads.
const DUPLEX_CAPACITY: usize = 64;

type Held = HeldConnectRequest<ServerService>;

fn key() -> ServerKey {
    let instance = Instance::new(TARGET.ipc_name, TARGET.server_addr.port()).unwrap();
    ServerKey::new(CLUSTER_NAME, REPLICA_ID, &instance).unwrap()
}

/// The shard that owns the connections: its node and the listener of its
/// wake service.
fn owner_shard(config: &Config) -> (Node<ServerService>, ShardWake) {
    let owner = config::node::<ServerService>(config).unwrap();
    let wake = listen(&owner, WakeLimits::SHARD, &key().shard_wake(BOOT, SHARD));
    (owner, wake)
}

/// An accepting reply that names `node` as the node of the owning shard.
fn accepted_by(node: UniqueNodeId) -> ConnectReply {
    ConnectReply::accepted(
        node,
        Accepted {
            boot: BOOT,
            shard: SHARD,
            slot: u32::try_from(SLOT).unwrap(),
            chunk: u32::try_from(DOWN.chunk().get()).unwrap(),
            window: DOWN.window().get(),
            borrow: DOWN.borrow(),
        },
    )
}

fn timer_runs() -> bool {
    lock(&WATCH)
        .timer
        .as_ref()
        .is_some_and(|timer| !timer.is_finished())
}

/// Whether the aging of systemd-tmpfiles can go below `root` now. It
/// opens each directory anew and takes an exclusive flock that does not
/// wait, before it removes anything below it.
fn tmpfiles_can_clean(root: &Path) -> bool {
    let directory = open(
        root,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .unwrap();
    match Flock::lock(directory, FlockArg::LockExclusiveNonblock) {
        Ok(_) => true,
        Err((_, Errno::EWOULDBLOCK)) => false,
        Err((_, errno)) => panic!("cannot probe {}: {errno}", root.display()),
    }
}

/// A server from the link crate alone: shard 0 with the connect service,
/// and the shard that owns the connections.
struct FakeServer {
    config: Config,
    connect_service: ConnectService<ServerService>,
    connect: ConnectServer<ServerService>,
    connect_wake: ShardWake,
    shard_zero: Node<ServerService>,
    /// `None` after `accept` gave the shard to its connection.
    owner: Option<(Node<ServerService>, ShardWake)>,
}

impl FakeServer {
    fn new(prefix: &Prefix) -> Self {
        let key = key();
        let shard_zero = config::node::<ServerService>(&prefix.server).unwrap();
        let connect_service = connect::open_or_create(&shard_zero, &key).unwrap();
        let connect = connect::server(&connect_service).unwrap();
        let connect_wake = listen(&shard_zero, WakeLimits::CONNECT, &key.connect_wake());
        Self {
            config: prefix.server.clone(),
            connect_service,
            connect,
            connect_wake,
            shard_zero,
            owner: Some(owner_shard(&prefix.server)),
        }
    }

    fn owner(&self) -> &Node<ServerService> {
        &self.owner.as_ref().expect("the shard of the connections").0
    }

    /// Waits for the wake of a handshake and takes its request.
    async fn request(&self) -> Held {
        woken(&self.connect_wake, CONNECT_EVENT_ID).await;
        self.connect
            .receive()
            .unwrap()
            .expect("a request behind the wake")
    }

    /// Creates the connection of `nonce` and reserves its pool, as the
    /// owning shard does before shard 0 replies.
    fn serve(&self, nonce: u128) -> (LinkSender<ServerService>, LinkReceiver<ServerService>) {
        let (sender, receiver, pool) =
            link::serve(self.owner(), &ConnectionNames::new(nonce), DOWN).unwrap();
        pool.reserve().unwrap();
        (sender, receiver)
    }

    fn accepted(&self) -> ConnectReply {
        accepted_by(*self.owner().id())
    }

    /// Creates the connection of `request` and replies with its values.
    fn accept(&mut self, request: &Held) -> Server {
        let owner = *self.owner().id();
        self.accept_naming(request, owner)
    }

    /// [`Self::accept`] with a reply that names `node` as the node of the
    /// owning shard. The test can then drop that node and keep the
    /// connection, as a server that crashed sends no close either.
    fn accept_naming(&mut self, request: &Held, node: UniqueNodeId) -> Server {
        let halves = self.serve(request.payload().nonce);
        request.send_copy(accepted_by(node)).unwrap();
        let (owner, wake) = self.owner.take().expect("the shard of the connections");
        Server::new(owner, wake, halves, None)
    }

    fn refuse(&self, request: &Held, status: ConnectStatus) {
        request
            .send_copy(ConnectReply::refused(*self.shard_zero.id(), status))
            .unwrap();
    }

    fn client_ports(&self) -> usize {
        self.connect_service.dynamic_config().number_of_clients()
    }

    fn connect_notifiers(&self) -> usize {
        WakeLimits::CONNECT
            .open(&self.shard_zero, &key().connect_wake())
            .unwrap()
            .dynamic_config()
            .number_of_notifiers()
    }

    fn has_client_wake(&self, nonce: u128) -> bool {
        let wake = WakeLimits::CLIENT.open(&self.shard_zero, &ConnectionNames::new(nonce).wake());
        !matches!(wake, Err(WakeError::Open(EventOpenError::DoesNotExist)))
    }
}

/// Runs `test` with the node of a client process and a server, under a
/// prefix of its own. The timer of the server nodes runs on a thread of
/// its own, so a test of the timer waits in real time.
fn run<Test: Future<Output = ()>>(test: impl FnOnce(Arc<ProcessNode>, FakeServer) -> Test) {
    // A handshake binds its listener inside the call under test, so the
    // turn covers the whole test and not only its setup.
    let _turn = SETUP.lock().unwrap_or_else(PoisonError::into_inner);
    // Declared before the runtime, so it drops after it: the drop of the
    // runtime ends the tasks of a link, and their ports go before the files.
    let prefix = Prefix::new("sdkhs");
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let process = Arc::new(ProcessNode::new(prefix.client.clone()).unwrap());
        let server = FakeServer::new(&prefix);
        test(process, server).await;
    });
}

/// One upgrade on the node of `process`. A handshake that loses its
/// deadline or its turn fails the test here.
async fn dial_to(
    process: Arc<ProcessNode>,
    target: &'static UpgradeTarget<'static>,
) -> Result<MuxLink, Reason> {
    timeout(
        LIMIT,
        upgrade_with(target, process.config.clone(), move |_| Ok(process)),
    )
    .await
    .expect("an end of the handshake inside the limit")
}

async fn dial(process: &Arc<ProcessNode>) -> Result<MuxLink, Reason> {
    dial_to(Arc::clone(process), &TARGET).await
}

#[test]
fn given_an_accepting_server_when_upgrading_should_carry_a_request_and_its_reply() {
    run(|process, mut server| async move {
        let serve = async {
            let request = server.request().await;
            server.accept(&request)
        };
        let (link, mut connection) = tokio::join!(dial(&process), serve);
        let link = link.expect("a link over shared memory");

        let body = round_trip(&link, &mut connection, 1).await;

        assert_eq!(body, &1u64.to_le_bytes()[..]);
        assert_eq!(server.client_ports(), 0);
        assert_eq!(server.connect_notifiers(), 0);
    });
}

#[test]
fn given_no_connect_service_of_the_key_when_upgrading_should_stay_on_tcp() {
    const OTHER_REPLICA: UpgradeTarget<'static> = UpgradeTarget {
        replica_id: REPLICA_ID + 1,
        ..TARGET
    };
    // The port is the one of the server, and the name replaces it.
    const OTHER_NAME: UpgradeTarget<'static> = UpgradeTarget {
        ipc_name: "blue",
        ..TARGET
    };

    run(|process, _server| async move {
        for target in [&OTHER_REPLICA, &OTHER_NAME] {
            let failure = dial_to(Arc::clone(&process), target).await.err();

            assert!(
                matches!(failure, Some(Reason::NotOnThisHost(_))),
                "{failure:?}"
            );
        }
    });
}

#[test]
fn given_no_server_of_the_key_on_this_host_when_upgrading_should_stay_on_tcp_with_no_node() {
    let _turn = SETUP.lock().unwrap_or_else(PoisonError::into_inner);
    let prefix = Prefix::new("sdkhs");
    // Holds a node that the upgrade creates, as `PROCESS` does, so the
    // sweep below still finds it.
    let kept = Arc::new(StdMutex::new(None));
    let keep = Arc::clone(&kept);
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();

    let failure = runtime
        .block_on(upgrade_with(
            &TARGET,
            prefix.client.clone(),
            move |config| {
                let process = Arc::new(ProcessNode::new(config)?);
                *lock(&keep) = Some(Arc::clone(&process));
                Ok(process)
            },
        ))
        .err();

    assert!(
        matches!(&failure, Some(Reason::NotOnThisHost(named)) if *named == key()),
        "{failure:?}"
    );
    let message = failure.map(|reason| reason.to_string()).unwrap_or_default();
    assert!(message.contains(&key().to_string()), "{message}");
    assert_eq!(
        sweep_dead_nodes::<ClientService>(&prefix.client).unwrap(),
        NodeSweep::default()
    );
}

#[test]
fn given_a_server_that_leaves_before_the_open_when_upgrading_should_stay_on_tcp() {
    run(|process, server| async move {
        let (found, server_found) = oneshot::channel();
        let (left, server_left) = mpsc::channel();
        // `process` runs after `connect::exists` found the service and
        // before `run` opens it.
        let upgrade = upgrade_with(&TARGET, process.config.clone(), move |_| {
            let _ = found.send(());
            let _ = server_left.recv();
            Ok(process)
        });
        let leave = async {
            let _ = server_found.await;
            drop(server);
            let _ = left.send(());
        };

        let (outcome, ()) = tokio::join!(upgrade, leave);

        let failure = outcome.err();
        assert!(
            matches!(&failure, Some(Reason::NotOnThisHost(named)) if *named == key()),
            "{failure:?}"
        );
    });
}

#[tokio::test]
async fn given_a_name_that_makes_no_server_key_when_upgrading_should_stay_on_tcp_with_no_node() {
    const BAD_NAME: UpgradeTarget<'static> = UpgradeTarget {
        ipc_name: "a/b",
        ..TARGET
    };
    const NO_CLUSTER: UpgradeTarget<'static> = UpgradeTarget {
        cluster_name: "",
        ..TARGET
    };

    let bad_name = upgrade_with(&BAD_NAME, config::config(), |_| {
        unreachable!("a bad name needs no node")
    })
    .await
    .err();
    let no_cluster = upgrade_with(&NO_CLUSTER, config::config(), |_| {
        unreachable!("a bad name needs no node")
    })
    .await
    .err();

    assert!(
        matches!(
            bad_name,
            Some(Reason::Name(NameError::InvalidInstanceName(_)))
        ),
        "{bad_name:?}"
    );
    assert!(
        matches!(no_cluster, Some(Reason::Name(NameError::EmptyClusterName))),
        "{no_cluster:?}"
    );
}

#[test]
fn given_a_refusal_when_upgrading_should_map_each_status_to_its_class() {
    run(|process, server| async move {
        for (status, retry) in [
            (ConnectStatus::WrongServer, false),
            (ConnectStatus::VersionMismatch, false),
            (ConnectStatus::Busy, true),
            (ConnectStatus::Failed, false),
        ] {
            let refuse = async {
                let request = server.request().await;
                server.refuse(&request, status);
            };

            let (outcome, ()) = tokio::join!(dial(&process), refuse);

            let reason = outcome.expect_err("no link after a refusal");
            assert!(
                matches!(reason, Reason::Refused(refused) if refused == status),
                "{reason:?}"
            );
            assert_eq!(reason.is_transient(), retry, "{reason:?}");
            assert_eq!(server.client_ports(), 0);
        }
    });
}

#[test]
fn given_a_handshake_when_its_request_arrives_should_carry_what_the_server_checks() {
    run(|process, server| async move {
        let take = async {
            let request = server.request().await;
            server.refuse(&request, ConnectStatus::Busy);
            *request.payload()
        };

        let (_, request) = tokio::join!(dial(&process), take);

        assert_eq!(request.ipc_version, IPC_VERSION);
        assert_eq!(request.cluster_name(), Some(CLUSTER_NAME));
        assert_eq!(request.replica_id, REPLICA_ID);
        assert_eq!(request.client_id, CLIENT_ID);
        assert_eq!(request.node_id, *lock(&process.node).id());
    });
}

#[test]
fn given_a_reply_after_the_deadline_when_upgrading_again_should_get_a_link() {
    run(|process, mut server| async move {
        let started = Instant::now();
        let hold = async {
            let request = server.request().await;
            // The owning shard was in time, and the reply of shard 0 is not.
            let halves = server.serve(request.payload().nonce);
            (request, halves)
        };

        let (outcome, (late, _late_connection)) = tokio::join!(dial(&process), hold);

        let failure = outcome.err();
        assert!(
            matches!(
                failure,
                Some(Reason::NoAnswer(waited)) if waited >= IPC_CONNECT_TIMEOUT
            ),
            "{failure:?}"
        );
        assert!(started.elapsed() < IPC_CONNECT_TIMEOUT + LIMIT);

        // The server still holds the connection of the first attempt.
        late.send_copy(server.accepted()).unwrap();
        let serve = async {
            let request = server.request().await;
            assert_ne!(request.payload().nonce, late.payload().nonce);
            server.accept(&request)
        };
        let (link, mut connection) = tokio::join!(dial(&process), serve);
        let link = link.expect("a link on the second attempt");

        assert_eq!(
            round_trip(&link, &mut connection, 1).await,
            &1u64.to_le_bytes()[..]
        );
    });
}

#[test]
fn given_a_dropped_handshake_when_its_request_waits_should_remove_what_the_client_created() {
    run(|process, mut server| async move {
        let mut handshake = Box::pin(dial(&process));
        let request = tokio::select! {
            outcome = &mut handshake => panic!("ended with no reply: {:?}", outcome.err()),
            request = server.request() => request,
        };
        let nonce = request.payload().nonce;

        drop(handshake);

        // Well before the handshake deadline: a handshake that only ran
        // into its deadline does not pass.
        let deadline = Instant::now() + IPC_CONNECT_TIMEOUT / 2;
        while server.client_ports() > 0
            || server.connect_notifiers() > 0
            || server.has_client_wake(nonce)
        {
            assert!(Instant::now() < deadline, "the handshake left an object");
            sleep(STEP).await;
        }

        drop(request);
        let serve = async {
            let request = server.request().await;
            server.accept(&request)
        };
        let (link, _connection) = tokio::join!(dial(&process), serve);
        link.expect("a link after the dropped handshake");
    });
}

#[test]
fn given_two_handshakes_for_one_key_when_the_first_waits_should_hold_the_second_back() {
    run(|process, server| async move {
        let both = async { tokio::join!(dial(&process), dial(&process)) };
        tokio::pin!(both);
        let first = tokio::select! {
            _ = &mut both => panic!("both handshakes ended with no reply"),
            request = server.request() => request,
        };

        let beside = timeout(QUIET, async {
            tokio::select! {
                _ = &mut both => panic!("both handshakes ended with no reply"),
                request = server.request() => request,
            }
        })
        .await;

        assert!(beside.is_err(), "the second request came beside the first");
        assert_eq!(server.client_ports(), 1);

        server.refuse(&first, ConnectStatus::Busy);
        let second = tokio::select! {
            _ = &mut both => panic!("the second handshake ended with no reply"),
            request = server.request() => request,
        };
        assert_ne!(second.payload().nonce, first.payload().nonce);
        server.refuse(&second, ConnectStatus::Busy);
        let (one, other) = both.await;
        for outcome in [one, other] {
            let failure = outcome.err();
            assert!(
                matches!(failure, Some(Reason::Refused(ConnectStatus::Busy))),
                "{failure:?}"
            );
        }
    });
}

#[tokio::test]
async fn given_turns_on_one_key_when_the_last_ends_or_leaves_the_queue_should_remove_the_key() {
    // A key of its own, because the other tests dial the key of `TARGET`.
    let instance = Instance::new("turns", TARGET.server_addr.port()).unwrap();
    let key = ServerKey::new(CLUSTER_NAME, REPLICA_ID, &instance).unwrap();
    let listed = || lock(&TURNS).contains_key(&key.to_string());

    drop(Turn::take(&key).await);
    assert!(!listed(), "the key stayed after its only turn ended");

    let holder = Turn::take(&key).await;
    let mut waiter = Box::pin(Turn::take(&key));
    assert!(
        (&mut waiter).now_or_never().is_none(),
        "a second handshake took a turn that the first held"
    );
    drop(holder);
    assert!(listed(), "the key went while a handshake waited for it");
    drop(waiter);
    assert!(
        !listed(),
        "the key stayed after the last waiter left the queue"
    );
}

#[test]
fn given_a_setup_error_when_classified_should_retry_only_what_a_later_attempt_can_pass() {
    let no_space = || ReserveError::NoSpace { free: 0, needed: 1 };
    let retry = [
        Reason::NoAnswer(IPC_CONNECT_TIMEOUT),
        Reason::Connect(ConnectServiceError::Open(
            RequestResponseOpenError::HangsInCreation,
        )),
        Reason::Connect(ConnectServiceError::Open(
            RequestResponseOpenError::IsMarkedForDestruction,
        )),
        Reason::Connect(ConnectServiceError::Open(
            RequestResponseOpenError::ExceedsMaxNumberOfNodes,
        )),
        Reason::Connect(ConnectServiceError::Client(
            ClientCreateError::ExceedsMaxSupportedClients,
        )),
        Reason::Connect(ConnectServiceError::Details(ServiceDetailsError::Interrupt)),
        Reason::Wake(WakeError::Open(EventOpenError::DoesNotExist)),
        Reason::Wake(WakeError::Open(EventOpenError::HangsInCreation)),
        Reason::Wake(WakeError::Create(EventCreateError::AlreadyExists)),
        Reason::Wake(WakeError::Notifier(
            NotifierCreateError::ExceedsMaxSupportedNotifiers,
        )),
        Reason::FreeSpace(no_space()),
        Reason::Join(LinkSetupError::ServerLeft),
        Reason::Join(LinkSetupError::Reserve(no_space())),
        Reason::Join(LinkSetupError::Wake(WakeError::Open(
            EventOpenError::DoesNotExist,
        ))),
        Reason::Join(LinkSetupError::Stream(StreamError::Open(
            PublishSubscribeOpenError::DoesNotExist,
        ))),
        Reason::Join(LinkSetupError::Stream(StreamError::Publisher(
            PublisherCreateError::ExceedsMaxSupportedPublishers,
        ))),
        Reason::Join(LinkSetupError::Stream(StreamError::Subscriber(
            SubscriberCreateError::ExceedsMaxSupportedSubscribers,
        ))),
    ];
    let stay = [
        Reason::NotOnThisHost(key()),
        Reason::Name(NameError::EmptyClusterName),
        Reason::Connect(ConnectServiceError::Open(
            RequestResponseOpenError::DoesNotExist,
        )),
        Reason::Connect(ConnectServiceError::Open(
            RequestResponseOpenError::VersionMismatch,
        )),
        Reason::Connect(ConnectServiceError::Open(
            RequestResponseOpenError::InsufficientPermissions,
        )),
        Reason::Connect(ConnectServiceError::Open(
            RequestResponseOpenError::DoesNotSupportRequestedAmountOfClients,
        )),
        Reason::Connect(ConnectServiceError::Client(
            ClientCreateError::UnableToCreateDataSegment,
        )),
        Reason::Connect(ConnectServiceError::Details(
            ServiceDetailsError::InsufficientPermissions,
        )),
        Reason::Wake(WakeError::Open(EventOpenError::VersionMismatch)),
        Reason::Wake(WakeError::Create(EventCreateError::InsufficientPermissions)),
        Reason::Wake(WakeError::Listener(
            ListenerCreateError::ResourceCreationFailed,
        )),
        Reason::FreeSpace(ReserveError::SegmentNotFound(1)),
        Reason::Join(LinkSetupError::Stream(StreamError::Open(
            PublishSubscribeOpenError::IncompatibleTypes,
        ))),
        Reason::Join(LinkSetupError::Limits(LimitsError::ZeroChunk)),
        Reason::UnknownStatus(200),
        Reason::Limits(LimitsError::ZeroChunk),
    ];

    for reason in retry {
        assert!(reason.is_transient(), "{reason:?}");
    }
    for reason in stay {
        assert!(!reason.is_transient(), "{reason:?}");
    }
}

#[test]
fn given_a_link_when_its_server_node_is_gone_should_close_it_and_fail_its_requests() {
    run(|process, mut server| async move {
        let named = config::node::<ServerService>(&server.config).unwrap();
        let serve = async {
            let request = server.request().await;
            server.accept_naming(&request, *named.id())
        };
        let (link, mut connection) = tokio::join!(dial(&process), serve);
        let link = link.expect("a link over shared memory");
        round_trip(&link, &mut connection, 1).await;

        let gone = Instant::now();
        let mut sent = false;
        let in_flight = link.send(
            request(2, SESSION),
            gone + REQUEST_DEADLINE,
            &mut sent,
            None,
        );
        let (answer, ()) = tokio::join!(in_flight, async { drop(named) });

        assert!(sent, "the request never left");
        assert!(matches!(answer, Err(IggyError::Disconnected)), "{answer:?}");
        assert!(gone.elapsed() <= LIMIT, "closed after {:?}", gone.elapsed());
        timeout(LIMIT, link.closed()).await.expect("a closed link");
        // Still open: the timer closed the link, not the server.
        drop(connection);
    });
}

#[test]
fn given_a_timer_started_on_a_runtime_that_stopped_when_a_server_node_dies_should_close_its_link() {
    run(|process, mut server| async move {
        let (started, on_start) = oneshot::channel();
        let (stop, on_stop) = oneshot::channel::<()>();
        let shard_zero = *server.shard_zero.id();
        let config = process.config.clone();
        // The first watched link lives on a runtime that stops before the
        // server node of the second link dies.
        let first = thread::spawn(move || {
            let runtime = Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let (stream, _peer) = duplex(DUPLEX_CAPACITY);
                let (reader, writer) = split(stream);
                let link = MuxLink::tcp(reader, writer, TARGET.server_addr);
                watch(shard_zero, config, link.close_handle()).unwrap();
                started.send(()).unwrap();
                let _ = on_stop.await;
            });
        });
        on_start.await.unwrap();
        let named = config::node::<ServerService>(&server.config).unwrap();
        let serve = async {
            let request = server.request().await;
            server.accept_naming(&request, *named.id())
        };
        let (link, _connection) = tokio::join!(dial(&process), serve);
        let link = link.expect("a link over shared memory");

        stop.send(()).unwrap();
        spawn_blocking(move || first.join()).await.unwrap().unwrap();
        drop(named);

        timeout(LIMIT, link.closed())
            .await
            .expect("the timer closed the link of the dead node");
    });
}

#[test]
fn given_a_live_server_node_when_ticks_pass_should_keep_the_link() {
    run(|process, mut server| async move {
        let serve = async {
            let request = server.request().await;
            server.accept(&request)
        };
        let (link, mut connection) = tokio::join!(dial(&process), serve);
        let link = link.expect("a link over shared memory");

        let ticks = SERVER_WATCH_INTERVAL * TICKS + SERVER_WATCH_INTERVAL / 2;
        let closed = timeout(ticks, link.closed()).await;

        assert!(closed.is_err(), "the link of a live server closed");
        assert!(timer_runs(), "no timer read the server node");
        assert_eq!(
            round_trip(&link, &mut connection, 1).await,
            &1u64.to_le_bytes()[..]
        );
    });
}

#[test]
fn given_a_read_that_cannot_tell_when_ticks_pass_should_keep_the_link_and_log_once() {
    run(|process, mut server| async move {
        let serve = async {
            let request = server.request().await;
            server.accept(&request)
        };
        let (link, _connection) = tokio::join!(dial(&process), serve);
        let link = link.expect("a link over shared memory");
        let node = *server.shard_zero.id();
        let mut watch = Watch::new();
        watch.add(node, process.config.clone(), link.close_handle());

        for liveness in [
            Liveness::Unclear(Unclear::List(NodeListFailure::Interrupt)),
            Liveness::Unclear(Unclear::List(NodeListFailure::InternalError)),
            Liveness::from(NodeState::Inaccessible(node)),
            Liveness::from(NodeState::Undefined(node)),
        ] {
            for tick in 0..TICKS {
                let Tick { dead, unclear } = watch.apply(&[(node, liveness)]);
                assert!(dead.is_empty(), "{liveness:?} closed the link");
                assert_eq!(
                    unclear.len(),
                    usize::from(tick == 0),
                    "{liveness:?} in tick {tick}"
                );
            }
        }

        assert!(link.closed().now_or_never().is_none(), "the link closed");
        assert_eq!(
            watch.nodes_to_read(),
            Some(vec![(process.config.clone(), vec![node])])
        );
    });
}

#[test]
fn given_no_link_left_when_a_tick_comes_should_end_the_timer_until_a_new_link() {
    run(|process, mut server| async move {
        let serve = async {
            let request = server.request().await;
            server.accept(&request)
        };
        let (link, connection) = tokio::join!(dial(&process), serve);
        let link = link.expect("a link over shared memory");
        assert!(timer_runs(), "no timer for the link");

        drop(link);
        let deadline = Instant::now() + LIMIT;
        while timer_runs() {
            assert!(Instant::now() < deadline, "the timer runs with no link");
            sleep(STEP).await;
        }

        // The next connection needs the shard wake service anew.
        drop(connection);
        server.owner = Some(owner_shard(&server.config));
        let serve = async {
            let request = server.request().await;
            server.accept(&request)
        };
        let (link, _connection) = tokio::join!(dial(&process), serve);
        link.expect("a second link over shared memory");
        assert!(timer_runs(), "no timer for the second link");
    });
}

#[test]
fn given_a_process_node_when_tmpfiles_probes_its_root_should_skip_it_until_the_drop() {
    let _turn = SETUP.lock().unwrap_or_else(PoisonError::into_inner);
    let prefix = Prefix::new("sdkroot");
    // The node creates the root, so a lock taken before the node fails.
    let parent = TempDir::new().unwrap();
    let root = parent.path().join("root");
    let mut config = prefix.client.clone();
    let root_path = IceoryxPath::new(format!("{}/", root.display()).as_bytes()).unwrap();
    config.global.set_root_path(&root_path);

    let process = ProcessNode::new(config).unwrap();

    assert!(!tmpfiles_can_clean(&root));
    drop(process);
    assert!(tmpfiles_can_clean(&root));
}
