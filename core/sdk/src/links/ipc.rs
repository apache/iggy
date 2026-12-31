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

//! The handshake that gives a slot a link over shared memory to a server
//! on its host.
//!
//! The slot holds a TCP link with a bound session first. The handshake asks
//! the server of that link for a connection and joins it. Every iceoryx2
//! call of it runs on one thread of the blocking pool, except the bind of
//! the wake listener, which runs on a short thread of its own. Its ports
//! on the connect service are created and dropped there, also if the
//! caller goes away.
//!
//! A server that stops without a close sends nothing over shared memory.
//! So one timer for the process reads the state of the server node of each
//! link, and closes the links of a node that is dead or absent.

use crate::links::dial::UpgradeTarget;
use crate::links::mux::MuxLink;
use crate::links::mux::ipc::CloseHandle;
use iggy_ipc::config::{self, ClientService};
use iggy_ipc::connect::{self, ConnectServiceError};
use iggy_ipc::handshake::{ConnectRequest, ConnectStatus};
use iggy_ipc::iceoryx2::identifiers::UniqueNodeId;
use iggy_ipc::iceoryx2::node::{Node, NodeCreationFailure, NodeListFailure, NodeState};
use iggy_ipc::iceoryx2::port::ReceiveError;
use iggy_ipc::iceoryx2::port::client::RequestSendError;
use iggy_ipc::iceoryx2::port::listener::ListenerCreateError;
use iggy_ipc::iceoryx2::port::notifier::{NotifierCreateError, NotifierNotifyError};
use iggy_ipc::iceoryx2::port::publisher::PublisherCreateError;
use iggy_ipc::iceoryx2::port::subscriber::SubscriberCreateError;
use iggy_ipc::iceoryx2::prelude::{CallbackProgression, Config};
use iggy_ipc::iceoryx2::service::ServiceDetailsError;
use iggy_ipc::iceoryx2::service::builder::event::{EventCreateError, EventOpenError};
use iggy_ipc::iceoryx2::service::builder::publish_subscribe::PublishSubscribeOpenError;
use iggy_ipc::iceoryx2::service::builder::request_response::RequestResponseOpenError;
use iggy_ipc::iceoryx2::service::port_factory::client::ClientCreateError;
use iggy_ipc::link::{self, IPC_CONNECT_TIMEOUT, LinkReceiver, LinkSender, LinkSetupError};
use iggy_ipc::name::{ConnectionNames, NameError, ServerKey};
use iggy_ipc::nodes::sweep_dead_nodes;
use iggy_ipc::reserve::{IPC_SHM_HEADROOM, ReserveError, ensure_free_space};
use iggy_ipc::root::RootLock;
use iggy_ipc::stream::{LimitsError, StreamError, StreamLimits};
use iggy_ipc::wake::{self, WakeError, WakeLimits, WakeListener};
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::task::{JoinError, spawn_blocking};
use tracing::{debug, warn};

/// Time between two looks for the reply of the server.
const REPLY_POLL_INTERVAL: Duration = Duration::from_millis(1);

/// The one event id of the wake service of the connect service.
const CONNECT_EVENT_ID: usize = 0;

/// Time between two reads of the state of the server nodes. A server that
/// stops without a close loses its links in about this time.
const SERVER_WATCH_INTERVAL: Duration = Duration::from_secs(1);

/// The name of the thread of the timer, under the 15 bytes that Linux keeps.
const WATCH_THREAD_NAME: &str = "iggy-ipc-watch";

/// The node of this process. It is created at the first upgrade that finds
/// the connect service of its server, and never dropped, so it outlives
/// every link. A process on a host without such a server has no node. A
/// failed creation is not kept, and the next upgrade tries again.
static PROCESS: StdMutex<Option<Arc<ProcessNode>>> = StdMutex::new(None);

/// One lock for each server key that a handshake of this process holds or
/// waits for, see [`Turn`]. The server admits a fixed count of client
/// ports on its connect service, and the lock keeps a process with many
/// clients at one port for each server.
static TURNS: StdMutex<BTreeMap<String, Arc<Mutex<()>>>> = StdMutex::new(BTreeMap::new());

/// The server node of each link of this process, for the timer.
static WATCH: StdMutex<Watch> = StdMutex::new(Watch::new());

/// Why an upgrade gave no link. Its text is for the log line of the slot.
#[derive(Debug)]
pub enum Reason {
    /// No connect service has the key that the server sent: the server runs
    /// on another host, or it stopped after it sent the key.
    NotOnThisHost(ServerKey),
    Name(NameError),
    Node(NodeCreationFailure),
    Connect(ConnectServiceError),
    /// The wake service of the connect service, or the one of the client.
    Wake(WakeError),
    FreeSpace(ReserveError),
    Request(RequestSendError),
    Notify(NotifierNotifyError),
    Reply(ReceiveError),
    /// No reply came in the given time. The caller gave up, or the time
    /// reached the handshake deadline.
    NoAnswer(Duration),
    Refused(ConnectStatus),
    UnknownStatus(u8),
    /// The connect reply carries limits that [`StreamLimits::new`] refuses.
    Limits(LimitsError),
    Join(LinkSetupError),
    Task(JoinError),
    Start(io::Error),
    /// The thread of the timer that watches the server nodes does not start.
    Watch(io::Error),
}

impl Reason {
    /// Whether a later attempt on the same TCP link can pass. An error that
    /// this function does not name ends the attempts, so a new error of
    /// iceoryx2 never becomes an endless retry.
    pub(crate) const fn is_transient(&self) -> bool {
        match self {
            Self::NoAnswer(_) => true,
            Self::NotOnThisHost(_)
            | Self::Name(_)
            | Self::Node(_)
            | Self::Request(_)
            | Self::Notify(_)
            | Self::Reply(_)
            | Self::UnknownStatus(_)
            | Self::Limits(_)
            | Self::Task(_)
            | Self::Start(_)
            | Self::Watch(_) => false,
            // The server answers `Failed` only for a fault that needs an
            // operator, so an attempt every retry interval adds only load.
            Self::Refused(status) => match status {
                ConnectStatus::Busy => true,
                ConnectStatus::Ok
                | ConnectStatus::WrongServer
                | ConnectStatus::VersionMismatch
                | ConnectStatus::Failed => false,
            },
            Self::Connect(error) => connect_is_transient(error),
            Self::Wake(error) => wake_is_transient(error),
            Self::FreeSpace(error) => error.is_transient(),
            Self::Join(error) => match error {
                LinkSetupError::Stream(error) => stream_is_transient(error),
                LinkSetupError::Wake(error) => wake_is_transient(error),
                LinkSetupError::Reserve(error) => error.is_transient(),
                // The server removes a connection that the client joins
                // after the handshake deadline, and both show that.
                LinkSetupError::Attach(_) | LinkSetupError::ServerLeft => true,
                LinkSetupError::Limits(_) => false,
            },
        }
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotOnThisHost(key) => write!(
                f,
                "no server with a shared memory link on this host has the key {key}"
            ),
            Self::Name(error) => error.fmt(f),
            Self::Node(error) => write!(f, "cannot create the node of this process: {error}"),
            Self::Connect(error) => error.fmt(f),
            Self::Wake(error) => error.fmt(f),
            Self::FreeSpace(error) => error.fmt(f),
            Self::Request(error) => write!(f, "cannot send the connect request: {error}"),
            Self::Notify(error) => write!(f, "cannot wake the server: {error}"),
            Self::Reply(error) => write!(f, "cannot read the connect reply: {error}"),
            Self::NoAnswer(waited) => write!(f, "no connect reply after {waited:?}"),
            Self::Refused(status) => write!(f, "the server refused the connection: {status:?}"),
            Self::UnknownStatus(status) => {
                write!(f, "the connect reply has the unknown status {status}")
            }
            Self::Limits(error) => write!(f, "the connect reply has invalid limits: {error}"),
            Self::Join(error) => error.fmt(f),
            Self::Task(error) => write!(f, "the handshake task failed: {error}"),
            Self::Start(error) => write!(f, "cannot start the link: {error}"),
            Self::Watch(error) => {
                write!(
                    f,
                    "cannot start the timer that watches the server nodes: {error}"
                )
            }
        }
    }
}

/// Moves a slot to a link over shared memory. The slot must hold a TCP
/// link to the server of `target` with a bound session. This call sends
/// no request of the session, so the caller binds the session on the new
/// link.
///
/// The wake listener of the link binds on a thread with a umask of its
/// own, see [`WakeListener::new_isolated`], so the umask of the process
/// never changes. If the kernel refuses that thread its own umask, the
/// slot stays on TCP.
///
/// If the caller drops the future, the handshake stops at its next look
/// for the reply and removes what it created.
///
/// The timer closes the link when the server node is dead or absent.
pub async fn upgrade(target: &UpgradeTarget<'_>) -> Result<MuxLink, Reason> {
    upgrade_with(target, config::config(), ProcessNode::shared).await
}

/// `process` gets `config` and runs on the blocking pool, because it can
/// create the node. It runs only if the connect service of the key exists
/// under `config`.
async fn upgrade_with(
    target: &UpgradeTarget<'_>,
    config: Config,
    process: impl FnOnce(Config) -> Result<Arc<ProcessNode>, NodeCreationFailure> + Send + 'static,
) -> Result<MuxLink, Reason> {
    let key = target.key.parse().map_err(Reason::Name)?;
    let handshake = Handshake {
        client_id: target.client_id,
        connection_id: target.connection_id,
        abandoned: Arc::new(AtomicBool::new(false)),
        key,
    };
    let turn = Turn::take(&handshake.key).await;
    let _abandon = Abandon(Arc::clone(&handshake.abandoned));
    let (joined, config) = spawn_blocking(move || -> Result<(Joined, Config), Reason> {
        // The ports of the handshake are gone when `run` returns, and
        // only then can the next handshake of this key start.
        let _turn = turn;
        // The files of the node outlive the process, and only a server on
        // this host removes them. So a host without the server gets none.
        if !connect::exists::<ClientService>(&config, &handshake.key).map_err(Reason::Connect)? {
            return Err(Reason::NotOnThisHost(handshake.key));
        }
        // The pool size comes with the reply, and the join tests the space
        // for it. This test covers the node, the ports and the services
        // until then. It comes before the first of them, because iceoryx2
        // writes a new segment through its mapping, and a full tmpfs answers
        // that write with SIGBUS.
        ensure_free_space(IPC_SHM_HEADROOM).map_err(Reason::FreeSpace)?;
        let process = process(config).map_err(Reason::Node)?;
        let joined = handshake.run(&process)?;
        Ok((joined, process.config.clone()))
    })
    .await
    .map_err(Reason::Task)??;
    // No await between the join and this call: the tasks of the link own
    // the halves from here, and their drop is the close signal.
    let link = MuxLink::ipc(
        joined.sender,
        joined.receiver,
        joined.listener,
        joined.down,
        target.server_addr,
    )
    .map_err(Reason::Start)?;
    // Without the timer, an idle link never learns that its server died.
    watch(joined.server_node, config, link.close_handle()).map_err(Reason::Watch)?;
    Ok(link)
}

/// The turn of one handshake on its server key.
struct Turn {
    _guard: OwnedMutexGuard<()>,
    /// After the guard, so that its drop sees the guard gone.
    _claim: Claim,
}

impl Turn {
    async fn take(key: &ServerKey) -> Self {
        let claim = Claim(key.to_string());
        let turn = Arc::clone(lock(&TURNS).entry(claim.0.clone()).or_default());
        Self {
            _guard: turn.lock_owned().await,
            _claim: claim,
        }
    }
}

/// A handshake that holds or waits for the turn on a key. The drop of the
/// last one removes the key from [`TURNS`], also if its caller left while
/// it waited.
struct Claim(String);

impl Drop for Claim {
    fn drop(&mut self) {
        let mut turns = lock(&TURNS);
        // The map holds one reference, and each holder or waiter one more.
        if turns
            .get(&self.0)
            .is_some_and(|turn| Arc::strong_count(turn) == 1)
        {
            let _: Option<Arc<Mutex<()>>> = turns.remove(&self.0);
        }
    }
}

/// No static of this module holds an invariant across a panic, so a
/// poisoned lock is still valid.
fn lock<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Tells the blocking part of a handshake that its caller went away.
struct Abandon(Arc<AtomicBool>);

impl Drop for Abandon {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// The iceoryx2 node of a process and the configuration that made it.
struct ProcessNode {
    config: Config,
    /// A node is `Send` and not `Sync`.
    node: StdMutex<Node<ClientService>>,
    /// Last, so it ends after the node.
    _root_lock: Option<RootLock>,
}

impl ProcessNode {
    fn new(config: Config) -> Result<Self, NodeCreationFailure> {
        let node = StdMutex::new(config::node(&config)?);
        let root_lock = RootLock::new(&config)
            .inspect_err(|error| warn!("{error}"))
            .ok();
        Ok(Self {
            config,
            node,
            _root_lock: root_lock,
        })
    }

    /// The node in [`PROCESS`]. `config` makes it only if there is none yet.
    fn shared(config: Config) -> Result<Arc<Self>, NodeCreationFailure> {
        let mut shared = lock(&PROCESS);
        if let Some(process) = shared.as_ref() {
            return Ok(Arc::clone(process));
        }
        let process = Arc::new(Self::new(config)?);
        *shared = Some(Arc::clone(&process));
        drop(shared);
        Ok(process)
    }
}

/// The halves of a joined connection, before a runtime owns them.
struct Joined {
    sender: LinkSender<ClientService>,
    receiver: LinkReceiver<ClientService>,
    listener: WakeListener<ClientService>,
    down: StreamLimits,
    /// The node of the shard that owns the connection.
    server_node: UniqueNodeId,
}

struct Handshake {
    key: ServerKey,
    client_id: u128,
    connection_id: u128,
    abandoned: Arc<AtomicBool>,
}

impl Handshake {
    /// Every object that this call creates and does not return is dropped
    /// before it returns.
    fn run(&self, process: &ProcessNode) -> Result<Joined, Reason> {
        if self.is_abandoned() {
            return Err(Reason::NoAnswer(Duration::ZERO));
        }
        // A new value for each attempt: the server can still hold the
        // services of an attempt that this side gave up.
        let names = ConnectionNames::new(rand::random());

        // The wait for the reply must not hold the node, so each use of
        // it ends with its statement or its block.
        let (client, notifier, listener, request) = {
            let node = lock(&process.node);
            // The server can stop between the test in `upgrade_with` and
            // this open.
            let service = connect::open(&node, &self.key).map_err(|error| match error {
                ConnectServiceError::Open(RequestResponseOpenError::DoesNotExist) => {
                    Reason::NotOnThisHost(self.key.clone())
                }
                other @ (ConnectServiceError::Name(_)
                | ConnectServiceError::OpenOrCreate(_)
                | ConnectServiceError::Open(_)
                | ConnectServiceError::Server(_)
                | ConnectServiceError::Client(_)
                | ConnectServiceError::Details(_)) => Reason::Connect(other),
            })?;
            let client = connect::client(&service).map_err(Reason::Connect)?;
            let connect_wake = WakeLimits::CONNECT
                .open(&node, &self.key.connect_wake())
                .map_err(Reason::Wake)?;
            let notifier = wake::notifier(&connect_wake, CONNECT_EVENT_ID).map_err(Reason::Wake)?;
            // The server opens this service before it replies, so the
            // listener must exist before the request leaves.
            let client_wake = WakeLimits::CLIENT
                .create(&node, &names.wake())
                .map_err(Reason::Wake)?;
            let listener = WakeListener::new_isolated(&client_wake).map_err(Reason::Wake)?;
            let request =
                ConnectRequest::new(&names, self.client_id, self.connection_id, *node.id());
            drop(node);
            (client, notifier, listener, request)
        };

        let pending = client.send_copy(request).map_err(Reason::Request)?;
        let _: usize = notifier.notify().map_err(Reason::Notify)?;
        let sent = Instant::now();
        let reply = loop {
            if let Some(reply) = pending.receive().map_err(Reason::Reply)? {
                break *reply.payload();
            }
            let waited = sent.elapsed();
            if waited >= IPC_CONNECT_TIMEOUT || self.is_abandoned() {
                return Err(Reason::NoAnswer(waited));
            }
            thread::sleep(REPLY_POLL_INTERVAL);
        };
        // A port on the connect service keeps the service of a stopped
        // server alive, so both ports go before the join.
        drop((pending, client, notifier));

        let status = reply.status().map_err(Reason::UnknownStatus)?;
        let Some(accepted) = reply.accepted_values() else {
            return Err(Reason::Refused(status));
        };
        let down = StreamLimits::new(accepted.chunk as usize, accepted.window, accepted.borrow)
            .map_err(Reason::Limits)?;
        let (sender, receiver) = link::join(
            &lock(&process.node),
            &names,
            down,
            &self.key.shard_wake(accepted.shard),
            accepted.slot as usize,
        )
        .map_err(Reason::Join)?;
        Ok(Joined {
            sender,
            receiver,
            listener,
            down,
            server_node: reply.node_id,
        })
    }

    fn is_abandoned(&self) -> bool {
        self.abandoned.load(Ordering::Relaxed)
    }
}

const fn connect_is_transient(error: &ConnectServiceError) -> bool {
    match error {
        ConnectServiceError::Open(error) => matches!(
            error,
            RequestResponseOpenError::HangsInCreation
                | RequestResponseOpenError::IsMarkedForDestruction
                | RequestResponseOpenError::ExceedsMaxNumberOfNodes
        ),
        ConnectServiceError::Client(error) => {
            matches!(error, ClientCreateError::ExceedsMaxSupportedClients)
        }
        ConnectServiceError::Details(error) => match error {
            ServiceDetailsError::Interrupt => true,
            ServiceDetailsError::InsufficientPermissions
            | ServiceDetailsError::FailedToOpenStaticServiceInfo
            | ServiceDetailsError::FailedToReadStaticServiceInfo
            | ServiceDetailsError::FailedToDeserializeStaticServiceInfo
            | ServiceDetailsError::ServiceInInconsistentState
            | ServiceDetailsError::VersionMismatch
            | ServiceDetailsError::InternalError
            | ServiceDetailsError::FailedToAcquireNodeState => false,
        },
        // Only a server opens or creates the service and builds its
        // server port.
        ConnectServiceError::Name(_)
        | ConnectServiceError::OpenOrCreate(_)
        | ConnectServiceError::Server(_) => false,
    }
}

const fn wake_is_transient(error: &WakeError) -> bool {
    match error {
        // A client opens a wake service of the server only after it found
        // the connect service or got an accepting reply. A missing one
        // then means a server that starts, stops or removed the connection.
        WakeError::Open(error) => matches!(
            error,
            EventOpenError::DoesNotExist
                | EventOpenError::HangsInCreation
                | EventOpenError::IsMarkedForDestruction
                | EventOpenError::ExceedsMaxNumberOfNodes
        ),
        // The next attempt has another nonce and so another name.
        WakeError::Create(error) => matches!(
            error,
            EventCreateError::AlreadyExists | EventCreateError::IsBeingCreatedByAnotherInstance
        ),
        WakeError::Listener(error) => {
            matches!(error, ListenerCreateError::ExceedsMaxSupportedListeners)
        }
        WakeError::Notifier(error) => {
            matches!(error, NotifierCreateError::ExceedsMaxSupportedNotifiers)
        }
        // A client neither opens or creates a wake service in one call nor
        // reads events in the handshake. A seccomp profile that blocks the
        // `unshare` of `Isolate` blocks it at each attempt.
        WakeError::Name(_)
        | WakeError::OpenOrCreate(_)
        | WakeError::Wait(_)
        | WakeError::Isolate(_) => false,
    }
}

const fn stream_is_transient(error: &StreamError) -> bool {
    match error {
        // The reply said that both services exist. A missing one means
        // that the server removed the connection.
        StreamError::Open(error) => matches!(
            error,
            PublishSubscribeOpenError::DoesNotExist
                | PublishSubscribeOpenError::HangsInCreation
                | PublishSubscribeOpenError::IsMarkedForDestruction
                | PublishSubscribeOpenError::ExceedsMaxNumberOfNodes
        ),
        StreamError::Publisher(error) => {
            matches!(error, PublisherCreateError::ExceedsMaxSupportedPublishers)
        }
        StreamError::Subscriber(error) => {
            matches!(error, SubscriberCreateError::ExceedsMaxSupportedSubscribers)
        }
        // Only the server creates the chunk services.
        StreamError::Name(_) | StreamError::Create(_) => false,
    }
}

/// Watches the server node of `link`, and starts the timer if none runs.
/// `config` is the configuration of the node of this process.
///
/// The timer has a thread of its own: a runtime that stops ends its tasks,
/// and the links of the other runtimes of the process need the timer too.
///
/// # Errors
///
/// Returns an error if the timer does not run and its thread does not
/// start. The link is not watched then.
fn watch(server_node: UniqueNodeId, config: Config, link: CloseHandle) -> io::Result<()> {
    let mut watch = lock(&WATCH);
    if watch
        .timer
        .as_ref()
        .is_none_or(thread::JoinHandle::is_finished)
    {
        // The new timer reads the list under the lock that this call holds
        // until the link is in it, so its first tick sees the link.
        watch.timer = Some(
            thread::Builder::new()
                .name(WATCH_THREAD_NAME.to_owned())
                .spawn(watch_servers)?,
        );
    }
    watch.add(server_node, config, link);
    drop(watch);
    Ok(())
}

/// Reads the state of each watched server node once per interval, and
/// closes the links of a node that is dead or absent. It ends when no
/// link is left.
fn watch_servers() {
    loop {
        thread::sleep(SERVER_WATCH_INTERVAL);
        let Some(groups) = lock(&WATCH).nodes_to_read() else {
            return;
        };
        let read: Vec<_> = groups
            .iter()
            .flat_map(|(config, nodes)| read_states(config, nodes))
            .collect();
        let Tick { dead, unclear } = lock(&WATCH).apply(&read);
        for (node, error) in unclear {
            warn!(
                "Cannot tell whether server node {node} lives, so its shared memory links stay open: {error}"
            );
        }
        close_dead(dead);
    }
}

/// Reads the state of `nodes` with one list of the nodes under `config`.
/// A list reads the files of every node of the host, so it must not run
/// once for each watched node. A node that the list does not show is dead.
fn read_states(config: &Config, nodes: &[UniqueNodeId]) -> Vec<(UniqueNodeId, Liveness)> {
    let mut read: BTreeMap<UniqueNodeId, Liveness> =
        nodes.iter().map(|&node| (node, Liveness::Dead)).collect();
    let listed = Node::<ClientService>::list(config, |state| {
        if let Some(liveness) = read.get_mut(state.node_id()) {
            *liveness = Liveness::from(state);
        }
        CallbackProgression::Continue
    });
    if let Err(failure) = listed {
        for liveness in read.values_mut() {
            *liveness = Liveness::Unclear(Unclear::List(failure));
        }
    }
    read.into_iter().collect()
}

/// Closes the links of each dead server, and then removes what the dead
/// nodes left, so the objects of a crashed server do not wait for its
/// next boot.
fn close_dead(dead: Vec<(UniqueNodeId, WatchedServer)>) {
    let mut configs: Vec<Config> = Vec::new();
    for (node, server) in dead {
        warn!(
            "Server node {node} is dead or gone, so its {} shared memory links close.",
            server.links.len()
        );
        for link in &server.links {
            link.close();
        }
        if !configs.contains(&server.config) {
            configs.push(server.config);
        }
    }
    for config in &configs {
        match sweep_dead_nodes::<ClientService>(config) {
            Ok(sweep) => debug!(
                "Removed what {} dead nodes left, and failed for {}.",
                sweep.cleaned, sweep.failed
            ),
            Err(error) => warn!("Cannot list the nodes to remove what dead ones left: {error}"),
        }
    }
}

/// The links that the timer watches, by the server node at their other
/// end. It keeps no link alive.
struct Watch {
    servers: BTreeMap<UniqueNodeId, WatchedServer>,
    /// A timer that panicked counts as finished.
    timer: Option<thread::JoinHandle<()>>,
}

struct WatchedServer {
    /// The configuration of the node of this process, which names where
    /// iceoryx2 keeps the state of the server node.
    config: Config,
    links: Vec<CloseHandle>,
    /// The kinds of unclear reads that the log has for this node.
    logged: Vec<Unclear>,
}

/// What the timer does after one read.
#[derive(Default)]
struct Tick {
    dead: Vec<(UniqueNodeId, WatchedServer)>,
    /// Unclear reads that the log does not have yet.
    unclear: Vec<(UniqueNodeId, Unclear)>,
}

impl Watch {
    const fn new() -> Self {
        Self {
            servers: BTreeMap::new(),
            timer: None,
        }
    }

    fn add(&mut self, node: UniqueNodeId, config: Config, link: CloseHandle) {
        self.servers
            .entry(node)
            .or_insert_with(|| WatchedServer {
                config,
                links: Vec::new(),
                logged: Vec::new(),
            })
            .links
            .push(link);
    }

    /// Forgets the links that closed or went away, and returns the server
    /// nodes that still have a link, by the configuration that reads them.
    /// `None` means that no link is left. The timer ends then, under the
    /// same lock as this check, so the next link starts a new timer.
    fn nodes_to_read(&mut self) -> Option<Vec<(Config, Vec<UniqueNodeId>)>> {
        for server in self.servers.values_mut() {
            server.links.retain(CloseHandle::is_open);
        }
        self.servers.retain(|_, server| !server.links.is_empty());
        if self.servers.is_empty() {
            self.timer = None;
            return None;
        }
        let mut groups: Vec<(Config, Vec<UniqueNodeId>)> = Vec::new();
        for (&node, server) in &self.servers {
            match groups
                .iter_mut()
                .find(|(config, _)| *config == server.config)
            {
                Some((_, nodes)) => nodes.push(node),
                None => groups.push((server.config.clone(), vec![node])),
            }
        }
        Some(groups)
    }

    /// Takes the servers that `read` shows dead, with their links.
    fn apply(&mut self, read: &[(UniqueNodeId, Liveness)]) -> Tick {
        let mut tick = Tick::default();
        for &(node, liveness) in read {
            match liveness {
                Liveness::Alive => {}
                Liveness::Dead => tick.dead.extend(self.servers.remove_entry(&node)),
                Liveness::Unclear(unclear) => {
                    let Some(server) = self.servers.get_mut(&node) else {
                        continue;
                    };
                    if !server.logged.contains(&unclear) {
                        server.logged.push(unclear);
                        tick.unclear.push((node, unclear));
                    }
                }
            }
        }
        tick
    }
}

/// What one read of the state of a server node shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Liveness {
    Alive,
    /// Dead or absent. Another process can clean a dead node first, so an
    /// absent node is a dead one.
    Dead,
    /// The read cannot tell. A link of a live server that closes on a doubt
    /// costs more than a late close, so the links stay open.
    Unclear(Unclear),
}

impl From<NodeState<ClientService>> for Liveness {
    fn from(state: NodeState<ClientService>) -> Self {
        match state {
            NodeState::Alive(_) => Self::Alive,
            NodeState::Dead(_) => Self::Dead,
            NodeState::Inaccessible(_) => Self::Unclear(Unclear::Inaccessible),
            NodeState::Undefined(_) => Self::Unclear(Unclear::Undefined),
        }
    }
}

/// Why a read could not tell whether a server node lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unclear {
    Inaccessible,
    Undefined,
    List(NodeListFailure),
}

impl fmt::Display for Unclear {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inaccessible => f.write_str("this process may not read the state of the node"),
            Self::Undefined => f.write_str("the files of the node do not show a state"),
            Self::List(failure) => write!(f, "cannot list the nodes: {failure}"),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::future_not_send,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on, reuses names for each \
              step and awaits its fake server on the test thread"
)]
mod tests;
