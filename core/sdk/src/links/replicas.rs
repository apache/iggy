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

//! One link per replica of the roster, and the sweep that signs in.
//!
//! `connect()` sweeps the known endpoints. The first link that answers
//! becomes the bootstrap link, and the session signs in there. A read of the
//! roster then gives one slot per replica, keyed by its replica id. Each slot
//! runs one task that dials its replica, binds the session there and redials
//! after a loss. A request never dials: it takes a ready link or fails with
//! `NotConnected`.

use super::connect::{
    ConnectCoordinator, accepts_state, is_same_socket, is_same_spelling, node_address, replica_at,
    transport_port,
};
use super::dial::{Upgrade, UpgradeTarget};
use super::{
    Dialer, Link, OPERATION_TIMEOUT, Transport, backoff, event_channel, exchange, lost_link,
    pause_before_retry, read_reply,
};
use crate::SDK_VERSION;
use crate::session_owner::{SessionEpoch, SessionOwner};
use async_broadcast::{Receiver, Sender};
use bytes::Bytes;
use futures::{FutureExt, future::join_all};
use iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN;
use iggy_binary_protocol::codec::{WireDecode, WireEncode};
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, GET_CLUSTER_METADATA_CODE, GET_IPC_KEY_CODE, PING_CODE,
};
use iggy_binary_protocol::requests::system::{
    BindSessionRequest, GetClusterMetadataRequest, PingRequest, SessionIdentity,
};
use iggy_binary_protocol::responses::system::ClusterMetadataResponse;
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::version::server_protocol;
use iggy_common::{
    ClientState, ClusterMetadata, ClusterNodeRole, Credentials, DiagnosticEvent, IggyError,
    MAX_DEFERRED_POLL_TIMEOUT_US, QuicClientReconnectionConfig, TcpClientReconnectionConfig,
    WebSocketClientReconnectionConfig, binary_operation_deadline, decode_session_binding,
    server_endpoints, with_binary_deadline,
};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, timeout_at};
use tracing::{debug, info, warn};

/// Dials that run at once, for one client.
const MAX_CONCURRENT_DIALS: usize = 4;

/// The pause before a slot asks again for a shared memory link, after an
/// attempt that a later one can pass.
const IPC_RETRY_INTERVAL: Duration = Duration::from_secs(30);

/// A slot stays on TCP after this many of its shared memory links in a row
/// closed within `reestablish_after` of their move, or within the backoff
/// base if that is longer. A link that closes because the session changed
/// does not count. The slot task keeps the
/// count across its own TCP redials. Each new task starts it at zero: in a
/// new client, after a connect that follows a disconnect, for a new or moved
/// roster entry, and when a connect or a keepalive restarts a slot without a
/// link.
const IPC_MAX_LINK_FAILURES: u32 = 3;

/// A replica holds a bind for at most two metadata read budgets, one for its
/// frontier and one for the forward to shard 0: 6 s at the default
/// `commit_busy_heartbeat_interval`. A bind without a reply by this deadline means
/// a dead link, so the client drops it and dials again.
const BIND_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest pause before a slot or a sweep tries again.
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(10);

/// The longest a sweep waits for the sign-in on one endpoint while another endpoint follows it in
/// the pass. A starved node accepts the connection but can leave a sign-in unanswered until its
/// deadline, while a healthy node answers in milliseconds.
const ENDPOINT_SIGN_IN_TIMEOUT: Duration = Duration::from_secs(5);

/// A retired link closes this long after it left the table, if something
/// still holds it. Every request that it carried is past its deadline by
/// then, and the reply to a cancel had [`OPERATION_TIMEOUT`] to come. A
/// settle callback that still waits gets the close as an error, so its
/// outcome stays uncertain.
const RETIRED_LINK_LIFETIME: Duration =
    Duration::from_micros(MAX_DEFERRED_POLL_TIMEOUT_US).saturating_add(OPERATION_TIMEOUT);

#[cfg(test)]
const TEST_JITTER_DRAW: f64 = 0.5;

/// The reconnection configuration, the same for every transport.
#[derive(Debug, Clone, Copy)]
pub struct ReconnectPolicy {
    /// Without it, a lost link stays down, and a sweep makes one pass. A
    /// closed shared memory link still gets one dial over TCP.
    pub(super) enabled: bool,
    /// The attempts of a slot after its first, and the passes of a sweep
    /// after its first. `None` means no limit. A keepalive restarts a slot
    /// that used them up. The dial after a closed shared memory link is not
    /// one of them.
    pub(super) max_retries: Option<u32>,
    /// The base of the backoff.
    pub(super) interval: Duration,
    /// A link that stayed up this long resets its backoff after a loss.
    pub(super) reestablish_after: Duration,
}

impl ReconnectPolicy {
    fn allows(&self, retry: u32) -> bool {
        self.enabled && self.max_retries.is_none_or(|max| retry <= max)
    }

    fn pause(&self, retry: u32) -> Duration {
        #[cfg(not(test))]
        let draw = rand::random();
        #[cfg(test)]
        let draw = TEST_JITTER_DRAW;
        backoff(retry, self.interval, RECONNECT_BACKOFF_MAX, draw)
    }
}

macro_rules! reconnect_policy_from {
    ($($config:ty),+) => {$(
        impl From<&$config> for ReconnectPolicy {
            fn from(config: &$config) -> Self {
                Self {
                    enabled: config.enabled,
                    max_retries: config.max_retries,
                    interval: config.interval.get_duration(),
                    reestablish_after: config.reestablish_after.get_duration(),
                }
            }
        }
    )+};
}

reconnect_policy_from!(
    TcpClientReconnectionConfig,
    QuicClientReconnectionConfig,
    WebSocketClientReconnectionConfig
);

/// Where a request goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// The metadata primary of the last roster, else the bootstrap link.
    MetadataPrimary,
    Replica(u8),
}

/// The links of one client. Dropping it aborts every task and drops every
/// link, without a runtime.
#[derive(Debug)]
pub struct ReplicaLinks {
    shared: Arc<LinksShared>,
}

/// The part that the tasks hold. No task holds [`ReplicaLinks`], so its
/// `Drop` always runs.
#[derive(Debug)]
struct LinksShared {
    dialer: Dialer,
    /// The first node of the configured server address.
    configured_endpoint: String,
    /// Every node of the configured server address, in its order.
    seed_endpoints: Vec<String>,
    policy: ReconnectPolicy,
    session: Arc<SessionOwner>,
    /// Never held across an await. The epoch of the session is read before
    /// this lock, never under it.
    table: Mutex<Table>,
    dial_permits: Semaphore,
    /// One move to shared memory at a time, so a slot sees the claim of
    /// [`Table::ipc_replica`] before it asks its server for a link.
    ipc_turn: Semaphore,
    /// Wakes the slots that wait for another slot's claim of
    /// [`Table::ipc_replica`] when a roster read releases it.
    ipc_released: Notify,
    coordinator: ConnectCoordinator,
    /// Wakes a sweep in the pause between two passes when a disconnect or a
    /// shutdown stops it. Notified under the table lock, together with the
    /// state change, so a woken pause always finds the state that stopped it.
    sweep_stop: Notify,
    /// Changes each time a link starts to serve requests, so a request without a link goes out
    /// once one is ready instead of after its whole backoff.
    ready_links: watch::Sender<()>,
    events: Sender<DiagnosticEvent>,
    /// Never read. Each subscriber is a clone, so it replays the backlog.
    subscribers: Receiver<DiagnosticEvent>,
}

#[derive(Debug)]
struct Table {
    state: ClientState,
    shutdown_complete: bool,
    /// One slot per replica of the last roster. A replica id is a `u8`, so
    /// the table holds at most 256 slots.
    slots: BTreeMap<u8, Slot>,
    bootstrap: Option<Bootstrap>,
    metadata_primary: Option<u8>,
    /// The endpoints of the last roster. A sweep dials them after the
    /// configured endpoint.
    roster: Vec<String>,
    /// Stays set after seeing multiple nodes or a new replica ID, so a later singleton keeps its advertised address.
    clustered: bool,
    /// Endpoints that left an explicit sign-in unanswered, which a sweep tries last.
    passed: Vec<String>,
    /// The replica whose slot moved to a shared memory link. A client shares
    /// a host with at most one server of a cluster, so only the first slot
    /// that moves keeps the link. The claim stays until a disconnect, or
    /// until the roster drops that slot, because the server on the host of
    /// the client can come back under another replica id.
    ipc_replica: Option<u8>,
    /// The links that left the table while requests can still hold them.
    /// [`Self::clear`] returns the live ones, so a disconnect closes them.
    retired: Vec<RetiredLink>,
    /// Counts bootstrap links, TCP starts on the IPC slot and roster changes
    /// that remove that slot. Each can interrupt a measurement over IPC.
    tcp_link_starts: u64,
    /// Slot tasks currently executing an automatic sign-in on a live link.
    signing_in_slots: usize,
}

#[derive(Debug)]
struct Slot {
    endpoint: String,
    link: Option<ReadyLink>,
    /// `None` after the task stopped. Only the task of this handle changes
    /// the slot.
    task: Option<AbortHandle>,
}

/// Why a hold on a link ended.
enum HoldEnd {
    LinkClosed,
    /// The hold closed the link, because a sign-in bound a new session and
    /// the link carried the old one.
    SessionChanged,
}

/// How the task of a slot gets its first link.
enum SlotStart {
    /// The slot takes over a link that is up, such as the bootstrap link.
    Adopt(Arc<Link>),
    /// A replica that a new roster names.
    Dial,
    /// A slot that ran out of retries. Its first dial waits the jitter, so
    /// clients that restart their slots together spread their dials.
    Restart,
}

/// The link that the sweep signed in on, until a slot takes it over or the
/// metadata primary slot is ready.
#[derive(Debug)]
struct Bootstrap {
    endpoint: String,
    link: ReadyLink,
    /// Whether an endpoint that no sign-in passed followed this one in its sweep.
    followed: bool,
    /// `None` while the sweep still uses the link.
    watcher: Option<AbortHandle>,
}

/// A link that left the table, with the timer that closes it after
/// [`RETIRED_LINK_LIFETIME`]. The drop of the entry ends the timer.
#[derive(Debug)]
struct RetiredLink {
    link: Weak<Link>,
    timer: AbortHandle,
}

impl Drop for RetiredLink {
    fn drop(&mut self) {
        self.timer.abort();
    }
}

#[derive(Debug)]
struct ReadyLink {
    link: Arc<Link>,
    /// The fence of the session that the link carries, `None` before a
    /// sign-in.
    bound_fence: Option<u64>,
}

/// How one endpoint of a sweep ended.
enum Attempt {
    /// Another endpoint can still work.
    EndpointFailed,
    /// No retry can fix it, but the endpoints behind this one can still work.
    ConfigFault(IggyError),
    /// The sign-in lost its link. Another endpoint can still work.
    SignInLost(IggyError),
    /// The sweep ends with this error.
    Failed(IggyError),
}

#[derive(Debug)]
struct SignInFailure {
    error: IggyError,
    link_lost: bool,
}

impl From<IggyError> for SignInFailure {
    fn from(error: IggyError) -> Self {
        Self {
            link_lost: lost_link(&error),
            error,
        }
    }
}

impl ReplicaLinks {
    pub(crate) fn new(
        dialer: Dialer,
        configured_endpoint: String,
        policy: ReconnectPolicy,
        session: Arc<SessionOwner>,
    ) -> Self {
        let (events, subscribers) = event_channel();
        let seed_endpoints: Vec<String> = server_endpoints(&configured_endpoint)
            .map(str::to_owned)
            .collect();
        let configured_endpoint = seed_endpoints
            .first()
            .cloned()
            .unwrap_or(configured_endpoint);
        let table = Table {
            state: ClientState::Disconnected,
            shutdown_complete: false,
            slots: BTreeMap::new(),
            bootstrap: None,
            metadata_primary: None,
            roster: Vec::new(),
            clustered: false,
            passed: Vec::new(),
            ipc_replica: None,
            retired: Vec::new(),
            tcp_link_starts: 0,
            signing_in_slots: 0,
        };
        Self {
            shared: Arc::new(LinksShared {
                dialer,
                configured_endpoint,
                seed_endpoints,
                policy,
                session,
                table: Mutex::new(table),
                dial_permits: Semaphore::new(MAX_CONCURRENT_DIALS),
                ipc_turn: Semaphore::new(1),
                ipc_released: Notify::new(),
                coordinator: ConnectCoordinator::new(),
                sweep_stop: Notify::new(),
                ready_links: watch::Sender::new(()),
                events,
                subscribers,
            }),
        }
    }

    /// Sweeps the known endpoints until one of them signs in. Concurrent
    /// callers share one result. On a connected client, every slot without a
    /// link restarts with its initial reconnect jitter. Once an endpoint
    /// accepts the connection, the sign-in has until the operation deadline,
    /// and the sweep then fails with `TransientNotAccepted`.
    pub(crate) async fn connect(&self) -> Result<(), IggyError> {
        let shared = &self.shared;
        let disconnected = shared.table().state == ClientState::Disconnected;
        if disconnected {
            shared.coordinator.wait_until_inactive().await;
        }
        shared
            .coordinator
            .run_with_cancel(
                |abandoned| shared.sweep_in(shared.session.epoch().lineage, abandoned, true),
                || shared.cancel_unbound_connect(),
            )
            .await
    }

    /// An explicit attempt supersedes an automatic sweep, then reuses its connection machinery.
    pub(crate) async fn prepare_sign_in(&self) -> Result<(), IggyError> {
        let shared = &self.shared;
        let lineage = shared.session.operation_lineage().lineage();
        loop {
            if shared.session.epoch().lineage != lineage {
                return Err(IggyError::Unauthenticated);
            }
            let mut owner = false;
            let result = shared
                .coordinator
                .run_with_cancel(
                    |abandoned| {
                        owner = true;
                        shared.sweep_in(lineage, abandoned, false)
                    },
                    || shared.cancel_unbound_connect(),
                )
                .await;
            if owner {
                return result;
            }
        }
    }

    /// Runs the explicit sign-in `sign_in` until it ends. While the bootstrap
    /// link of an unbound session has an endpoint after it, `sign_in` gets
    /// [`ENDPOINT_SIGN_IN_TIMEOUT`] there, and a transient failure gives the
    /// next endpoint its turn, as a sweep does for an automatic sign-in.
    pub(crate) async fn sign_in_on_each_endpoint<T, F>(
        &self,
        mut sign_in: impl FnMut() -> F,
    ) -> Result<T, IggyError>
    where
        F: Future<Output = Result<T, IggyError>>,
    {
        self.shared.table().passed.clear();
        let result = loop {
            if let Err(error) = self.prepare_sign_in().await {
                break Err(error);
            }
            let Some(endpoint) = self.followed_bootstrap() else {
                break sign_in().await;
            };
            let node_deadline = Instant::now() + ENDPOINT_SIGN_IN_TIMEOUT;
            match with_binary_deadline(node_deadline, sign_in()).await {
                Err(IggyError::TransientNotAccepted | IggyError::TransientNotCommitted) => {
                    warn!("The sign-in on {endpoint} did not complete.");
                    self.shared.pass_endpoint(&endpoint);
                }
                result => break result,
            }
        };
        self.shared.table().passed.clear();
        result
    }

    /// The endpoint of the bootstrap link that a sign-in of an unbound
    /// session goes to, while an endpoint follows it.
    fn followed_bootstrap(&self) -> Option<String> {
        let epoch = self.shared.session.epoch();
        if epoch.bound {
            return None;
        }
        let table = self.shared.table();
        let bootstrap = table
            .bootstrap
            .as_ref()
            .filter(|bootstrap| bootstrap.followed)?;
        table
            .primary_link(epoch)
            .filter(|ready| Arc::ptr_eq(&ready.link, &bootstrap.link.link))
            .map(|_| bootstrap.endpoint.clone())
    }

    pub(crate) fn disconnect(&self) {
        self.shared.disconnect();
    }

    /// Ends every link the way its protocol expects. It is final.
    pub(crate) async fn shutdown(&self) {
        let links = {
            let mut table = self.shared.table();
            if table.shutdown_complete {
                return;
            }
            table.state = ClientState::Shutdown;
            self.shared.sweep_stop.notify_waiters();
            table.clear()
        };
        let _: Vec<()> = join_all(links.into_iter().map(Link::shutdown)).await;
        self.shared.dialer.shutdown().await;
        let mut table = self.shared.table();
        if !table.shutdown_complete {
            table.shutdown_complete = true;
            drop(table);
            self.shared.publish(DiagnosticEvent::Shutdown);
        }
    }

    /// Pings every link that serves the session, all at once. A failed ping
    /// retires the link so its owner can rebind even when TCP remains open.
    ///
    /// Before the pings, while reconnection is on and the session is bound,
    /// or a link reset it and still owes the sign-in, it runs
    /// [`Self::connect`] when a slot used up its retries, the client is
    /// disconnected, or the caller of the last sweep dropped it halfway. That
    /// restarts every slot without a link with a fresh budget, or sweeps to
    /// sign in again, which nothing else does, because a request never dials.
    /// An explicit disconnect or a logout ends the session and owes nothing,
    /// so a keepalive never undoes it.
    pub(crate) async fn keepalive(&self) -> Result<bool, IggyError> {
        let stopped = {
            let epoch = self.shared.session.epoch();
            let has_credentials =
                epoch.sign_in_owed && self.shared.session.sign_in_target().is_some();
            let table = self.shared.table();
            self.shared.keepalive_restarts_with(epoch, has_credentials)
                && (table.state == ClientState::Disconnected
                    || self.shared.coordinator.is_abandoned()
                    || table.slots.values().any(|slot| slot.task.is_none())
                    || (epoch.sign_in_owed && table.signing_in_slots == 0))
        };
        if stopped && let Err(error) = self.connect().await {
            warn!("Failed to restart the stopped links: {error}");
        }
        let links: Vec<Arc<Link>> = {
            let epoch = self.shared.session.epoch();
            let table = self.shared.table();
            if table.state == ClientState::Shutdown {
                return Err(IggyError::ClientShutdown);
            }
            table
                .links()
                .filter(|ready| serves(ready, epoch))
                .map(|ready| Arc::clone(&ready.link))
                .collect()
        };
        let deadline = Instant::now() + OPERATION_TIMEOUT;
        let pings = links.iter().map(|link| {
            exchange(
                &self.shared.session,
                link,
                PING_CODE,
                PingRequest.to_bytes(),
                deadline,
            )
        });
        let mut succeeded = false;
        for (link, result) in links.iter().zip(join_all(pings).await) {
            match result {
                Ok(_) => succeeded = true,
                Err(error) => {
                    link.close();
                    warn!("A keepalive ping failed: {error}");
                }
            }
        }
        Ok(succeeded)
    }

    /// Whether the client is up or comes back without the caller. A
    /// disconnected client comes back only when a keepalive restarts it, and
    /// a shutdown is final.
    #[expect(
        clippy::significant_drop_in_scrutinee,
        reason = "the state and the keepalive check are read under one table lock"
    )]
    pub(crate) fn can_recover(&self) -> bool {
        let epoch = self.shared.session.epoch();
        match self.shared.table().state {
            ClientState::Shutdown => false,
            ClientState::Disconnected => self.shared.keepalive_restarts(epoch),
            ClientState::Connecting
            | ClientState::Connected
            | ClientState::Authenticating
            | ClientState::Authenticated => true,
        }
    }

    /// The link for `target`, or a receiver that changes once a link starts to
    /// serve requests. A link changes the table before it wakes the requests,
    /// so the second look finds a link that was ready before the subscription.
    pub(crate) fn link_or_wait(&self, target: Target) -> Result<Arc<Link>, watch::Receiver<()>> {
        if let Ok(link) = self.link(target) {
            return Ok(link);
        }
        let ready_links = self.shared.ready_links.subscribe();
        self.link(target).map_err(|_| ready_links)
    }

    /// The link for `target`. A request never dials, so a target without a
    /// ready link fails with `NotConnected`.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the link is chosen from one consistent table"
    )]
    pub(crate) fn link(&self, target: Target) -> Result<Arc<Link>, IggyError> {
        let epoch = self.shared.session.epoch();
        let table = self.shared.table();
        let slot = |id: u8| table.slots.get(&id).and_then(|slot| slot.link.as_ref());
        let ready = match target {
            Target::Replica(id) => slot(id),
            Target::MetadataPrimary => table.primary_link(epoch),
        };
        ready
            .filter(|ready| serves(ready, epoch))
            .map(|ready| Arc::clone(&ready.link))
            .ok_or(IggyError::NotConnected)
    }

    /// Whether the last roster names replica `id` with a port for this
    /// transport. A node without one has no link slot, so it reads as unnamed.
    pub(crate) fn has_replica(&self, id: u8) -> bool {
        self.shared.table().slots.contains_key(&id)
    }

    /// The replicas with a link that serves the session, in id order.
    pub(crate) fn ready_replicas(&self) -> Vec<u8> {
        let epoch = self.shared.session.epoch();
        self.shared
            .table()
            .slots
            .iter()
            .filter(|(_, slot)| slot.link.as_ref().is_some_and(|ready| serves(ready, epoch)))
            .map(|(id, _)| *id)
            .collect()
    }

    /// Whether the slot of [`Table::ipc_replica`] has a link that serves the
    /// session over shared memory.
    #[cfg(any(test, feature = "ipc"))]
    pub(crate) fn uses_ipc(&self) -> bool {
        let epoch = self.shared.session.epoch();
        let table = self.shared.table();
        // A pattern, not `==`: an expression would construct the variant, and
        // its `expect(dead_code)` must hold in a build without the link.
        table
            .ipc_replica
            .and_then(|id| table.slots.get(&id)?.link.as_ref())
            .is_some_and(|ready| {
                serves(ready, epoch) && matches!(ready.link.transport(), Transport::SharedMemory)
            })
    }

    /// See [`Table::tcp_link_starts`].
    #[cfg(any(test, feature = "ipc"))]
    pub(crate) fn tcp_link_starts(&self) -> u64 {
        self.shared.table().tcp_link_starts
    }

    pub(crate) fn metadata_primary(&self) -> Option<u8> {
        self.shared.table().metadata_primary
    }

    pub(crate) fn session(&self) -> &Arc<SessionOwner> {
        &self.shared.session
    }

    pub(crate) fn reply_body_limit(&self) -> Option<usize> {
        self.shared.dialer.reply_body_limit()
    }

    /// Binds the session of the sign-in reply `registered` on `link`, where
    /// `fence` is the fence that the sign-in started at. If the server speaks
    /// another protocol than `declared`, the link first binds the session
    /// again at that protocol. Then the link is marked bound, and the session
    /// and its protocol are published. That fails if the fence moved since
    /// the sign-in.
    pub(crate) async fn bind_registered(
        &self,
        link: &Arc<Link>,
        fence: u64,
        client_id: Option<u128>,
        registered: &LoginRegisterResponse,
        declared: u32,
    ) -> Result<(), IggyError> {
        self.shared
            .bind_registered(
                link,
                fence,
                client_id,
                registered,
                declared,
                iggy_common::binary_operation_deadline(),
            )
            .await
    }

    /// Records that `link` carries the session of `fence`, when the server
    /// answered a session bind on it. The caller binds the session after
    /// this, so the slots keep this link when they close the links of the old
    /// session.
    pub(crate) fn mark_bound(&self, link: &Arc<Link>, fence: u64) {
        self.shared.mark_bound(link, fence);
    }

    /// Reads the roster on `link` and rebuilds the slots from it.
    pub(crate) async fn refresh_roster(&self, link: &Arc<Link>) -> Result<(), IggyError> {
        timeout_at(
            iggy_common::binary_operation_deadline(),
            self.shared.refresh_roster(link),
        )
        .await
        .map_err(|_| IggyError::TransientNotAccepted)?
    }

    pub(crate) fn subscribe(&self) -> Receiver<DiagnosticEvent> {
        self.shared.subscribers.clone()
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "events go out under the table lock, so they keep the order of the table changes"
    )]
    pub(crate) fn publish(&self, event: DiagnosticEvent) {
        let table = self.shared.table();
        if event == DiagnosticEvent::SignedIn && table.state != ClientState::Authenticated {
            return;
        }
        self.shared.publish(event);
    }

    pub(crate) fn state(&self) -> ClientState {
        self.shared.table().state
    }

    /// Late sign-in replies cannot undo an explicit disconnect or shutdown.
    pub(crate) fn set_state(&self, state: ClientState) {
        let mut table = self.shared.table();
        if accepts_state(table.state, state, true) {
            table.state = state;
        }
    }

    /// Publishes the local end of a session without undoing a disconnect or shutdown.
    pub(crate) fn signed_out(&self) {
        let mut table = self.shared.table();
        if matches!(
            table.state,
            ClientState::Authenticated | ClientState::Authenticating
        ) {
            table.state = ClientState::Connected;
            self.shared.publish(DiagnosticEvent::SignedOut);
        }
        drop(table);
    }

    /// The endpoint of the metadata primary, else of the bootstrap link, else
    /// the configured one.
    pub(crate) fn connection_address(&self) -> String {
        let table = self.shared.table();
        table
            .metadata_primary
            .and_then(|id| table.slots.get(&id))
            .map(|slot| &slot.endpoint)
            .or_else(|| {
                table
                    .bootstrap
                    .as_ref()
                    .map(|bootstrap| &bootstrap.endpoint)
            })
            .unwrap_or(&self.shared.configured_endpoint)
            .clone()
    }
}

impl Drop for ReplicaLinks {
    fn drop(&mut self) {
        // Neither an abort nor a close needs a runtime. A dropped link
        // stops its own tasks, but the callback of a cancelled committing
        // request holds its link, and only the close answers it.
        let links = self.shared.table().clear();
        for link in &links {
            link.close();
        }
    }
}

impl LinksShared {
    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The channel runs in overflow mode, so a publish never waits. A first
    /// install and a last close publish under the table lock, so their events
    /// keep the order of the table changes.
    fn publish(&self, event: DiagnosticEvent) {
        // With overflow on, a full channel drops its oldest event instead of this one, and
        // `subscribers` keeps a receiver, so the channel stays open.
        let _: Option<Option<DiagnosticEvent>> = self.events.try_broadcast(event).ok();
    }

    /// Whether a keepalive restarts the links that stopped, see
    /// [`ReplicaLinks::keepalive`].
    const fn keepalive_restarts(&self, epoch: SessionEpoch) -> bool {
        self.policy.enabled && (epoch.bound || epoch.sign_in_owed)
    }

    const fn keepalive_restarts_with(&self, epoch: SessionEpoch, has_credentials: bool) -> bool {
        self.policy.enabled && (epoch.bound || (epoch.sign_in_owed && has_credentials))
    }

    /// Tears down a half-finished connect attempt on an unbound client before
    /// any waiting connect caller takes over.
    fn cancel_unbound_connect(&self) {
        let epoch = self.session.epoch();
        if !epoch.bound && !epoch.sign_in_owed {
            self.disconnect();
        }
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the state changes and the links leave the table under one lock"
    )]
    fn disconnect(&self) {
        let links = {
            let mut table = self.table();
            if table.state == ClientState::Shutdown {
                return;
            }
            let links = table.clear();
            let previous = std::mem::replace(&mut table.state, ClientState::Disconnected);
            if previous != ClientState::Disconnected {
                self.publish(DiagnosticEvent::Disconnected);
            }
            self.sweep_stop.notify_waiters();
            links
        };
        for link in &links {
            link.close();
        }
    }

    async fn sweep_in(
        self: &Arc<Self>,
        lineage: u64,
        abandoned: bool,
        automatic_sign_in: bool,
    ) -> Result<(), IggyError> {
        let mut epoch = self.session.subscribe_epoch();
        let result = tokio::select! {
            biased;
            _ = epoch.wait_for(|epoch| epoch.lineage != lineage) => {
                self.disconnect();
                return Err(IggyError::Unauthenticated);
            }
            result = self.sweep(abandoned, automatic_sign_in) => result,
        };
        if result.is_ok() && self.session.epoch().lineage != lineage {
            self.disconnect();
            return Err(IggyError::Unauthenticated);
        }
        result
    }

    async fn sweep(
        self: &Arc<Self>,
        abandoned: bool,
        automatic_sign_in: bool,
    ) -> Result<(), IggyError> {
        if abandoned {
            // The last sweep lost its caller halfway.
            self.disconnect();
        }
        let ((candidates, unpassed), stopped) = {
            let epoch = self.session.epoch();
            // Recovery publishes the link while holding the sign-in lock. Read the target before taking the table lock.
            let needs_sign_in = (automatic_sign_in || epoch.sign_in_owed)
                && self.session.sign_in_target().is_some();
            let mut table = self.table();
            match table.state {
                ClientState::Shutdown => return Err(IggyError::ClientShutdown),
                ClientState::Connected
                | ClientState::Authenticating
                | ClientState::Authenticated => {
                    if epoch.bound
                        || (!needs_sign_in
                            && table
                                .primary_link(epoch)
                                .is_some_and(|ready| ready.link.closed().now_or_never().is_none()))
                    {
                        self.restart_down_slots(&mut table);
                        return Ok(());
                    }
                    // Unbound slot tasks wait for a session, so only a
                    // bootstrap sweep can carry the next sign-in. A live
                    // primary link serves a sign-in by the caller, but an
                    // owed or automatic sign-in has no caller to run Register.
                }
                ClientState::Disconnected | ClientState::Connecting => {}
            }
            table.state = ClientState::Connecting;
            (self.candidates(&table.roster, &table.passed), table.clear())
        };
        for link in &stopped {
            link.close();
        }

        let mut pass = 0;
        // Dials that fail follow the reconnection policy, but the first
        // endpoint that accepts the connection starts one sign-in deadline
        // for the rest of the sweep. A server that accepts and never answers
        // the sign-in then ends the sweep instead of holding it forever.
        let mut sign_in_deadline = None;
        loop {
            let mut config_fault = None;
            let mut sign_in_failure = None;
            for (index, endpoint) in candidates.iter().enumerate() {
                let followers = unpassed.saturating_sub(index + 1);
                match self
                    .try_endpoint(
                        endpoint,
                        automatic_sign_in,
                        followers,
                        &mut sign_in_deadline,
                    )
                    .await
                {
                    Ok(()) => return Ok(()),
                    Err(Attempt::EndpointFailed) => {}
                    Err(Attempt::ConfigFault(error)) => config_fault = Some(error),
                    Err(Attempt::SignInLost(error)) => sign_in_failure = Some(error),
                    Err(Attempt::Failed(error)) => return Err(error),
                }
            }
            pass += 1;
            let failure = match config_fault {
                Some(error) => Some(error),
                None if passed(sign_in_deadline) => Some(IggyError::TransientNotAccepted),
                None if !self.policy.allows(pass) => {
                    Some(sign_in_failure.unwrap_or(IggyError::CannotEstablishConnection))
                }
                None => None,
            };
            if let Some(error) = failure {
                self.fail_sweep();
                return Err(error);
            }
            self.pause_before_pass(pass, sign_in_deadline).await?;
        }
    }

    /// Waits out the pause before the next pass, or less when a disconnect or
    /// a shutdown stops the sweep or the sign-in deadline comes first.
    /// Returns `Err` at once when the sweep is already stopped. A stop during
    /// the pause leaves the next check, at the start of `try_endpoint`, to
    /// end the sweep.
    async fn pause_before_pass(
        &self,
        pass: u32,
        sign_in_deadline: Option<Instant>,
    ) -> Result<(), IggyError> {
        // notify_waiters also reaches an unpolled future created here, which
        // closes the gap between the state read and the start of the wait.
        let stop = self.sweep_stop.notified();
        sweeping(self.table().state)?;
        let pause = self.policy.pause(pass);
        let pause = sign_in_deadline.map_or(pause, |deadline| {
            pause.min(deadline.saturating_duration_since(Instant::now()))
        });
        info!("No endpoint signed in. Pass {pass} starts in {pause:?}.");
        tokio::select! {
            () = sleep(pause) => {}
            () = stop => {}
        }
        Ok(())
    }

    /// The configured endpoints, then the endpoints of the last roster, each
    /// spelling once, with those in `passed` moved to the end in that order,
    /// and the number of endpoints before them. Spellings need no name
    /// lookup, which can stall a sweep.
    fn candidates(&self, roster: &[String], passed: &[String]) -> (Vec<String>, usize) {
        let mut candidates = vec![self.configured_endpoint.clone()];
        for endpoint in self.seed_endpoints.iter().chain(roster) {
            if !candidates
                .iter()
                .any(|known| is_same_spelling(known, endpoint))
            {
                candidates.push(endpoint.clone());
            }
        }
        let passed_at = |endpoint: &String| {
            passed
                .iter()
                .position(|known| is_same_spelling(known, endpoint))
        };
        let (mut candidates, mut tried): (Vec<String>, Vec<String>) = candidates
            .into_iter()
            .partition(|endpoint| passed_at(endpoint).is_none());
        tried.sort_by_key(passed_at);
        let unpassed = candidates.len();
        candidates.append(&mut tried);
        (candidates, unpassed)
    }

    /// Dials `endpoint` and signs in there. The first endpoint that accepts the connection
    /// starts `sign_in_deadline`, which bounds every later dial, sign-in and roster read of the
    /// sweep. While `followers` endpoints that no sign-in passed come after this one in the
    /// pass, the turn of this endpoint ends at [`endpoint_deadline`], and a sign-in without an
    /// answer by then, or with only a transient refusal, gives the next endpoint its turn.
    async fn try_endpoint(
        self: &Arc<Self>,
        endpoint: &str,
        automatic_sign_in: bool,
        followers: usize,
        sign_in_deadline: &mut Option<Instant>,
    ) -> Result<(), Attempt> {
        let followed = followers > 0;
        sweeping(self.table().state).map_err(Attempt::Failed)?;
        if passed(*sign_in_deadline) {
            return Err(Attempt::SignInLost(IggyError::TransientNotAccepted));
        }
        // Once a sign-in started, the permit wait and the dial also count
        // toward the turn of this endpoint, so stalled dials cannot use up
        // the time of a healthy endpoint later in the pass.
        let turn_deadline = sign_in_deadline.map(|deadline| endpoint_deadline(deadline, followers));
        info!("Connecting to {endpoint}...");
        let dial = async {
            match self.dial_permits.acquire().await {
                Ok(_permit) => self.dialer.dial(endpoint).await,
                Err(_) => Err(IggyError::CannotEstablishConnection),
            }
        };
        let dialed = match turn_deadline {
            Some(deadline) => timeout_at(deadline, dial)
                .await
                .map_err(|_| Attempt::SignInLost(IggyError::TransientNotAccepted))?,
            None => dial.await,
        };
        let link = match dialed {
            Ok(link) => Arc::new(link),
            Err(IggyError::CannotEstablishConnection) => return Err(Attempt::EndpointFailed),
            Err(error) => return Err(Attempt::ConfigFault(error)),
        };
        if let Err(error) = self.install_bootstrap(endpoint, &link, followed) {
            link.close();
            return Err(Attempt::Failed(error));
        }
        info!("Connected to {endpoint}.");

        if !self.session.epoch().bound {
            self.session.record_protocol(IGGY_PROTOCOL_VERSION_MIN);
        }
        // An earlier deadline of the caller, such as the one of an explicit
        // login, still applies.
        let sweep_deadline = *sign_in_deadline.get_or_insert_with(binary_operation_deadline);
        let deadline =
            turn_deadline.unwrap_or_else(|| endpoint_deadline(sweep_deadline, followers));
        let signed_in =
            with_binary_deadline(deadline, self.resume_or_sign_in(&link, automatic_sign_in)).await;
        if let Err(failure) = signed_in {
            if failure.link_lost
                || (followed
                    && matches!(
                        failure.error,
                        IggyError::TransientNotAccepted | IggyError::TransientNotCommitted
                    ))
            {
                warn!(
                    "The sign-in on {endpoint} did not complete: {}",
                    failure.error
                );
                self.lose_bootstrap(&link);
                return Err(Attempt::SignInLost(failure.error));
            }
            // The link stands, and only the session is missing. Every
            // endpoint gives the same answer to the same credentials.
            self.watch_bootstrap(&link);
            return Err(Attempt::Failed(failure.error));
        }
        if self.session.epoch().bound
            && let Err(error) = with_binary_deadline(deadline, self.refresh_roster(&link)).await
        {
            warn!("Failed to read the roster from {endpoint}: {error}");
            self.lose_bootstrap(&link);
            if lost_link(&error)
                || matches!(
                    error,
                    IggyError::TransientNotCommitted
                        | IggyError::TransientNotAccepted
                        | IggyError::NotPrimary
                        | IggyError::StaleClient
                )
            {
                return Err(Attempt::SignInLost(error));
            }
            self.fail_sweep();
            return Err(Attempt::Failed(error));
        }
        self.watch_bootstrap(&link);
        Ok(())
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the bootstrap is installed under the lock that checked the state"
    )]
    fn install_bootstrap(
        &self,
        endpoint: &str,
        link: &Arc<Link>,
        followed: bool,
    ) -> Result<(), IggyError> {
        let mut table = self.table();
        sweeping(table.state)?;
        table.bootstrap = Some(Bootstrap {
            endpoint: endpoint.to_owned(),
            link: ReadyLink {
                link: Arc::clone(link),
                bound_fence: None,
            },
            followed,
            watcher: None,
        });
        table.count_tcp_start(link);
        table.state = ClientState::Connected;
        self.publish(DiagnosticEvent::Connected);
        Ok(())
    }

    /// Closes the bootstrap link at `endpoint`, which left an explicit sign-in
    /// unanswered, and makes every later sweep try that endpoint last.
    fn pass_endpoint(&self, endpoint: &str) {
        let link = {
            let mut table = self.table();
            table.passed.push(endpoint.to_owned());
            table
                .bootstrap
                .as_ref()
                .filter(|bootstrap| bootstrap.endpoint == endpoint)
                .map(|bootstrap| Arc::clone(&bootstrap.link.link))
        };
        if let Some(link) = link {
            link.close();
            self.bootstrap_down(&link);
        }
    }

    /// Drops a bootstrap link that its sign-in lost. The sweep goes on.
    fn lose_bootstrap(&self, link: &Arc<Link>) {
        link.close();
        let mut table = self.table();
        if !table.is_bootstrap(link) {
            return;
        }
        table.bootstrap = None;
        table.state = ClientState::Connecting;
        drop(table);
        self.publish(DiagnosticEvent::Disconnected);
    }

    fn fail_sweep(&self) {
        let mut table = self.table();
        if table.state == ClientState::Connecting {
            table.state = ClientState::Disconnected;
            drop(table);
            self.publish(DiagnosticEvent::Disconnected);
        }
    }

    /// Watches a bootstrap link that the sweep is done with, until it closes.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the handle of the watcher goes into the bootstrap that this lock found, so the bootstrap cannot change in between"
    )]
    fn watch_bootstrap(self: &Arc<Self>, link: &Arc<Link>) {
        let mut table = self.table();
        let Some(bootstrap) = table
            .bootstrap
            .as_mut()
            .filter(|bootstrap| Arc::ptr_eq(&bootstrap.link.link, link))
        else {
            return;
        };
        let shared = Arc::clone(self);
        let link = Arc::clone(link);
        let watcher = tokio::spawn(async move {
            let _: HoldEnd = shared.hold(&link).await;
            shared.bootstrap_down(&link);
        });
        bootstrap.watcher = Some(watcher.abort_handle());
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "events go out under the table lock, so they keep the order of the table changes"
    )]
    fn bootstrap_down(&self, link: &Arc<Link>) {
        let mut table = self.table();
        if !table.is_bootstrap(link) {
            return;
        }
        table.bootstrap = None;
        let last = table.ready_count() == 0;
        let _: bool = table.settle();
        if last {
            self.publish(DiagnosticEvent::Disconnected);
        }
    }

    /// Resumes a bound session on the bootstrap link, else signs in there.
    /// Without `automatic_sign_in`, the caller signs in next, so the session
    /// that replaces a lost one owes no sign-in.
    async fn resume_or_sign_in(
        &self,
        link: &Arc<Link>,
        automatic_sign_in: bool,
    ) -> Result<(), SignInFailure> {
        let epoch = self.session.epoch();
        if epoch.bound {
            match self.bind_session(link).await {
                Ok(()) => {
                    let resumed = {
                        let current_fence = self.session.fence();
                        let mut table = self.table();
                        let found = current_fence == epoch.fence
                            && table.find_mut(link).is_some_and(|ready| {
                                ready.bound_fence = Some(epoch.fence);
                                true
                            });
                        if found {
                            table.state = ClientState::Authenticated;
                            self.publish(DiagnosticEvent::SignedIn);
                        }
                        drop(table);
                        found
                    };
                    if !resumed {
                        link.close();
                        return Err(IggyError::Disconnected.into());
                    }
                    self.wake_requests();
                    info!("Resumed the session.");
                    return Ok(());
                }
                Err(error) if session_lost(&error) => {
                    info!("The session ended ({error}). Signing in again.");
                    if automatic_sign_in {
                        let _: Option<u64> = self.session.reset_if_fence(epoch.fence, true)?;
                    } else {
                        self.session.reset_for_sign_in(epoch.lineage)?;
                    }
                }
                // A replica that cannot bind inside its read budget is behind
                // the session, and another one can be further ahead.
                Err(error) => {
                    return Err(SignInFailure {
                        link_lost: lost_link(&error)
                            || matches!(error, IggyError::TransientNotAccepted),
                        error,
                    });
                }
            }
        }
        if automatic_sign_in {
            self.sign_in(link).await
        } else {
            Ok(())
        }
    }

    /// Signs in on `link` with the known credentials, if any. A failure that
    /// leaves the link up leaves the client connected without a session. A
    /// rejected credential is forgotten, because it stays rejected, and each
    /// replay costs the server a password hash. The calls that wait for the
    /// session fail with `Unauthenticated`, so the log keeps the rejection.
    async fn sign_in(&self, link: &Arc<Link>) -> Result<(), SignInFailure> {
        let started = self.session.epoch();
        loop {
            let epoch = self.session.epoch();
            if epoch.fence != started.fence || epoch.lineage != started.lineage {
                return Err(IggyError::Unauthenticated.into());
            }
            let Some((credentials, expected_user_id)) = self.session.sign_in_target() else {
                info!("No credentials to sign in with.");
                return Ok(());
            };
            self.set_state_on(link, ClientState::Authenticating);
            let error = match self
                .register(link, started, &credentials, expected_user_id)
                .await
            {
                Ok(user_id) => {
                    self.finish_sign_in(link, started.fence, user_id)?;
                    info!("Signed in.");
                    return Ok(());
                }
                Err(RegisterError::UserMismatch { expected, returned }) => {
                    self.set_state_on(link, ClientState::Connected);
                    self.session.refuse_user_mismatch(started);
                    warn!(
                        "Automatic sign-in resolved to user id {returned} instead of expected user id {expected}. Refusing sign-in until an explicit login."
                    );
                    return Err(SignInFailure {
                        error: IggyError::Unauthenticated,
                        link_lost: false,
                    });
                }
                Err(RegisterError::Other(error)) => error,
            };
            let failure = SignInFailure::from(error);
            if !failure.link_lost {
                self.set_state_on(link, ClientState::Connected);
            }
            if rejects_credentials(&failure.error) {
                if self.session.refuse_sign_in(started, &credentials) {
                    continue;
                }
                warn!(
                    "The server rejected the attempted sign-in ({}).",
                    failure.error
                );
            }
            return Err(failure);
        }
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "events go out under the table lock, so they keep the order of the table changes"
    )]
    fn finish_sign_in(
        &self,
        link: &Arc<Link>,
        fence: u64,
        user_id: u32,
    ) -> Result<(), SignInFailure> {
        let remembered = self.session.remember_recovered_unless(
            || {
                let current_fence = self.session.fence();
                let mut table = self.table();
                if current_fence != fence || table.find(link).is_none() {
                    return true;
                }
                table.state = ClientState::Authenticated;
                self.publish(DiagnosticEvent::SignedIn);
                false
            },
            user_id,
        );
        if remembered {
            Ok(())
        } else {
            link.close();
            Err(IggyError::Disconnected.into())
        }
    }

    /// Registers a new session on `link` and binds it. A Register that the
    /// server did not commit or did not admit goes again with the same client
    /// id, so it registers one session.
    async fn register(
        &self,
        link: &Arc<Link>,
        started: SessionEpoch,
        credentials: &Credentials,
        expected_user_id: Option<u32>,
    ) -> Result<u32, RegisterError> {
        let (frame, declared) = self
            .session
            .encode_register_at(started, credentials, SDK_VERSION)
            .map_err(RegisterError::Other)?;
        let deadline = binary_operation_deadline();
        let mut retry = 0_u32;
        let reply = loop {
            let epoch = self.session.epoch();
            if epoch.fence != started.fence || epoch.lineage != started.lineage || epoch.bound {
                return Err(RegisterError::Other(IggyError::Unauthenticated));
            }
            let error = match link
                .send(frame.clone(), deadline, &mut false)
                .await
                .and_then(|reply| read_reply(&self.session, reply))
            {
                Ok(reply) => break reply,
                Err(error) => error,
            };
            if !matches!(
                error,
                IggyError::TransientNotCommitted | IggyError::TransientNotAccepted
            ) || !pause_before_retry(retry, deadline, rand::random()).await
            {
                return Err(RegisterError::Other(error));
            }
            retry = retry.saturating_add(1);
        };
        let registered = LoginRegisterResponse::decode_from(&reply)
            .map_err(|_| RegisterError::Other(IggyError::InvalidFormat))?;
        let client_id = frame.header.client;
        if let Some(expected) = expected_user_id
            && expected != registered.user_id
        {
            Self::logout_mismatched_session(link, client_id, registered.session, deadline).await;
            link.close();
            return Err(RegisterError::UserMismatch {
                expected,
                returned: registered.user_id,
            });
        }
        self.bind_registered(
            link,
            started.fence,
            Some(client_id),
            &registered,
            declared,
            deadline,
        )
        .await
        .map_err(RegisterError::Other)?;
        Ok(registered.user_id)
    }

    async fn logout_mismatched_session(
        link: &Arc<Link>,
        client_id: u128,
        registered_session: u64,
        deadline: Instant,
    ) {
        const LOGOUT_TIMEOUT: Duration = Duration::from_secs(2);
        let Ok(frame) = SessionOwner::encode_logout_for_session(client_id, registered_session)
        else {
            return;
        };
        let logout_deadline = deadline.min(Instant::now() + LOGOUT_TIMEOUT);
        let _: Option<_> = link.send(frame, logout_deadline, &mut false).await.ok();
    }

    async fn bind_registered(
        &self,
        link: &Arc<Link>,
        fence: u64,
        client_id: Option<u128>,
        registered: &LoginRegisterResponse,
        declared: u32,
        deadline: Instant,
    ) -> Result<(), IggyError> {
        let logout_client =
            || client_id.or_else(|| self.session.session().ok().map(|s| s.client_id()));
        if self.session.fence() != fence {
            if let Some(logout_id) = logout_client() {
                Self::logout_mismatched_session(link, logout_id, registered.session, deadline)
                    .await;
            }
            link.close();
            return Err(IggyError::InvalidSession(registered.session));
        }
        let version = server_protocol(registered.server_protocol_version);
        if declared != version {
            let identity = SessionIdentity {
                client_id: self.session.session()?.client_id(),
                session: registered.session,
                metadata_watermark: self.session.metadata_watermark(),
            };
            let _: LoginRegisterResponse = self.bind_identity(link, identity, version).await?;
        }
        self.mark_bound(link, fence);
        if let Err(error) = self
            .session
            .publish_registered(fence, registered.session, version)
        {
            if matches!(error, IggyError::InvalidSession(_))
                && let Some(logout_id) = logout_client()
            {
                Self::logout_mismatched_session(link, logout_id, registered.session, deadline)
                    .await;
            }
            link.close();
            return Err(error);
        }
        Ok(())
    }

    async fn bind_session(&self, link: &Link) -> Result<(), IggyError> {
        let identity = self.session.identity()?;
        let mut declared = self.session.sdk_version_info(SDK_VERSION)?.protocol_version;
        let reply = match self.bind_identity(link, identity, declared).await {
            Err(IggyError::IncompatibleProtocolVersion(..))
                if declared != IGGY_PROTOCOL_VERSION_MIN =>
            {
                declared = IGGY_PROTOCOL_VERSION_MIN;
                self.session.record_protocol(declared);
                self.bind_identity(link, identity, declared).await?
            }
            result => result?,
        };
        let version = server_protocol(reply.server_protocol_version);
        if version != declared {
            let _: LoginRegisterResponse = self.bind_identity(link, identity, version).await?;
            self.session.record_protocol(version);
        }
        Ok(())
    }

    async fn bind_identity(
        &self,
        link: &Link,
        identity: SessionIdentity,
        version: u32,
    ) -> Result<LoginRegisterResponse, IggyError> {
        let mut info = self.session.sdk_version_info(SDK_VERSION)?;
        info.protocol_version = version;
        let request = BindSessionRequest {
            version_info: info,
            identity,
            bind_secret: self.session.bind_secret()?,
        };
        let reply = exchange(
            &self.session,
            link,
            BIND_SESSION_CODE,
            request.to_bytes(),
            binary_operation_deadline().min(Instant::now() + BIND_TIMEOUT),
        )
        .await?;
        decode_session_binding(&identity, &reply)
    }

    async fn refresh_roster(self: &Arc<Self>, link: &Arc<Link>) -> Result<(), IggyError> {
        let reply = exchange(
            &self.session,
            link,
            GET_CLUSTER_METADATA_CODE,
            GetClusterMetadataRequest.to_bytes(),
            binary_operation_deadline(),
        )
        .await?;
        let roster =
            ClusterMetadataResponse::decode_from(&reply).map_err(|_| IggyError::InvalidFormat)?;
        self.apply_roster(&ClusterMetadata::try_from(roster)?, link)
            .await
    }

    /// Rebuilds the slots from the roster that `via` carried. A removed
    /// replica or a moved endpoint retires its link, so the requests that
    /// hold it finish first. A one-node roster uses the endpoint that reached
    /// the node only until the client has seen a cluster. After a shrink it
    /// keeps the advertised endpoint.
    async fn apply_roster(
        self: &Arc<Self>,
        roster: &ClusterMetadata,
        via: &Arc<Link>,
    ) -> Result<(), IggyError> {
        let protocol = self.dialer.protocol();
        let mut ids = BTreeSet::new();
        let mut wanted = BTreeMap::new();
        for node in &roster.nodes {
            if !ids.insert(node.replica_id) {
                warn!(
                    "The roster names replica {} twice, so the links stay as they are.",
                    node.replica_id
                );
                return Err(IggyError::InvalidFormat);
            }
            // A node without a port for this transport gets no slot, so the
            // client never dials `ip:0`.
            let port = transport_port(node, protocol);
            if port != 0 {
                let _: Option<String> = wanted.insert(node.replica_id, node_address(node, port));
            }
        }
        // A single node advertises its own view of its address, such as a
        // bind address or a container name. Only the endpoint that the client
        // reached it at is known to reach it, and of several configured
        // endpoints that can be any one.
        let (clustered, reached) = {
            let table = self.table();
            let clustered = table.clustered
                || roster.nodes.len() > 1
                || (!table.slots.is_empty()
                    && wanted.keys().any(|id| !table.slots.contains_key(id)));
            let reached = table.reached_endpoint(&wanted);
            drop(table);
            (clustered, reached)
        };
        if !clustered
            && wanted.len() == 1
            && let Some(endpoint) = wanted.values_mut().next()
        {
            *endpoint = reached.unwrap_or_else(|| self.configured_endpoint.clone());
        }
        let primary = roster
            .nodes
            .iter()
            .find(|node| node.role == ClusterNodeRole::Leader)
            .map(|node| node.replica_id)
            .filter(|id| wanted.contains_key(id));
        let adopt = self.bootstrap_replica(&wanted, clustered).await?;

        let mut retired = Vec::new();
        let mut table = self.table();
        if table.find(via).is_none() {
            // A disconnect ran during the read.
            return Err(IggyError::Disconnected);
        }
        table.slots.retain(|id, slot| {
            let kept = wanted.get(id) == Some(&slot.endpoint);
            if !kept {
                if let Some(task) = slot.task.take() {
                    task.abort();
                }
                retired.extend(slot.link.take());
            }
            kept
        });
        if table
            .ipc_replica
            .is_some_and(|id| !table.slots.contains_key(&id))
        {
            // The replacement can serve on TCP and move to IPC between two
            // observations, before it has a claim of its own.
            table.tcp_link_starts = table.tcp_link_starts.saturating_add(1);
            table.ipc_replica = None;
            self.ipc_released.notify_waiters();
        }
        for (id, endpoint) in &wanted {
            if table.slots.contains_key(id) {
                continue;
            }
            let adopted = match &adopt {
                Some((link, replica)) if replica == id && table.is_bootstrap(link) => {
                    table.retire_bootstrap()
                }
                _ => None,
            };
            let start = adopted.as_ref().map_or(SlotStart::Dial, |ready| {
                SlotStart::Adopt(Arc::clone(&ready.link))
            });
            let task = self.spawn_slot(*id, endpoint.clone(), start);
            let _: Option<Slot> = table.slots.insert(
                *id,
                Slot {
                    endpoint: endpoint.clone(),
                    link: adopted,
                    task: Some(task),
                },
            );
        }
        table.metadata_primary = primary;
        table.clustered |= clustered;
        table.roster = wanted.into_values().collect();
        if primary.is_some_and(|id| table.slots.get(&id).is_some_and(|slot| slot.link.is_some())) {
            retired.extend(table.retire_bootstrap());
        }
        table.remember_retired(&retired);
        drop(table);
        drop(retired);
        Ok(())
    }

    /// The replica that the bootstrap link reaches, told by the address of
    /// its socket. A single replica matches automatically only before the client has seen a cluster. After a shrink its advertised endpoint must match the socket.
    /// The name lookups end at the deadline of the roster read, and a read that
    /// runs out of time fails with `TransientNotAccepted`.
    async fn bootstrap_replica(
        &self,
        wanted: &BTreeMap<u8, String>,
        clustered: bool,
    ) -> Result<Option<(Arc<Link>, u8)>, IggyError> {
        let Some(link) = self
            .table()
            .bootstrap
            .as_ref()
            .map(|bootstrap| Arc::clone(&bootstrap.link.link))
        else {
            return Ok(None);
        };
        if !clustered && wanted.len() == 1 {
            return Ok(wanted.keys().next().map(|id| (link, *id)));
        }
        let peer = link.peer();
        let matched = timeout_at(binary_operation_deadline(), replica_at(peer, wanted))
            .await
            .map_err(|_| IggyError::TransientNotAccepted)?;
        let Some(id) = matched else {
            info!(
                "The bootstrap link reached {peer}, which the client could not match to a \
                 single replica of the roster."
            );
            return Ok(None);
        };
        info!("The bootstrap link reached replica {id} at {peer}.");
        Ok(Some((link, id)))
    }

    fn spawn_slot(self: &Arc<Self>, id: u8, endpoint: String, start: SlotStart) -> AbortHandle {
        tokio::spawn(Arc::clone(self).run_slot(id, endpoint, start)).abort_handle()
    }

    /// Restarts each slot without a link using its initial reconnect jitter.
    fn restart_down_slots(self: &Arc<Self>, table: &mut Table) {
        for (id, slot) in table
            .slots
            .iter_mut()
            .filter(|(_, slot)| slot.link.is_none())
        {
            if let Some(task) = slot.task.take() {
                task.abort();
            }
            slot.task = Some(self.spawn_slot(*id, slot.endpoint.clone(), SlotStart::Restart));
        }
    }

    /// A new slot dials at once, because requests wait for its link. So does
    /// a slot whose shared memory link closed without an eviction, also with
    /// reconnection off, because it cannot tell a server restart from a fault
    /// of the link. After an eviction the slot follows the rules of a TCP
    /// link: a dial at once would bind the session again and undo the
    /// eviction. Every other dial waits its jitter, including the first
    /// redial after a stable link resets the backoff.
    async fn run_slot(self: Arc<Self>, id: u8, endpoint: String, start: SlotStart) {
        let mut signs_in_at = None;
        let mut signing_in_guard = None;
        let mut retry = 0_u32;
        let mut ipc_failures = 0_u32;
        let (mut adopted, mut jitter) = match start {
            SlotStart::Adopt(link) => (Some(link), true),
            SlotStart::Dial => (None, false),
            SlotStart::Restart => (None, true),
        };
        loop {
            let link = if let Some(link) = adopted.take() {
                link
            } else {
                if retry > 0 && !self.policy.allows(retry) {
                    break;
                }
                if jitter {
                    sleep(self.policy.pause(retry)).await;
                }
                jitter = true;
                if let Some(link) = self
                    .open(id, &endpoint, &mut signs_in_at, &mut signing_in_guard)
                    .await
                {
                    link
                } else {
                    retry = retry.saturating_add(1);
                    continue;
                }
            };
            let (link, served, ended) = self
                .serve(id, link, ipc_failures < IPC_MAX_LINK_FAILURES, &mut retry)
                .await;
            let runs = self.slot_down(id, &link);
            if runs
                && let Link::Mux(mux) = link.as_ref()
                && matches!(mux.transport(), Transport::SharedMemory)
                && !mux.evicted()
            {
                // A stable link ends an outage, as a stable TCP link does. A
                // short one says nothing about the TCP path, so neither it nor
                // the dial below adds to `retry`. With a `reestablish_after`
                // of zero every link is stable, and a server that closes each
                // link right after the move gets a dial and a move at once,
                // with no end. So a link is stable only after the backoff
                // base too. A new session closes the links of the other
                // replicas with no fault of theirs, so that close does not
                // count.
                if served >= self.policy.reestablish_after.max(self.policy.interval) {
                    retry = 0;
                    ipc_failures = 0;
                } else if matches!(ended, HoldEnd::LinkClosed) {
                    ipc_failures = ipc_failures.saturating_add(1);
                }
                if ipc_failures == IPC_MAX_LINK_FAILURES {
                    warn!(
                        "The shared memory link to replica {id} closed {IPC_MAX_LINK_FAILURES} times in a row, so the replica stays on TCP until its connection restarts, for example after disconnect() and connect()."
                    );
                }
                match self
                    .open(id, &endpoint, &mut signs_in_at, &mut signing_in_guard)
                    .await
                {
                    Some(tcp) => adopted = Some(tcp),
                    None if self.policy.enabled => {}
                    None => break,
                }
                continue;
            }
            if !self.policy.enabled {
                break;
            }
            retry = if served >= self.policy.reestablish_after {
                0
            } else {
                retry.saturating_add(1)
            };
        }
        drop(signing_in_guard);
        self.slot_stopped(id);
    }

    /// Dials replica `id` and binds the session there. If the bind finds the
    /// session gone and this task resets it, this task signs in on its new
    /// link, and it owes that sign-in until one succeeds.
    async fn open<'a>(
        &'a self,
        id: u8,
        endpoint: &str,
        signs_in_at: &mut Option<u64>,
        signing_in_guard: &mut Option<SigningInGuard<'a>>,
    ) -> Option<Arc<Link>> {
        let owed = *signs_in_at;
        // An extra link has no use without a session.
        let mut epochs = self.session.subscribe_epoch();
        let _: watch::Ref<'_, SessionEpoch> = epochs
            .wait_for(|epoch| epoch.bound || Some(epoch.fence) == owed)
            .await
            .ok()?;
        let _permit = self.dial_permits.acquire().await.ok()?;
        let link = match self.dialer.dial(endpoint).await {
            Ok(link) => Arc::new(link),
            Err(error) => {
                *signing_in_guard = None;
                warn!("Failed to connect to replica {id} at {endpoint}: {error}");
                return None;
            }
        };
        let epoch = self.session.epoch();
        if epoch.bound {
            let error = match self.bind_session(&link).await {
                Ok(()) => {
                    *signs_in_at = None;
                    *signing_in_guard = None;
                    return self.install(id, link, Some(epoch.fence));
                }
                Err(error) => error,
            };
            let reset = if session_lost(&error) {
                self.session
                    .reset_if_fence(epoch.fence, true)
                    .ok()
                    .flatten()
            } else {
                None
            };
            let Some(fence) = reset else {
                *signs_in_at = None;
                *signing_in_guard = None;
                warn!("Failed to bind the session on replica {id} at {endpoint}: {error}");
                link.close();
                return None;
            };
            warn!("The session ended ({error}). Replica {id} signs in again.");
            *signs_in_at = Some(fence);
        } else if *signs_in_at != Some(epoch.fence) {
            *signs_in_at = None;
            *signing_in_guard = None;
            link.close();
            return None;
        }
        let _: &mut SigningInGuard<'a> =
            signing_in_guard.get_or_insert_with(|| SigningInGuard::new(self));
        let Some(link) = self.install(id, link, None) else {
            *signs_in_at = None;
            *signing_in_guard = None;
            return None;
        };
        match self.sign_in(&link).await {
            Err(failure) if failure.link_lost => link.close(),
            _ => {
                *signs_in_at = None;
                *signing_in_guard = None;
            }
        }
        Some(link)
    }

    /// Makes `link` the link of slot `id`, while this task still runs the
    /// slot and no reset replaced the session that the link carries.
    fn install(&self, id: u8, link: Arc<Link>, bound_fence: Option<u64>) -> Option<Arc<Link>> {
        let current = bound_fence.is_none_or(|fence| fence == self.session.fence());
        let mut table = self.table();
        let first = table.ready_count() == 0;
        let Some(slot) = table.own_slot(id).filter(|_| current) else {
            drop(table);
            link.close();
            return None;
        };
        let previous = slot.link.replace(ReadyLink {
            link: Arc::clone(&link),
            bound_fence,
        });
        let peer = link.peer();
        let replicas = table.replicas_linked_to(peer);
        if matches!(link.transport(), Transport::SharedMemory) {
            table.ipc_replica = Some(id);
        }
        table.count_slot_tcp_start(id, &link);
        let retired = if table.metadata_primary == Some(id) {
            table.retire_bootstrap()
        } else {
            None
        };
        table.remember_retired(previous.iter().chain(&retired));
        if first {
            self.publish(DiagnosticEvent::Connected);
            // After every link closed, a link that binds the session again
            // resumes it, as a sweep does.
            if bound_fence.is_some() && table.state == ClientState::Authenticated {
                self.publish(DiagnosticEvent::SignedIn);
            }
        }
        drop(table);
        drop(retired);
        self.wake_requests();
        info!("The {} link to replica {id} is ready.", link.transport());
        // No reply names the replica that answered, so the link stays. Which
        // of these links reached its own replica is unknown, and refusing the
        // newest one could keep the right replica down.
        if replicas.len() > 1 {
            warn!(
                "The links to replicas {replicas:?} reach one address, {peer}. Unless a proxy \
                 there routes each link to its own node, one node answers for all of them, and \
                 the requests for all but one reach the wrong replica."
            );
        }
        Some(link)
    }

    /// Wakes the requests that wait for a link.
    fn wake_requests(&self) {
        self.ready_links.send_replace(());
    }

    /// Returns false when this task no longer runs slot `id`, as after a
    /// disconnect. The task then ends at its next await without a dial.
    fn slot_down(&self, id: u8, link: &Arc<Link>) -> bool {
        let mut table = self.table();
        let Some(slot) = table.own_slot(id) else {
            return false;
        };
        if !slot
            .link
            .as_ref()
            .is_some_and(|ready| Arc::ptr_eq(&ready.link, link))
        {
            return true;
        }
        slot.link = None;
        if table.ready_count() == 0 {
            self.publish(DiagnosticEvent::Disconnected);
        }
        drop(table);
        warn!("The link to replica {id} closed.");
        true
    }

    fn slot_stopped(&self, id: u8) {
        let mut table = self.table();
        let Some(slot) = table.own_slot(id) else {
            return;
        };
        slot.task = None;
        // Subscribers read the state on each event, and the Disconnected of
        // the last close came while a slot still tried again. Only this one
        // shows that the client stopped.
        if table.settle() {
            self.publish(DiagnosticEvent::Disconnected);
        }
        drop(table);
        warn!("Replica {id} stays down until a keepalive or a connect restarts it.");
    }

    /// Holds `link` until it closes, and on the way, if `upgrade`, moves the
    /// slot from a TCP link to a shared memory link. Returns the link that
    /// closed, how long it served and why its hold ended.
    async fn serve(
        &self,
        id: u8,
        link: Arc<Link>,
        upgrade: bool,
        retry: &mut u32,
    ) -> (Arc<Link>, Duration, HoldEnd) {
        let up_since = Instant::now();
        let upgraded = tokio::select! {
            biased;
            ended = self.hold(&link) => return (link, up_since.elapsed(), ended),
            Some(upgraded) = self.upgrade(id, &link), if upgrade => upgraded,
        };
        if up_since.elapsed() >= self.policy.reestablish_after {
            *retry = 0;
        }
        // The requests in flight on the TCP link still get their replies, and
        // the link closes when the last of them drops it. A hold must not see
        // it again: the table no longer has it, so a hold would close it.
        drop(link);
        let upgraded_since = Instant::now();
        let ended = self.hold(&upgraded).await;
        (upgraded, upgraded_since.elapsed(), ended)
    }

    /// Moves slot `id` from `tcp` to a shared memory link while `tcp` carries
    /// the bound session, and returns the installed link. `None` when no later
    /// attempt on `tcp` can pass, as when the server has no shared memory
    /// link. While another slot holds the claim of [`Table::ipc_replica`],
    /// it waits until a roster read releases it. It never signs in and never
    /// resets the session.
    async fn upgrade(&self, id: u8, tcp: &Arc<Link>) -> Option<Arc<Link>> {
        if !self.dialer.offers_ipc() {
            return None;
        }
        let Transport::Tcp { peer } = tcp.transport() else {
            return None;
        };
        let mut epochs = self.session.subscribe_epoch();
        loop {
            let epoch = *epochs.borrow_and_update();
            if !epoch.bound || self.bound_fence(tcp) != Some(epoch.fence) {
                epochs.changed().await.ok()?;
                continue;
            }
            // Logout invalidates the key request, the handshake and the bind.
            // The same TCP socket can carry the next session.
            tokio::select! {
                biased;
                changed = epochs.wait_for(|current| current.fence != epoch.fence) => {
                    if changed.is_err() {
                        return None;
                    }
                }
                result = self.upgrade_bound(id, tcp, peer, epoch.fence) => {
                    if result.is_some() || self.session.fence() == epoch.fence {
                        return result;
                    }
                }
            }
        }
    }

    async fn upgrade_bound(
        &self,
        id: u8,
        tcp: &Link,
        peer: SocketAddr,
        fence: u64,
    ) -> Option<Arc<Link>> {
        loop {
            // Asked before the turn, so a slow server holds back no other slot.
            let (key, connection_id) = match self.ipc_key(tcp).await {
                Ok(Some(key)) => key,
                Ok(None) => {
                    info!("Replica {id} stays on TCP: the server has no shared memory link");
                    return None;
                }
                Err(IggyError::InvalidFormat) => {
                    warn!("Replica {id} stays on TCP: invalid shared memory key reply");
                    return None;
                }
                Err(error) => {
                    debug!(
                        "Replica {id} asks for the shared memory key again in {IPC_RETRY_INTERVAL:?}: {error}"
                    );
                    sleep(IPC_RETRY_INTERVAL).await;
                    continue;
                }
            };
            // Registered before the look at the claim, so a release between
            // the look and the wait still wakes this slot.
            let mut released = pin!(self.ipc_released.notified());
            let _: bool = released.as_mut().enable();
            let turn = self.ipc_turn.acquire().await.ok()?;
            if self
                .table()
                .ipc_replica
                .is_some_and(|claimed| claimed != id)
            {
                drop(turn);
                released.await;
                continue;
            }
            let client_id = self.session.identity().ok()?.client_id;
            let target = UpgradeTarget {
                key: &key,
                connection_id,
                server_addr: peer,
                client_id,
            };
            match self.dialer.upgrade(&target).await {
                Upgrade::Link(link) => {
                    let link = Arc::new(link);
                    match self.bind_session(&link).await {
                        Ok(()) => {
                            if let Some(link) = self.install(id, link, Some(fence)) {
                                return Some(link);
                            }
                        }
                        Err(error) if session_lost(&error) => {
                            link.close();
                            warn!(
                                "The shared memory link to replica {id} cannot bind the session, so the replica stays on TCP: {error}"
                            );
                            return None;
                        }
                        Err(error) => {
                            link.close();
                            warn!(
                                "Failed to bind the session on the shared memory link to replica {id}: {error}"
                            );
                        }
                    }
                }
                Upgrade::StayOnTcp(reason) => {
                    info!("Replica {id} stays on TCP: {reason}");
                    return None;
                }
                Upgrade::Retry(reason) => debug!(
                    "Replica {id} asks for a shared memory link again in {IPC_RETRY_INTERVAL:?}: {reason}"
                ),
            }
            drop(turn);
            sleep(IPC_RETRY_INTERVAL).await;
        }
    }

    /// The key of the shared memory link of the server behind `tcp`. `None`
    /// when the server has the link off, or when its release has no such
    /// link and refuses the request as [`IggyError::InvalidCommand`].
    async fn ipc_key(&self, tcp: &Link) -> Result<Option<(String, u128)>, IggyError> {
        let deadline = Instant::now() + OPERATION_TIMEOUT;
        match exchange(&self.session, tcp, GET_IPC_KEY_CODE, Bytes::new(), deadline).await {
            Ok(key) if key.is_empty() => Ok(None),
            Ok(reply) => {
                let (key, id) = std::str::from_utf8(&reply)
                    .ok()
                    .and_then(|value| value.rsplit_once(':'))
                    .filter(|(key, id)| !key.is_empty() && id.len() == 2 * size_of::<u128>())
                    .ok_or(IggyError::InvalidFormat)?;
                let connection_id =
                    u128::from_str_radix(id, 16).map_err(|_| IggyError::InvalidFormat)?;
                Ok(Some((key.to_owned(), connection_id)))
            }
            Err(IggyError::InvalidCommand) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Waits until `link` closes. When a sign-in binds a new session, a link
    /// that carries an older one closes here: the server keeps that link
    /// bound to the old session. Returns why the wait ended.
    async fn hold(&self, link: &Arc<Link>) -> HoldEnd {
        let mut epochs = self.session.subscribe_epoch();
        loop {
            let epoch = *epochs.borrow_and_update();
            if epoch.bound && self.bound_fence(link) != Some(epoch.fence) {
                link.close();
                return HoldEnd::SessionChanged;
            }
            tokio::select! {
                () = link.closed() => return HoldEnd::LinkClosed,
                changed = epochs.changed() => {
                    if changed.is_err() {
                        return HoldEnd::LinkClosed;
                    }
                }
            }
        }
    }

    fn bound_fence(&self, link: &Arc<Link>) -> Option<u64> {
        self.table().find(link).and_then(|ready| ready.bound_fence)
    }

    fn mark_bound(&self, link: &Arc<Link>, fence: u64) {
        let mut table = self.table();
        let Some(ready) = table.find_mut(link) else {
            return;
        };
        ready.bound_fence = Some(fence);
        drop(table);
        self.wake_requests();
    }

    /// Sets the state for a sign-in on `link`, unless a disconnect or a
    /// roster change took the link away.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "events go out under the table lock, so they keep the order of the table changes"
    )]
    fn set_state_on(&self, link: &Arc<Link>, state: ClientState) {
        let signing_in_again =
            state == ClientState::Authenticating && self.session.epoch().sign_in_owed;
        let mut table = self.table();
        if table.find(link).is_some() {
            table.state = state;
            if signing_in_again {
                self.publish(DiagnosticEvent::SignedOut);
            }
        }
    }
}

impl Table {
    fn primary_link(&self, epoch: SessionEpoch) -> Option<&ReadyLink> {
        self.metadata_primary
            .and_then(|id| self.slots.get(&id))
            .and_then(|slot| slot.link.as_ref())
            .filter(|ready| serves(ready, epoch))
            .or_else(|| self.bootstrap.as_ref().map(|bootstrap| &bootstrap.link))
    }

    fn links(&self) -> impl Iterator<Item = &ReadyLink> {
        self.slots
            .values()
            .filter_map(|slot| slot.link.as_ref())
            .chain(self.bootstrap.iter().map(|bootstrap| &bootstrap.link))
    }

    fn find(&self, link: &Arc<Link>) -> Option<&ReadyLink> {
        self.links().find(|ready| Arc::ptr_eq(&ready.link, link))
    }

    fn find_mut(&mut self, link: &Arc<Link>) -> Option<&mut ReadyLink> {
        self.slots
            .values_mut()
            .filter_map(|slot| slot.link.as_mut())
            .chain(
                self.bootstrap
                    .iter_mut()
                    .map(|bootstrap| &mut bootstrap.link),
            )
            .find(|ready| Arc::ptr_eq(&ready.link, link))
    }

    fn ready_count(&self) -> usize {
        self.links().count()
    }

    /// The replicas whose links reach `peer`, in id order. The bootstrap link
    /// does not count: a slot dials its own link to the node that the
    /// bootstrap link reached when the roster did not tell its replica.
    fn replicas_linked_to(&self, peer: SocketAddr) -> Vec<u8> {
        self.slots
            .iter()
            .filter(|(_, slot)| {
                slot.link
                    .as_ref()
                    .is_some_and(|ready| is_same_socket(ready.link.peer(), peer))
            })
            .map(|(id, _)| *id)
            .collect()
    }

    const fn count_tcp_start(&mut self, link: &Link) {
        if matches!(link.transport(), Transport::Tcp { .. }) {
            self.tcp_link_starts = self.tcp_link_starts.saturating_add(1);
        }
    }

    /// Counts the TCP link that slot `id` installs, if `id` holds the claim
    /// on the shared memory link.
    fn count_slot_tcp_start(&mut self, id: u8, link: &Link) {
        if self.ipc_replica == Some(id) && matches!(link.transport(), Transport::Tcp { .. }) {
            self.tcp_link_starts = self.tcp_link_starts.saturating_add(1);
        }
    }

    /// The endpoint that reached the node of the one-node roster `wanted`:
    /// that of the bootstrap link, else the one its slot already has.
    fn reached_endpoint(&self, wanted: &BTreeMap<u8, String>) -> Option<String> {
        self.bootstrap
            .as_ref()
            .map(|bootstrap| &bootstrap.endpoint)
            .or_else(|| {
                let id = wanted.keys().next()?;
                self.slots.get(id).map(|slot| &slot.endpoint)
            })
            .cloned()
    }

    fn is_bootstrap(&self, link: &Arc<Link>) -> bool {
        self.bootstrap
            .as_ref()
            .is_some_and(|bootstrap| Arc::ptr_eq(&bootstrap.link.link, link))
    }

    fn retire_bootstrap(&mut self) -> Option<ReadyLink> {
        let bootstrap = self.bootstrap.take()?;
        if let Some(watcher) = bootstrap.watcher {
            watcher.abort();
        }
        Some(bootstrap.link)
    }

    /// Keeps a weak reference to each of `links`, which left the table, and
    /// forgets the retired links that nothing holds now. Each of `links`
    /// closes after [`RETIRED_LINK_LIFETIME`].
    fn remember_retired<'a>(&mut self, links: impl IntoIterator<Item = &'a ReadyLink>) {
        self.retired
            .retain(|retired| retired.link.strong_count() > 0);
        for ready in links {
            let link = Arc::downgrade(&ready.link);
            let timer = tokio::spawn(close_when_expired(Weak::clone(&link))).abort_handle();
            self.retired.push(RetiredLink { link, timer });
        }
    }

    /// Aborts every task and empties the table, but keeps the state and the
    /// roster. Returns the links, with the retired ones that something still
    /// holds, for the caller to close.
    fn clear(&mut self) -> Vec<Arc<Link>> {
        self.metadata_primary = None;
        self.ipc_replica = None;
        let slots = std::mem::take(&mut self.slots)
            .into_values()
            .filter_map(|slot| {
                if let Some(task) = slot.task {
                    task.abort();
                }
                slot.link
            });
        slots
            .chain(self.retire_bootstrap())
            .map(|ready| ready.link)
            .chain(
                self.retired
                    .drain(..)
                    .filter_map(|retired| retired.link.upgrade()),
            )
            .collect()
    }

    /// The slot `id`, while the current task runs it.
    fn own_slot(&mut self, id: u8) -> Option<&mut Slot> {
        let current = tokio::task::try_id()?;
        self.slots
            .get_mut(&id)
            .filter(|slot| slot.task.as_ref().is_some_and(|task| task.id() == current))
    }

    /// Without a link and without a slot task that tries again, only a
    /// keepalive or a connect brings the client back, so it counts as
    /// disconnected. Returns whether this changed the state.
    fn settle(&mut self) -> bool {
        let retrying = self.slots.values().any(|slot| slot.task.is_some());
        let stopped = self.ready_count() == 0
            && !retrying
            && matches!(
                self.state,
                ClientState::Connected | ClientState::Authenticating | ClientState::Authenticated
            );
        if stopped {
            self.state = ClientState::Disconnected;
        }
        stopped
    }
}

/// Closes the retired `link` after [`RETIRED_LINK_LIFETIME`], if something
/// still holds it.
async fn close_when_expired(link: Weak<Link>) {
    let closed = match link.upgrade().as_deref() {
        Some(Link::Mux(mux)) => mux.closed().left_future(),
        Some(Link::Quic(_)) => std::future::pending().right_future(),
        None => return,
    };
    if tokio::time::timeout(RETIRED_LINK_LIFETIME, closed)
        .await
        .is_err()
        && let Some(link) = link.upgrade()
    {
        link.close();
    }
}

enum RegisterError {
    UserMismatch { expected: u32, returned: u32 },
    Other(IggyError),
}

struct SigningInGuard<'a> {
    shared: &'a LinksShared,
}

impl<'a> SigningInGuard<'a> {
    fn new(shared: &'a LinksShared) -> Self {
        shared.table().signing_in_slots += 1;
        Self { shared }
    }
}

impl Drop for SigningInGuard<'_> {
    fn drop(&mut self) {
        let mut table = self.shared.table();
        table.signing_in_slots = table.signing_in_slots.saturating_sub(1);
    }
}

/// While a session is bound, only a link that carries it serves requests.
/// Without one, every link does, for example for the next sign-in.
fn serves(ready: &ReadyLink, epoch: SessionEpoch) -> bool {
    !epoch.bound || ready.bound_fence == Some(epoch.fence)
}

/// Whether a sweep used up its sign-in deadline.
fn passed(sign_in_deadline: Option<Instant>) -> bool {
    sign_in_deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

/// The end of the turn of an endpoint in a sweep that `sweep_deadline` bounds. While `followers`
/// endpoints come after it in the pass, the turn gets an even share of the time left, at most
/// [`ENDPOINT_SIGN_IN_TIMEOUT`]. Endpoints that accept and never answer then cannot use up the
/// time of a healthy endpoint later in the pass.
fn endpoint_deadline(sweep_deadline: Instant, followers: usize) -> Instant {
    if followers == 0 {
        return sweep_deadline;
    }
    let now = Instant::now();
    let share = sweep_deadline.saturating_duration_since(now)
        / u32::try_from(followers + 1).unwrap_or(u32::MAX);
    now + share.min(ENDPOINT_SIGN_IN_TIMEOUT)
}

/// Whether a sweep can go on in `state`. A disconnect or a shutdown ends it.
const fn sweeping(state: ClientState) -> Result<(), IggyError> {
    match state {
        ClientState::Connecting => Ok(()),
        ClientState::Shutdown => Err(IggyError::ClientShutdown),
        ClientState::Disconnected
        | ClientState::Connected
        | ClientState::Authenticating
        | ClientState::Authenticated => Err(IggyError::Disconnected),
    }
}

/// Whether a bind failed because the server no longer knows the session.
/// `StaleClient` is left out because no server path answers a `BindSession` with it.
const fn session_lost(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::Unauthenticated | IggyError::TransientNotCommitted
    )
}

/// Whether the server rejected the credentials of a sign-in for good, so a
/// replay gets the same answer.
const fn rejects_credentials(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::InvalidCredentials
            | IggyError::InvalidUsername
            | IggyError::InvalidPassword
            | IggyError::InvalidPersonalAccessToken
            | IggyError::PersonalAccessTokenExpired(..)
            | IggyError::UserInactive
            | IggyError::Unauthenticated
            | IggyError::InvalidFormat
    )
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod sign_in_deadline_tests;

#[cfg(test)]
mod sweep_failover_tests;

#[cfg(test)]
#[expect(
    unused_results,
    clippy::significant_drop_tightening,
    reason = "test code discards the results that it does not assert on and holds guards until its last check"
)]
mod tests;

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod upgrade_tests;
