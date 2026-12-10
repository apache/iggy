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
    pause_before_retry,
};
use crate::SDK_VERSION;
use crate::session_owner::{SessionEpoch, SessionOwner};
use async_broadcast::{Receiver, Sender};
use futures::{FutureExt, future::join_all};
use iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN;
use iggy_binary_protocol::codec::{WireDecode, WireEncode};
use iggy_binary_protocol::codes::{BIND_SESSION_CODE, GET_CLUSTER_METADATA_CODE, PING_CODE};
use iggy_binary_protocol::requests::system::{
    BindSessionRequest, GetClusterMetadataRequest, PingRequest, SessionIdentity,
};
use iggy_binary_protocol::responses::system::ClusterMetadataResponse;
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::version::server_protocol;
use iggy_common::{
    ClientState, ClusterMetadata, ClusterNodeRole, Credentials, DiagnosticEvent, IggyError,
    MAX_DEFERRED_POLL_TIMEOUT_US, QuicClientReconnectionConfig, TcpClientReconnectionConfig,
    WebSocketClientReconnectionConfig, decode_session_binding, sign_in_request,
};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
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
    configured_endpoint: String,
    policy: ReconnectPolicy,
    session: Arc<SessionOwner>,
    /// Never held across an await. The epoch of the session is read before
    /// this lock, never under it.
    table: Mutex<Table>,
    dial_permits: Semaphore,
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
    /// The cluster name of the last roster, which names the shared memory
    /// link of each replica.
    cluster_name: String,
    /// The links that left the table while requests can still hold them.
    /// [`Self::clear`] returns the live ones, so a disconnect closes them.
    retired: Vec<RetiredLink>,
    /// The TCP links that started to serve: a slot link at its install, and
    /// the bootstrap link of a sweep.
    tcp_link_starts: u64,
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
        let table = Table {
            state: ClientState::Disconnected,
            shutdown_complete: false,
            slots: BTreeMap::new(),
            bootstrap: None,
            metadata_primary: None,
            roster: Vec::new(),
            clustered: false,
            cluster_name: String::new(),
            retired: Vec::new(),
            tcp_link_starts: 0,
        };
        Self {
            shared: Arc::new(LinksShared {
                dialer,
                configured_endpoint,
                policy,
                session,
                table: Mutex::new(table),
                dial_permits: Semaphore::new(MAX_CONCURRENT_DIALS),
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
    /// link restarts with its initial reconnect jitter.
    pub(crate) async fn connect(&self) -> Result<(), IggyError> {
        let shared = &self.shared;
        let disconnected = shared.table().state == ClientState::Disconnected;
        if disconnected {
            shared.coordinator.wait_until_inactive().await;
        }
        shared
            .coordinator
            .run(|abandoned| shared.sweep_in(shared.session.epoch().lineage, abandoned, true))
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
                .run(|abandoned| {
                    owner = true;
                    shared.sweep_in(lineage, abandoned, false)
                })
                .await;
            if owner {
                return result;
            }
        }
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
            let table = self.shared.table();
            self.shared.keepalive_restarts(epoch)
                && (table.state == ClientState::Disconnected
                    || self.shared.coordinator.is_abandoned()
                    || table.slots.values().any(|slot| slot.task.is_none()))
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

    /// Whether the roster names at least one replica, every replica has a
    /// link that serves the session over shared memory, and no bootstrap link
    /// is left. A bootstrap link never moves, and it carries the requests to
    /// the metadata primary while no slot link does.
    #[cfg(any(test, feature = "ipc"))]
    pub(crate) fn uses_ipc(&self) -> bool {
        let epoch = self.shared.session.epoch();
        let table = self.shared.table();
        // A pattern, not `==`: an expression would construct the variant, and
        // its `expect(dead_code)` must hold in a build without the link.
        table.bootstrap.is_none()
            && !table.slots.is_empty()
            && table.slots.values().all(|slot| {
                slot.link.as_ref().is_some_and(|ready| {
                    serves(ready, epoch)
                        && matches!(ready.link.transport(), Transport::SharedMemory)
                })
            })
    }

    /// The TCP links that started to serve since the links were created. A
    /// slot whose shared memory link closed serves on a new TCP link until
    /// it moves again, and so does a replica that a new roster names.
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
        registered: &LoginRegisterResponse,
        declared: u32,
    ) -> Result<(), IggyError> {
        self.shared
            .bind_registered(link, fence, registered, declared)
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
        links.iter().for_each(|link| link.close());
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
        tokio::select! {
            biased;
            _ = epoch.wait_for(|epoch| epoch.lineage != lineage) => {
                self.disconnect();
                Err(IggyError::Unauthenticated)
            }
            result = self.sweep(abandoned, automatic_sign_in) => result,
        }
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
        let (candidates, stopped) = {
            let epoch = self.session.epoch();
            let mut table = self.table();
            match table.state {
                ClientState::Shutdown => return Err(IggyError::ClientShutdown),
                ClientState::Connected
                | ClientState::Authenticating
                | ClientState::Authenticated => {
                    if epoch.bound
                        || (!epoch.sign_in_owed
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
                    // owed sign-in has no caller.
                }
                ClientState::Disconnected | ClientState::Connecting => {}
            }
            table.state = ClientState::Connecting;
            (self.candidates(&table.roster), table.clear())
        };
        for link in &stopped {
            link.close();
        }

        let mut pass = 0;
        loop {
            let mut config_fault = None;
            let mut sign_in_failure = None;
            for endpoint in &candidates {
                match self.try_endpoint(endpoint, automatic_sign_in).await {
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
                None if !self.policy.allows(pass) => {
                    Some(sign_in_failure.unwrap_or(IggyError::CannotEstablishConnection))
                }
                None => None,
            };
            if let Some(error) = failure {
                self.fail_sweep();
                return Err(error);
            }
            self.pause_before_pass(pass).await?;
        }
    }

    /// Waits out the pause before the next pass, or less when a disconnect or
    /// a shutdown stops the sweep. Returns `Err` at once when the sweep is
    /// already stopped. A stop during the pause leaves the next check, at the
    /// start of `try_endpoint`, to end the sweep.
    async fn pause_before_pass(&self, pass: u32) -> Result<(), IggyError> {
        // notify_waiters also reaches an unpolled future created here, which
        // closes the gap between the state read and the start of the wait.
        let stop = self.sweep_stop.notified();
        sweeping(self.table().state)?;
        let pause = self.policy.pause(pass);
        info!("No endpoint signed in. Pass {pass} starts in {pause:?}.");
        tokio::select! {
            () = sleep(pause) => {}
            () = stop => {}
        }
        Ok(())
    }

    /// The configured endpoint, then the endpoints of the last roster, each
    /// spelling once. Spellings need no name lookup, which can stall a sweep.
    fn candidates(&self, roster: &[String]) -> Vec<String> {
        let mut candidates = vec![self.configured_endpoint.clone()];
        for endpoint in roster {
            if !candidates
                .iter()
                .any(|known| is_same_spelling(known, endpoint))
            {
                candidates.push(endpoint.clone());
            }
        }
        candidates
    }

    async fn try_endpoint(
        self: &Arc<Self>,
        endpoint: &str,
        automatic_sign_in: bool,
    ) -> Result<(), Attempt> {
        sweeping(self.table().state).map_err(Attempt::Failed)?;
        info!("Connecting to {endpoint}...");
        let dialed = match self.dial_permits.acquire().await {
            Ok(_permit) => self.dialer.dial(endpoint).await,
            Err(_) => Err(IggyError::CannotEstablishConnection),
        };
        let link = match dialed {
            Ok(link) => Arc::new(link),
            Err(IggyError::CannotEstablishConnection) => return Err(Attempt::EndpointFailed),
            Err(error) => return Err(Attempt::ConfigFault(error)),
        };
        if let Err(error) = self.install_bootstrap(endpoint, &link) {
            link.close();
            return Err(Attempt::Failed(error));
        }
        self.publish(DiagnosticEvent::Connected);
        info!("Connected to {endpoint}.");

        if !self.session.epoch().bound {
            self.session.record_protocol(IGGY_PROTOCOL_VERSION_MIN);
        }
        if let Err(failure) = self.resume_or_sign_in(&link, automatic_sign_in).await {
            if failure.link_lost {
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
            && let Err(error) = self.refresh_roster(&link).await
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
    fn install_bootstrap(&self, endpoint: &str, link: &Arc<Link>) -> Result<(), IggyError> {
        let mut table = self.table();
        sweeping(table.state)?;
        table.bootstrap = Some(Bootstrap {
            endpoint: endpoint.to_owned(),
            link: ReadyLink {
                link: Arc::clone(link),
                bound_fence: None,
            },
            watcher: None,
        });
        table.count_tcp_start(link);
        table.state = ClientState::Connected;
        Ok(())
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
            shared.hold(&link).await;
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
                    self.mark_bound(link, epoch.fence);
                    self.set_state_on(link, ClientState::Authenticated);
                    self.publish(DiagnosticEvent::SignedIn);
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
            let Some(credentials) = self.session.sign_in_credentials() else {
                info!("No credentials to sign in with.");
                return Ok(());
            };
            self.set_state_on(link, ClientState::Authenticating);
            let error = match self.register(link, &credentials).await {
                Ok(user_id) => {
                    self.finish_sign_in(link, started.fence, user_id)?;
                    info!("Signed in.");
                    return Ok(());
                }
                Err(error) => error,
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
            Err(IggyError::Disconnected.into())
        }
    }

    /// Registers a new session on `link` and binds it. A Register that the
    /// server did not commit or did not admit goes again with the same client
    /// id, so it registers one session.
    async fn register(
        &self,
        link: &Arc<Link>,
        credentials: &Credentials,
    ) -> Result<u32, IggyError> {
        let fence = self.session.fence();
        let info = self.session.sdk_version_info(SDK_VERSION)?;
        let declared = info.protocol_version;
        let (code, body) = sign_in_request(credentials, info, self.session.bind_secret()?)?;
        let deadline = Instant::now() + OPERATION_TIMEOUT;
        let mut retry = 0_u32;
        let reply = loop {
            let error = match exchange(&self.session, link, code, body.clone(), deadline).await {
                Ok(reply) => break reply,
                Err(error) => error,
            };
            if !matches!(
                error,
                IggyError::TransientNotCommitted | IggyError::TransientNotAccepted
            ) || !pause_before_retry(retry, deadline, rand::random()).await
            {
                return Err(error);
            }
            retry = retry.saturating_add(1);
        };
        let registered =
            LoginRegisterResponse::decode_from(&reply).map_err(|_| IggyError::InvalidFormat)?;
        self.bind_registered(link, fence, &registered, declared)
            .await?;
        Ok(registered.user_id)
    }

    async fn bind_registered(
        &self,
        link: &Arc<Link>,
        fence: u64,
        registered: &LoginRegisterResponse,
        declared: u32,
    ) -> Result<(), IggyError> {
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
        let _: bool = self
            .session
            .publish_registered(fence, registered.session, version)?;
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
            Instant::now() + BIND_TIMEOUT,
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
            Instant::now() + OPERATION_TIMEOUT,
        )
        .await?;
        let roster =
            ClusterMetadataResponse::decode_from(&reply).map_err(|_| IggyError::InvalidFormat)?;
        self.apply_roster(&ClusterMetadata::try_from(roster)?, link)
            .await
    }

    /// Rebuilds the slots from the roster that `via` carried. A removed
    /// replica or a moved endpoint retires its link, so the requests that
    /// hold it finish first. A one-node roster uses the configured endpoint only until the client has seen a cluster. After a shrink it keeps the advertised endpoint.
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
        // bind address or a container name. Only the configured endpoint is
        // known to reach it.
        let clustered = {
            let table = self.table();
            table.clustered
                || roster.nodes.len() > 1
                || (!table.slots.is_empty()
                    && wanted.keys().any(|id| !table.slots.contains_key(id)))
        };
        if !clustered
            && wanted.len() == 1
            && let Some(endpoint) = wanted.values_mut().next()
        {
            endpoint.clone_from(&self.configured_endpoint);
        }
        let primary = roster
            .nodes
            .iter()
            .find(|node| node.role == ClusterNodeRole::Leader)
            .map(|node| node.replica_id)
            .filter(|id| wanted.contains_key(id));
        let adopt = self.bootstrap_replica(&wanted, clustered).await;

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
        table.cluster_name.clone_from(&roster.name);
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
    async fn bootstrap_replica(
        &self,
        wanted: &BTreeMap<u8, String>,
        clustered: bool,
    ) -> Option<(Arc<Link>, u8)> {
        let link = Arc::clone(&self.table().bootstrap.as_ref()?.link.link);
        if !clustered && wanted.len() == 1 {
            return wanted.keys().next().map(|id| (link, *id));
        }
        let peer = link.peer();
        let Some(id) = replica_at(peer, wanted).await else {
            info!(
                "The bootstrap link reached {peer}, which the client could not match to a \
                 single replica of the roster."
            );
            return None;
        };
        info!("The bootstrap link reached replica {id} at {peer}.");
        Some((link, id))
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
                if let Some(link) = self.open(id, &endpoint, &mut signs_in_at).await {
                    link
                } else {
                    retry = retry.saturating_add(1);
                    continue;
                }
            };
            let (link, served, ended) = self
                .serve(id, link, ipc_failures < IPC_MAX_LINK_FAILURES)
                .await;
            let runs = self.slot_down(id, &link);
            if runs && matches!(link.transport(), Transport::SharedMemory) && !link.evicted() {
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
                match self.open(id, &endpoint, &mut signs_in_at).await {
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
        self.slot_stopped(id);
    }

    /// Dials replica `id` and binds the session there. If the bind finds the
    /// session gone and this task resets it, this task signs in on its new
    /// link, and it owes that sign-in until one succeeds.
    async fn open(
        &self,
        id: u8,
        endpoint: &str,
        signs_in_at: &mut Option<u64>,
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
                warn!("Failed to connect to replica {id} at {endpoint}: {error}");
                return None;
            }
        };
        let epoch = self.session.epoch();
        if epoch.bound {
            let error = match self.bind_session(&link).await {
                Ok(()) => {
                    *signs_in_at = None;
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
                warn!("Failed to bind the session on replica {id} at {endpoint}: {error}");
                link.close();
                return None;
            };
            warn!("The session ended ({error}). Replica {id} signs in again.");
            *signs_in_at = Some(fence);
        } else if *signs_in_at != Some(epoch.fence) {
            link.close();
            return None;
        }
        let link = self.install(id, link, None)?;
        match self.sign_in(&link).await {
            Err(failure) if failure.link_lost => link.close(),
            _ => *signs_in_at = None,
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
        table.count_tcp_start(&link);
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
    ) -> (Arc<Link>, Duration, HoldEnd) {
        let up_since = Instant::now();
        let upgraded = tokio::select! {
            biased;
            ended = self.hold(&link) => return (link, up_since.elapsed(), ended),
            Some(upgraded) = self.upgrade(id, &link), if upgrade => upgraded,
        };
        // The requests in flight on the TCP link still get their replies, and
        // the link closes when the last of them drops it. A hold must not see
        // it again: the table no longer has it, so a hold would close it.
        drop(link);
        let up_since = Instant::now();
        let ended = self.hold(&upgraded).await;
        (upgraded, up_since.elapsed(), ended)
    }

    /// Moves slot `id` from `tcp` to a shared memory link while `tcp` carries
    /// the bound session, and returns the installed link. `None` when no later
    /// attempt on `tcp` can pass. It never signs in and never resets the
    /// session.
    async fn upgrade(&self, id: u8, tcp: &Arc<Link>) -> Option<Arc<Link>> {
        let ipc_name = self.dialer.ipc_name()?;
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
            let client_id = self.session.identity().ok()?.client_id;
            let cluster_name = self.table().cluster_name.clone();
            let target = UpgradeTarget {
                cluster_name: &cluster_name,
                replica_id: id,
                ipc_name,
                server_addr: peer,
                client_id,
            };
            match self.dialer.upgrade(&target).await {
                Upgrade::Link(link) => {
                    let link = Arc::new(link);
                    let epoch = self.session.epoch();
                    match self.bind_session(&link).await {
                        Ok(()) => {
                            if let Some(link) = self.install(id, link, Some(epoch.fence)) {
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
            sleep(IPC_RETRY_INTERVAL).await;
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

    fn count_tcp_start(&mut self, link: &Link) {
        if matches!(link.transport(), Transport::Tcp { .. }) {
            self.tcp_link_starts = self.tcp_link_starts.saturating_add(1);
        }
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
    sleep(RETIRED_LINK_LIFETIME).await;
    if let Some(link) = link.upgrade() {
        link.close();
    }
}

/// While a session is bound, only a link that carries it serves requests.
/// Without one, every link does, for example for the next sign-in.
fn serves(ready: &ReadyLink, epoch: SessionEpoch) -> bool {
    !epoch.bound || ready.bound_fence == Some(epoch.fence)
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
    clippy::significant_drop_tightening,
    reason = "test code discards the results that it does not assert on and holds guards until its last check"
)]
mod tests {
    use super::*;
    use crate::links::dial::DIAL_TIMEOUT;
    use crate::links::fake_cluster::{
        Answer, FakeCluster, INTERVAL, PORT, REESTABLISH_AFTER, TEST_BUDGET, UNANSWERED_CODE,
        connected, endpoint, eventually, ip, links, node, policy,
    };
    use bytes::Bytes;
    use iggy_binary_protocol::codes::LOGIN_REGISTER_CODE;
    use iggy_binary_protocol::version::IGGY_PROTOCOL_VERSION_MIN;
    use std::fmt::Debug;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};

    /// A load balancer in front of the cluster, outside its roster.
    pub(super) const BALANCER: &str = "10.0.9.9:8090";
    /// A name with an address for each replica.
    const CLUSTER_NAME: &str = "cluster.invalid:8090";

    fn slot_endpoints(links: &ReplicaLinks) -> Vec<(u8, String)> {
        links
            .shared
            .table()
            .slots
            .iter()
            .map(|(id, slot)| (*id, slot.endpoint.clone()))
            .collect()
    }

    pub(super) fn slot_task_runs(links: &ReplicaLinks, id: u8) -> bool {
        links.shared.table().slots[&id].task.is_some()
    }

    #[tokio::test(start_paused = true)]
    async fn given_cluster_metadata_when_building_slots_should_key_by_replica_id_and_skip_port_zero()
     {
        let cluster = FakeCluster::new(0);
        *cluster.nodes.lock().unwrap() = vec![
            node(2, &ip(2), PORT, false),
            node(0, &ip(0), PORT, true),
            node(1, &ip(1), 0, false),
        ];
        let links = links(&cluster, &endpoint(0), policy());

        links.connect().await.unwrap();
        eventually("both slots are ready", || links.ready_replicas() == [0, 2]).await;

        assert_eq!(slot_endpoints(&links), [(0, endpoint(0)), (2, endpoint(2))]);
        assert_eq!(
            cluster.dials_to(&format!("{}:0", ip(1))),
            Vec::<Instant>::new()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_duplicate_replica_id_when_building_slots_should_keep_the_previous_table() {
        let cluster = FakeCluster::new(2);
        let links = connected(&cluster, 2).await;
        cluster
            .nodes
            .lock()
            .unwrap()
            .push(node(1, "10.0.0.9", PORT, false));
        let link = links.link(Target::MetadataPrimary).unwrap();

        let refreshed = links.refresh_roster(&link).await;

        assert_eq!(refreshed.unwrap_err(), IggyError::InvalidFormat);
        assert_eq!(slot_endpoints(&links), [(0, endpoint(0)), (1, endpoint(1))]);
        assert_eq!(links.ready_replicas(), [0, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_refused_initial_roster_when_connecting_should_install_managed_slots() {
        let cluster = FakeCluster::new(1);
        cluster.script(
            &endpoint(0),
            GET_CLUSTER_METADATA_CODE,
            [Answer::Refuse(IggyError::TransientNotAccepted)],
        );
        let links = links(&cluster, &endpoint(0), policy());

        links.connect().await.unwrap();

        assert_eq!(links.ready_replicas(), [0]);
        assert!(slot_task_runs(&links, 0));
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_stale_client_reply_to_the_initial_roster_when_connecting_should_sign_in_again()
    {
        let cluster = FakeCluster::new(1);
        cluster.script(
            &endpoint(0),
            GET_CLUSTER_METADATA_CODE,
            [Answer::Refuse(IggyError::StaleClient)],
        );
        let links = links(&cluster, &endpoint(0), policy());

        links.connect().await.unwrap();

        assert_eq!(links.ready_replicas(), [0]);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_single_node_roster_when_its_address_differs_should_adopt_the_bootstrap_link() {
        let cluster = FakeCluster::new(0);
        *cluster.nodes.lock().unwrap() = vec![node(0, "0.0.0.0", PORT, true)];
        let links = links(&cluster, "127.0.0.1:8090", policy());

        links.connect().await.unwrap();
        sleep(RECONNECT_BACKOFF_MAX).await;

        assert_eq!(links.ready_replicas(), [0]);
        assert!(links.shared.table().bootstrap.is_none());
        assert_eq!(cluster.dials.lock().unwrap().len(), 1, "no dial to 0.0.0.0");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_single_node_roster_when_its_link_drops_should_redial_the_configured_endpoint()
    {
        // A port map in front of the node, which advertises an address that
        // the client cannot reach.
        const MAPPED: &str = "127.0.0.1:18090";
        let cluster = FakeCluster::new(1);
        cluster.down.lock().unwrap().insert(endpoint(0));
        let links = links(&cluster, MAPPED, policy());
        links.connect().await.unwrap();

        cluster.drop_connections(MAPPED);
        eventually("the slot redials the configured endpoint", || {
            cluster.dials_to(MAPPED).len() == 2 && links.ready_replicas() == [0]
        })
        .await;
        let link = links.link(Target::Replica(0)).unwrap();
        links.refresh_roster(&link).await.unwrap();

        assert_eq!(cluster.dials_to(&endpoint(0)), Vec::<Instant>::new());
        assert_eq!(slot_endpoints(&links), [(0, MAPPED.to_owned())]);
        assert!(Arc::ptr_eq(&links.link(Target::Replica(0)).unwrap(), &link));
        assert_eq!(links.connection_address(), MAPPED);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_bootstrap_endpoint_outside_the_roster_when_the_primary_slot_is_ready_should_close_the_bootstrap_link()
     {
        let cluster = FakeCluster::new(2);
        let links = links(&cluster, BALANCER, policy());

        links.connect().await.unwrap();
        eventually("the primary slot is ready", || {
            links.ready_replicas().contains(&0)
        })
        .await;

        assert!(links.shared.table().bootstrap.is_none());
        eventually("the balancer connection closes", || {
            cluster.open_connections(BALANCER) == 0
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_name_of_every_replica_when_it_reaches_a_follower_should_adopt_the_link_for_that_follower()
     {
        let cluster = FakeCluster::new(3);
        cluster
            .aliases
            .lock()
            .unwrap()
            .insert(CLUSTER_NAME.to_owned(), endpoint(1));
        let links = links(&cluster, CLUSTER_NAME, policy());

        links.connect().await.unwrap();
        eventually("every slot is ready", || {
            links.ready_replicas() == [0, 1, 2]
        })
        .await;

        assert!(cluster.dials_to(&endpoint(1)).is_empty(), "slot 1 adopted");
        assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
        assert_eq!(cluster.codes(&endpoint(0)), [BIND_SESSION_CODE]);
        let primary = links.link(Target::MetadataPrimary).unwrap();
        assert_eq!(primary.peer().to_string(), endpoint(0));
    }

    #[tokio::test(start_paused = true)]
    async fn given_two_replicas_that_advertise_one_address_when_both_links_are_ready_should_warn_that_they_reach_one_node()
     {
        let cluster = FakeCluster::new(3);
        // Two spellings of one socket reach one node, as two names that
        // resolve to it do, and the roster match needs no name lookup.
        cluster.nodes.lock().unwrap()[0].ip = format!("::ffff:{}", ip(1));
        let warnings = Arc::new(Mutex::new(Vec::new()));
        let _capture = tracing::subscriber::set_default(CaptureWarnings(Arc::clone(&warnings)));
        tracing::callsite::rebuild_interest_cache();
        let links = links(&cluster, &endpoint(1), policy());

        links.connect().await.unwrap();
        eventually("every slot is ready", || {
            links.ready_replicas() == [0, 1, 2]
        })
        .await;

        let reached = |target| {
            let peer = links.link(target).unwrap().peer();
            (peer.ip().to_canonical(), peer.port())
        };
        assert_eq!(
            reached(Target::MetadataPrimary),
            reached(Target::Replica(1))
        );
        let warnings = warnings.lock().unwrap();
        let shared = warnings
            .iter()
            .filter(|warning| warning.starts_with("The links to replicas [0, 1] reach one address"))
            .count();
        assert_eq!(shared, 1, "warnings: {warnings:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn given_extra_links_when_bound_should_send_bind_session_and_never_register() {
        let cluster = FakeCluster::new(3);

        let _links = connected(&cluster, 3).await;

        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert_eq!(cluster.codes(&endpoint(0))[0], LOGIN_REGISTER_CODE);
        for id in 1..3 {
            assert_eq!(cluster.codes(&endpoint(id)), [BIND_SESSION_CODE]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_replica_that_never_answers_a_bind_when_its_deadline_passes_should_redial_and_bind()
     {
        let cluster = FakeCluster::new(2);
        cluster.script(&endpoint(1), BIND_SESSION_CODE, [Answer::Silence]);

        let links = connected(&cluster, 2).await;

        let dials = cluster.dials_to(&endpoint(1));
        let pause = backoff(1, INTERVAL, RECONNECT_BACKOFF_MAX, TEST_JITTER_DRAW);
        assert_eq!(dials.len(), 2);
        assert_eq!(dials[1], dials[0] + BIND_TIMEOUT + pause);
        assert_eq!(
            cluster.codes(&endpoint(1)),
            [BIND_SESSION_CODE, BIND_SESSION_CODE]
        );
        assert_eq!(links.state(), ClientState::Authenticated);
    }

    #[tokio::test(start_paused = true)]
    async fn given_six_silent_replicas_when_dialing_should_keep_four_dials_and_cut_each_at_two_seconds()
     {
        let cluster = FakeCluster::new(7);
        cluster.silent.lock().unwrap().extend((1..7).map(endpoint));
        let links = links(&cluster, &endpoint(0), policy());

        links.connect().await.unwrap();
        sleep(DIAL_TIMEOUT * 3).await;

        let cut_dials = cluster.cut_dials.lock().unwrap().clone();
        assert_eq!(cluster.max_open_dials.load(Ordering::SeqCst), 4);
        assert!(cut_dials.len() >= 6, "every silent replica was dialed");
        assert!(cut_dials.iter().all(|lasted| *lasted == DIAL_TIMEOUT));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_stable_link_when_it_drops_should_jitter_its_first_redial() {
        let cluster = FakeCluster::new(2);
        let links = connected(&cluster, 2).await;
        sleep(REESTABLISH_AFTER).await;

        let dropped_at = Instant::now();
        cluster.drop_connections(&endpoint(1));
        eventually("replica 1 is ready again", || {
            cluster.dials_to(&endpoint(1)).len() == 2 && links.ready_replicas().len() == 2
        })
        .await;

        let delay = backoff(0, INTERVAL, RECONNECT_BACKOFF_MAX, TEST_JITTER_DRAW);
        assert_eq!(cluster.dials_to(&endpoint(1))[1], dropped_at + delay);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_new_client_when_connecting_should_dial_the_bootstrap_without_backoff() {
        let cluster = FakeCluster::new(1);
        let links = links(&cluster, &endpoint(0), policy());
        let started = Instant::now();

        links.connect().await.unwrap();

        assert_eq!(cluster.dials_to(&endpoint(0)), [started]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_new_roster_when_connecting_should_dial_each_replica_at_once() {
        let cluster = FakeCluster::new(3);
        let links = links(&cluster, &endpoint(0), policy());
        let started = Instant::now();

        links.connect().await.unwrap();
        eventually("every replica is ready", || {
            links.ready_replicas().len() == 3
        })
        .await;

        for replica in 1..3 {
            assert_eq!(
                cluster.dials_to(&endpoint(replica)),
                [started],
                "replica {replica}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_reconnection_disabled_when_a_link_drops_should_not_redial() {
        let cluster = FakeCluster::new(2);
        let disabled = ReconnectPolicy {
            enabled: false,
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), disabled);
        links.connect().await.unwrap();
        eventually("both slots are ready", || links.ready_replicas().len() == 2).await;
        // A stable link resets its retry count, but still honors the switch.
        sleep(REESTABLISH_AFTER).await;

        cluster.drop_connections(&endpoint(1));
        sleep(RECONNECT_BACKOFF_MAX * 2).await;
        assert!(links.keepalive().await.unwrap());

        assert_eq!(cluster.dials_to(&endpoint(1)).len(), 1);
        assert_eq!(links.ready_replicas(), [0]);
        assert!(!slot_task_runs(&links, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn given_max_retries_when_a_slot_keeps_failing_should_stop_after_that_many_attempts() {
        const MAX_RETRIES: u32 = 3;
        let cluster = FakeCluster::new(2);
        cluster.down.lock().unwrap().insert(endpoint(1));
        let limited = ReconnectPolicy {
            max_retries: Some(MAX_RETRIES),
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), limited);

        links.connect().await.unwrap();
        eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;

        assert_eq!(
            cluster.dials_to(&endpoint(1)).len(),
            1 + MAX_RETRIES as usize
        );
        assert_eq!(links.state(), ClientState::Authenticated);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_slot_out_of_retries_when_keepalive_ticks_should_restart_it_with_a_fresh_budget()
     {
        const MAX_RETRIES: u32 = 1;
        let cluster = FakeCluster::new(2);
        cluster.down.lock().unwrap().insert(endpoint(1));
        let limited = ReconnectPolicy {
            max_retries: Some(MAX_RETRIES),
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), limited);
        links.connect().await.unwrap();
        eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;

        assert!(links.keepalive().await.unwrap());
        eventually("slot 1 stops again", || !slot_task_runs(&links, 1)).await;
        assert_eq!(
            cluster.dials_to(&endpoint(1)).len(),
            2 * (1 + MAX_RETRIES as usize)
        );

        cluster.down.lock().unwrap().clear();
        assert!(links.keepalive().await.unwrap());
        eventually("slot 1 is ready", || links.ready_replicas() == [0, 1]).await;
        assert_eq!(links.state(), ClientState::Authenticated);
    }

    #[tokio::test(start_paused = true)]
    async fn given_every_slot_out_of_retries_when_keepalive_ticks_should_resume_the_session() {
        let cluster = FakeCluster::new(1);
        let limited = ReconnectPolicy {
            max_retries: Some(1),
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), limited);
        links.connect().await.unwrap();
        cluster.down.lock().unwrap().insert(endpoint(0));
        cluster.drop_connections(&endpoint(0));
        eventually("the client is disconnected", || {
            links.state() == ClientState::Disconnected
        })
        .await;

        assert!(!links.keepalive().await.unwrap());
        assert_eq!(links.state(), ClientState::Disconnected);
        cluster.down.lock().unwrap().clear();
        assert!(links.keepalive().await.unwrap());

        assert_eq!(links.state(), ClientState::Authenticated);
        assert_eq!(links.ready_replicas(), [0]);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_slot_that_owes_the_sign_in_when_it_runs_out_of_retries_should_sign_in_on_the_next_keepalive()
     {
        let cluster = FakeCluster::new(1);
        let limited = ReconnectPolicy {
            max_retries: Some(1),
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), limited);
        links.connect().await.unwrap();
        // The bind finds the session gone, so the slot resets it, and the
        // sign-in that the slot owes loses its link.
        *cluster.session.lock().unwrap() = None;
        cluster
            .hang_up_on_register
            .lock()
            .unwrap()
            .insert(endpoint(0));
        cluster.drop_connections(&endpoint(0));
        eventually("the client is disconnected", || {
            links.state() == ClientState::Disconnected
        })
        .await;
        assert!(!links.shared.session.epoch().bound);

        cluster.hang_up_on_register.lock().unwrap().clear();
        assert!(links.keepalive().await.unwrap());

        assert_eq!(links.state(), ClientState::Authenticated);
        assert!(links.shared.session.epoch().bound);
        assert_eq!(links.ready_replicas(), [0]);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_live_primary_link_when_the_slot_that_owes_the_sign_in_stops_should_sign_in_on_the_next_keepalive()
     {
        let cluster = FakeCluster::new(2);
        let limited = ReconnectPolicy {
            max_retries: Some(1),
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), limited);
        links.connect().await.unwrap();
        eventually("both slots are ready", || links.ready_replicas() == [0, 1]).await;
        *cluster.session.lock().unwrap() = None;
        cluster
            .hang_up_on_register
            .lock()
            .unwrap()
            .insert(endpoint(1));
        cluster.drop_connections(&endpoint(1));
        eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;
        assert!(!links.shared.session.epoch().bound);

        cluster.hang_up_on_register.lock().unwrap().clear();
        assert!(links.keepalive().await.unwrap());

        eventually("both slots serve a new session", || {
            links.shared.session.epoch().bound && links.ready_replicas() == [0, 1]
        })
        .await;
        assert_eq!(links.state(), ClientState::Authenticated);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_rejected_sign_in_after_the_session_was_lost_when_keepalive_ticks_should_not_sign_in_again()
     {
        let cluster = FakeCluster::new(1);
        let limited = ReconnectPolicy {
            max_retries: Some(1),
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), limited);
        links.connect().await.unwrap();
        cluster.down.lock().unwrap().insert(endpoint(0));
        cluster.drop_connections(&endpoint(0));
        eventually("the client is disconnected", || {
            links.state() == ClientState::Disconnected
        })
        .await;
        *cluster.session.lock().unwrap() = None;
        *cluster.reject_credentials.lock().unwrap() = true;
        cluster.down.lock().unwrap().clear();
        links.keepalive().await.unwrap();
        assert_eq!(links.state(), ClientState::Connected);
        cluster.drop_connections(&endpoint(0));
        eventually("the client is disconnected", || {
            links.state() == ClientState::Disconnected
        })
        .await;

        let pinged = links.keepalive().await.unwrap();

        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
        assert!(!pinged);
        assert_eq!(links.state(), ClientState::Disconnected);
    }

    #[tokio::test(start_paused = true)]
    async fn given_ready_links_when_keepalive_ticks_should_ping_each_one() {
        let cluster = FakeCluster::new(3);
        let links = connected(&cluster, 3).await;

        assert!(links.keepalive().await.unwrap());

        for id in 0..3 {
            let pings = cluster
                .codes(&endpoint(id))
                .into_iter()
                .filter(|code| *code == PING_CODE)
                .count();
            assert_eq!(pings, 1, "replica {id}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_silent_links_when_keepalive_expires_should_rebind_the_same_session() {
        let cluster = FakeCluster::new(2);
        let links = connected(&cluster, 2).await;
        let fence = links.shared.session.fence();
        for id in 0..2 {
            cluster.script(&endpoint(id), PING_CODE, [Answer::Silence]);
        }

        assert!(!links.keepalive().await.unwrap());
        eventually("both silent links rebind", || {
            (0..2).all(|id| cluster.dials_to(&endpoint(id)).len() == 2)
                && links.ready_replicas().len() == 2
        })
        .await;
        assert_eq!(links.shared.session.fence(), fence);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert!(links.keepalive().await.unwrap());

        // As `Client::disconnect` does, so the keepalive does not reconnect.
        links.disconnect();
        links.shared.session.reset().unwrap();
        assert!(!links.keepalive().await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn given_one_of_three_links_lost_when_others_are_ready_should_publish_no_event() {
        let cluster = FakeCluster::new(3);
        let links = connected(&cluster, 3).await;
        let mut events = links.subscribe();
        while events.try_recv().is_ok() {}

        cluster.drop_connections(&endpoint(2));
        eventually("replica 2 is ready again", || {
            cluster.dials_to(&endpoint(2)).len() == 2 && links.ready_replicas().len() == 3
        })
        .await;

        assert!(events.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn given_every_link_lost_when_a_slot_binds_the_session_again_should_publish_signed_in() {
        let cluster = FakeCluster::new(3);
        let links = connected(&cluster, 3).await;
        let fence = links.shared.session.fence();
        let mut events = links.subscribe();
        while events.try_recv().is_ok() {}

        // Refused dials keep every slot down until the last link closed.
        cluster.down.lock().unwrap().extend((0..3).map(endpoint));
        for id in 0..3 {
            cluster.drop_connections(&endpoint(id));
        }
        eventually("every link is down", || links.ready_replicas().is_empty()).await;
        assert_eq!(links.state(), ClientState::Authenticated);
        cluster.down.lock().unwrap().clear();
        eventually("every slot is ready again", || {
            links.ready_replicas().len() == 3
        })
        .await;

        let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        assert_eq!(
            published,
            [
                DiagnosticEvent::Disconnected,
                DiagnosticEvent::Connected,
                DiagnosticEvent::SignedIn
            ]
        );
        assert_eq!(links.shared.session.fence(), fence);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_session_reset_when_links_are_ready_should_close_all_but_the_sign_in_link() {
        let cluster = FakeCluster::new(3);
        let links = connected(&cluster, 3).await;
        let sign_in_link = links.link(Target::Replica(1)).unwrap();
        let old_links = [0, 2].map(|id| links.link(Target::Replica(id)).unwrap());

        links.shared.session.reset().unwrap();
        links.shared.sign_in(&sign_in_link).await.unwrap();
        eventually("every slot serves the new session", || {
            links.ready_replicas().len() == 3
        })
        .await;

        assert!(Arc::ptr_eq(
            &links.link(Target::Replica(1)).unwrap(),
            &sign_in_link
        ));
        for (id, old_link) in [0, 2].into_iter().zip(old_links) {
            let link = links.link(Target::Replica(id)).unwrap();
            assert!(!Arc::ptr_eq(&link, &old_link), "replica {id}");
        }
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_disconnect_when_slot_tasks_run_should_abort_them_and_fail_pending_requests() {
        let cluster = FakeCluster::new(3);
        cluster.down.lock().unwrap().insert(endpoint(2));
        let links = links(&cluster, &endpoint(0), policy());
        links.connect().await.unwrap();
        eventually("replica 1 is ready", || links.ready_replicas() == [0, 1]).await;
        let link = links.link(Target::Replica(1)).unwrap();
        let pending = exchange(
            &links.shared.session,
            &link,
            UNANSWERED_CODE,
            Bytes::new(),
            Instant::now() + TEST_BUDGET,
        );

        let (result, ()) = tokio::join!(pending, async {
            eventually("the request reaches replica 1", || {
                cluster.codes(&endpoint(1)).contains(&UNANSWERED_CODE)
            })
            .await;
            links.disconnect();
        });
        let dials = cluster.dials.lock().unwrap().len();
        sleep(RECONNECT_BACKOFF_MAX * 2).await;

        assert_eq!(result.unwrap_err(), IggyError::Disconnected);
        assert_eq!(cluster.dials.lock().unwrap().len(), dials);
        assert_eq!(links.state(), ClientState::Disconnected);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_request_in_flight_on_a_link_that_the_roster_retired_when_disconnecting_should_fail_it_at_once_and_close_the_link()
     {
        let cluster = FakeCluster::new(3);
        let links = connected(&cluster, 3).await;
        // Held to the end, so only a close can end the TCP connection.
        let retired = links.link(Target::Replica(2)).unwrap();
        let pending = exchange(
            &links.shared.session,
            &retired,
            UNANSWERED_CODE,
            Bytes::new(),
            Instant::now() + TEST_BUDGET,
        );

        let (result, disconnected_at) = tokio::join!(pending, async {
            eventually("the request reaches replica 2", || {
                cluster.codes(&endpoint(2)).contains(&UNANSWERED_CODE)
            })
            .await;
            cluster
                .nodes
                .lock()
                .unwrap()
                .retain(|node| node.replica_id != 2);
            let primary = links.link(Target::Replica(0)).unwrap();
            links.refresh_roster(&primary).await.unwrap();
            assert_eq!(
                links.ready_replicas(),
                [0, 1],
                "the roster retired replica 2"
            );
            links.disconnect();
            Instant::now()
        });

        assert_eq!(
            Instant::now(),
            disconnected_at,
            "the request waited for its deadline"
        );
        assert_eq!(result.unwrap_err(), IggyError::Disconnected);
        eventually("the TCP link to replica 2 closes", || {
            cluster.open_connections(&endpoint(2)) == 0
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_request_in_flight_on_a_bootstrap_link_that_the_primary_slot_retired_when_disconnecting_should_fail_it_at_once_and_close_the_link()
     {
        let cluster = FakeCluster::new(2);
        // At the base protocol the sign-in needs no second bind, so only the
        // binds of the slots wait for the release.
        cluster
            .protocol_version
            .store(IGGY_PROTOCOL_VERSION_MIN, Ordering::Release);
        // No slot is ready before the release, so the metadata target is the bootstrap link.
        cluster.hold(BIND_SESSION_CODE);
        let links = links(&cluster, BALANCER, policy());
        links.connect().await.unwrap();
        // Held to the end, so only a close can end the balancer connection.
        let bootstrap = links.link(Target::MetadataPrimary).unwrap();
        let pending = exchange(
            &links.shared.session,
            &bootstrap,
            UNANSWERED_CODE,
            Bytes::new(),
            Instant::now() + TEST_BUDGET,
        );

        let (result, disconnected_at) = tokio::join!(pending, async {
            eventually("the request reaches the balancer", || {
                cluster.codes(BALANCER).contains(&UNANSWERED_CODE)
            })
            .await;
            cluster.release(BIND_SESSION_CODE);
            eventually("the primary slot retires the bootstrap link", || {
                links.shared.table().bootstrap.is_none()
            })
            .await;
            links.disconnect();
            Instant::now()
        });

        assert_eq!(
            Instant::now(),
            disconnected_at,
            "the request waited for its deadline"
        );
        assert_eq!(result.unwrap_err(), IggyError::Disconnected);
        eventually("the balancer connection closes", || {
            cluster.open_connections(BALANCER) == 0
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_completed_disconnect_when_automatic_sign_in_finishes_should_keep_credentials_forgotten()
     {
        let cluster = FakeCluster::new(1);
        let session = Arc::new(SessionOwner::new(iggy_common::AutoLogin::Disabled));
        let credentials = Credentials::UsernamePassword("iggy".to_owned(), "iggy".into());
        session.remember(credentials.clone(), 1);
        let links = ReplicaLinks::new(
            cluster.dialer(),
            endpoint(0),
            policy(),
            Arc::clone(&session),
        );
        links.connect().await.unwrap();
        let link = links.link(Target::MetadataPrimary).unwrap();
        let fence = session.fence();
        let mut events = links.subscribe();
        while events.try_recv().is_ok() {}
        links.disconnect();
        session.forget();
        session.reset().unwrap();

        assert!(links.shared.finish_sign_in(&link, fence, 1).is_err());

        assert!(session.sign_in_credentials().is_none());
        assert_eq!(events.try_recv().unwrap(), DiagnosticEvent::Disconnected);
        assert!(events.try_recv().is_err());
        links.connect().await.unwrap();
        assert_eq!(links.state(), ClientState::Connected);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_interrupted_dial_when_connecting_after_disconnect_should_start_a_new_dial() {
        let cluster = FakeCluster::new(1);
        cluster.silent.lock().unwrap().insert(endpoint(0));
        let links = links(&cluster, &endpoint(0), policy());
        let mut first = Box::pin(links.connect());
        assert!(futures_util::poll!(&mut first).is_pending());
        links.disconnect();
        cluster.silent.lock().unwrap().clear();

        let (interrupted, reconnected) = tokio::join!(first, links.connect());

        assert!(interrupted.is_err());
        assert_eq!(reconnected, Ok(()));
        assert_eq!(links.state(), ClientState::Authenticated);
    }

    #[tokio::test(start_paused = true)]
    async fn given_disconnect_when_late_sign_in_steps_run_should_keep_the_client_disconnected() {
        let cluster = FakeCluster::new(2);
        let links = connected(&cluster, 2).await;
        let mut events = links.subscribe();
        while events.try_recv().is_ok() {}
        links.disconnect();
        links.set_state(ClientState::Authenticated);
        links.publish(DiagnosticEvent::SignedIn);
        assert_eq!(links.state(), ClientState::Disconnected);
        assert_eq!(events.try_recv().unwrap(), DiagnosticEvent::Disconnected);
        assert!(events.try_recv().is_err());
        links.connect().await.unwrap();
        assert_eq!(links.state(), ClientState::Authenticated);
        links.shutdown().await;
        links.set_state(ClientState::Connected);
        assert_eq!(links.state(), ClientState::Shutdown);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_reconnect_sweep_when_shutdown_should_stop_before_the_next_dial() {
        let cluster = FakeCluster::new(1);
        cluster.down.lock().unwrap().insert(endpoint(0));
        let links = links(&cluster, &endpoint(0), policy());

        let (result, stopped_at) = tokio::join!(links.connect(), async {
            eventually("the first dial fails", || {
                cluster.dials_to(&endpoint(0)).len() == 1
            })
            .await;
            let stopped_at = Instant::now();
            links.shutdown().await;
            cluster.down.lock().unwrap().clear();
            stopped_at
        });

        assert_eq!(result.unwrap_err(), IggyError::ClientShutdown);
        assert_eq!(
            stopped_at.elapsed(),
            Duration::ZERO,
            "the sweep waited out its pause after the shutdown"
        );
        assert_eq!(links.state(), ClientState::Shutdown);
        assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
        assert_eq!(links.ready_replicas(), Vec::<u8>::new());
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_sweep_in_its_pause_when_disconnecting_should_end_it_at_once() {
        let cluster = FakeCluster::new(1);
        cluster.down.lock().unwrap().insert(endpoint(0));
        let links = links(
            &cluster,
            &endpoint(0),
            ReconnectPolicy {
                interval: RECONNECT_BACKOFF_MAX,
                ..policy()
            },
        );

        let (interrupted, (waited, reconnected)) = tokio::join!(links.connect(), async {
            eventually("the first dial fails", || {
                cluster.dials_to(&endpoint(0)).len() == 1
            })
            .await;
            // Well inside the pause before the next pass.
            sleep(Duration::from_secs(1)).await;
            links.disconnect();
            cluster.down.lock().unwrap().clear();
            let started = Instant::now();
            let reconnected = links.connect().await;
            (started.elapsed(), reconnected)
        });

        assert_eq!(interrupted.unwrap_err(), IggyError::Disconnected);
        assert_eq!(reconnected, Ok(()));
        assert_eq!(
            waited,
            Duration::ZERO,
            "a connect after the disconnect waited out the pause of the old sweep"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_second_disconnect_during_a_new_sweep_when_connecting_should_not_wait_or_redial()
     {
        let cluster = FakeCluster::new(1);
        cluster.down.lock().unwrap().insert(endpoint(0));
        let links = links(
            &cluster,
            &endpoint(0),
            ReconnectPolicy {
                interval: RECONNECT_BACKOFF_MAX,
                ..policy()
            },
        );

        let (first, (second, dials_before_second_stop, waited, third)) =
            tokio::join!(links.connect(), async {
                eventually("the first dial fails", || {
                    cluster.dials_to(&endpoint(0)).len() == 1
                })
                .await;
                sleep(Duration::from_secs(1)).await;
                links.disconnect();
                let (second, dials_before_second_stop) = tokio::join!(links.connect(), async {
                    eventually("the second dial fails", || {
                        cluster.dials_to(&endpoint(0)).len() == 2
                    })
                    .await;
                    // A stale wake from the first stop would have skipped
                    // this pause and dialed again.
                    sleep(Duration::from_secs(1)).await;
                    let dials = cluster.dials_to(&endpoint(0)).len();
                    links.disconnect();
                    dials
                });
                cluster.down.lock().unwrap().clear();
                let started = Instant::now();
                let third = links.connect().await;
                (second, dials_before_second_stop, started.elapsed(), third)
            });

        assert_eq!(first.unwrap_err(), IggyError::Disconnected);
        assert_eq!(second.unwrap_err(), IggyError::Disconnected);
        assert_eq!(dials_before_second_stop, 2);
        assert_eq!(third, Ok(()));
        assert_eq!(
            waited,
            Duration::ZERO,
            "a connect after the second disconnect waited out a pause"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_stop_between_the_state_read_and_the_wait_when_pausing_should_still_wake_it() {
        // Another test thread that registers the log line while this test
        // installs its subscriber can cache that no one listens to it. Then
        // the subscriber does not fire, and the next attempt, after a rebuild
        // of the interest cache, sees the line.
        for _ in 0..3 {
            let cluster = FakeCluster::new(1);
            cluster.down.lock().unwrap().insert(endpoint(0));
            let links = links(
                &cluster,
                &endpoint(0),
                ReconnectPolicy {
                    interval: RECONNECT_BACKOFF_MAX,
                    // The sweep ends after its second pass, so an attempt
                    // ends even when the subscriber does not fire.
                    max_retries: Some(1),
                    ..policy()
                },
            );
            let fired = Arc::new(AtomicBool::new(false));
            let _stop_at_pause_log = tracing::subscriber::set_default(StopAtPauseLog {
                links: Arc::clone(&links.shared),
                fired: Arc::clone(&fired),
            });
            tracing::callsite::rebuild_interest_cache();
            let started = Instant::now();

            let result = links.connect().await;

            if !fired.load(Ordering::SeqCst) {
                continue;
            }
            assert_eq!(result.unwrap_err(), IggyError::Disconnected);
            assert_eq!(
                started.elapsed(),
                Duration::ZERO,
                "the stop did not wake the pause"
            );
            return;
        }
        panic!("the log line of the sweep pause never reached the subscriber");
    }

    /// Disconnects at the log line of the sweep pause, which sits after the
    /// state read and before the wait.
    struct StopAtPauseLog {
        links: Arc<LinksShared>,
        fired: Arc<AtomicBool>,
    }

    impl Subscriber for StopAtPauseLog {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _span: &Id, _values: &Record<'_>) {}

        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

        fn event(&self, event: &Event<'_>) {
            let mut message = LogMessage::default();
            event.record(&mut message);
            if message.0.starts_with("No endpoint signed in.")
                && !self.fired.swap(true, Ordering::SeqCst)
            {
                self.links.disconnect();
            }
        }

        fn enter(&self, _span: &Id) {}

        fn exit(&self, _span: &Id) {}
    }

    #[derive(Default)]
    struct LogMessage(String);

    impl Visit for LogMessage {
        fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            }
        }
    }

    /// Keeps the message of each warning.
    struct CaptureWarnings(Arc<Mutex<Vec<String>>>);

    impl Subscriber for CaptureWarnings {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _span: &Id, _values: &Record<'_>) {}

        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

        fn event(&self, event: &Event<'_>) {
            if *event.metadata().level() == Level::WARN {
                let mut message = LogMessage::default();
                event.record(&mut message);
                self.0.lock().unwrap().push(message.0);
            }
        }

        fn enter(&self, _span: &Id) {}

        fn exit(&self, _span: &Id) {}
    }

    #[tokio::test(start_paused = true)]
    async fn given_shutdown_during_the_last_dial_when_it_fails_should_skip_retry_backoff() {
        let cluster = FakeCluster::new(1);
        cluster.silent.lock().unwrap().insert(endpoint(0));
        let links = links(
            &cluster,
            &endpoint(0),
            ReconnectPolicy {
                interval: RECONNECT_BACKOFF_MAX,
                ..policy()
            },
        );
        let started = Instant::now();

        let (result, ()) = tokio::join!(links.connect(), async {
            eventually("the dial starts", || {
                !cluster.dials_to(&endpoint(0)).is_empty()
            })
            .await;
            links.shutdown().await;
        });

        assert_eq!(result.unwrap_err(), IggyError::ClientShutdown);
        assert_eq!(started.elapsed(), DIAL_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn given_connection_info_when_slots_change_should_name_the_metadata_primary() {
        let cluster = FakeCluster::new(2);
        let links = links(&cluster, BALANCER, policy());
        assert_eq!(links.connection_address(), BALANCER);

        links.connect().await.unwrap();
        eventually("both slots are ready", || links.ready_replicas().len() == 2).await;
        assert_eq!(links.connection_address(), endpoint(0));

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            nodes[0].role = ClusterNodeRole::Follower as u8;
            nodes[1].role = ClusterNodeRole::Leader as u8;
        }
        let link = links.link(Target::Replica(1)).unwrap();
        links.refresh_roster(&link).await.unwrap();

        assert_eq!(links.connection_address(), endpoint(1));
        assert_eq!(links.metadata_primary(), Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_cluster_that_shrinks_when_only_a_non_seed_voter_remains_should_keep_its_link()
    {
        let cluster = FakeCluster::new(2);
        let links = connected(&cluster, 2).await;
        let survivor = links.link(Target::Replica(1)).unwrap();
        *cluster.nodes.lock().unwrap() = vec![node(1, &ip(1), PORT, true)];
        for _ in 0..2 {
            links.refresh_roster(&survivor).await.unwrap();
            assert_eq!(links.connection_address(), endpoint(1));
            assert_eq!(links.ready_replicas(), [1]);
            assert!(Arc::ptr_eq(
                &survivor,
                &links.link(Target::Replica(1)).unwrap()
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_lost_session_when_the_slots_bind_again_should_register_one_new_session() {
        let cluster = FakeCluster::new(3);
        let links = connected(&cluster, 3).await;
        let fence = links.shared.session.fence();
        // Each slot waits its initial jitter, then its bind finds the session gone.
        sleep(REESTABLISH_AFTER).await;
        let mut events = links.subscribe();
        while events.try_recv().is_ok() {}

        *cluster.session.lock().unwrap() = None;
        for id in 0..3 {
            cluster.drop_connections(&endpoint(id));
        }
        eventually("every slot serves a new session", || {
            links.shared.session.fence() > fence && links.ready_replicas().len() == 3
        })
        .await;

        assert_eq!(links.shared.session.fence(), fence + 1);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
        assert_eq!(links.state(), ClientState::Authenticated);
        let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        assert_eq!(
            published,
            [
                DiagnosticEvent::Disconnected,
                DiagnosticEvent::Connected,
                DiagnosticEvent::SignedOut,
                DiagnosticEvent::SignedIn
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_endpoint_when_connecting_should_make_one_pass_more_than_max_retries() {
        const MAX_RETRIES: u32 = 2;
        let cluster = FakeCluster::new(1);
        cluster.down.lock().unwrap().insert(endpoint(0));
        let limited = ReconnectPolicy {
            max_retries: Some(MAX_RETRIES),
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), limited);

        let connected = links.connect().await;

        assert_eq!(connected.unwrap_err(), IggyError::CannotEstablishConnection);
        assert_eq!(
            cluster.dials_to(&endpoint(0)).len(),
            1 + MAX_RETRIES as usize
        );
        assert_eq!(links.state(), ClientState::Disconnected);
    }

    #[tokio::test(start_paused = true)]
    async fn given_reconnection_disabled_when_no_endpoint_answers_should_make_one_pass() {
        let cluster = FakeCluster::new(1);
        cluster.down.lock().unwrap().insert(endpoint(0));
        let disabled = ReconnectPolicy {
            enabled: false,
            ..policy()
        };
        let links = links(&cluster, &endpoint(0), disabled);
        links.shared.table().roster = vec![endpoint(0), BALANCER.to_owned()];
        cluster.down.lock().unwrap().insert(BALANCER.to_owned());

        let connected = links.connect().await;

        assert_eq!(connected.unwrap_err(), IggyError::CannotEstablishConnection);
        assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
        assert_eq!(cluster.dials_to(BALANCER).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_sign_in_that_loses_its_link_when_sweeping_should_sign_in_on_the_next_endpoint()
    {
        let cluster = FakeCluster::new(2);
        cluster
            .hang_up_on_register
            .lock()
            .unwrap()
            .insert(endpoint(0));
        let links = links(&cluster, &endpoint(0), policy());
        links.shared.table().roster = vec![endpoint(0), endpoint(1)];

        links.connect().await.unwrap();

        assert_eq!(links.state(), ClientState::Authenticated);
        assert_eq!(cluster.codes(&endpoint(1))[0], LOGIN_REGISTER_CODE);
    }

    #[tokio::test(start_paused = true)]
    async fn given_rejected_credentials_when_sweeping_should_stop_and_keep_the_link() {
        let cluster = FakeCluster::new(2);
        *cluster.reject_credentials.lock().unwrap() = true;
        let links = links(&cluster, &endpoint(0), policy());
        links.shared.table().roster = vec![endpoint(0), endpoint(1)];

        let connected = links.connect().await;

        assert_eq!(connected.unwrap_err(), IggyError::InvalidCredentials);
        assert_eq!(links.state(), ClientState::Connected);
        assert!(links.link(Target::MetadataPrimary).is_ok());
        assert_eq!(cluster.dials_to(&endpoint(1)), Vec::<Instant>::new());
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_sweep_owner_cancelled_in_its_pause_when_keepalive_ticks_should_restart_the_links()
     {
        let cluster = FakeCluster::new(1);
        let links = connected(&cluster, 1).await;
        links.disconnect();
        cluster.down.lock().unwrap().insert(endpoint(0));

        assert!(
            tokio::time::timeout(Duration::from_millis(500), links.connect())
                .await
                .is_err()
        );
        cluster.down.lock().unwrap().clear();

        links.keepalive().await.unwrap();

        assert_eq!(links.state(), ClientState::Authenticated);
    }
}

#[cfg(test)]
mod upgrade_tests;
