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

use futures::future::join_all;
use iggy_common::{ClientState, ClusterNode, IggyError, TransportProtocol};
use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Mutex as StdMutex, MutexGuard, PoisonError};
use tokio::sync::watch;

/// Bound on all the name lookups that match one link to a replica.
const RESOLVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// One node's `host:port`, bracketing a literal IPv6 address. Appending a
/// port to a bare `::1` yields a spelling no dial can parse, so an IPv6
/// cluster would hand out a roster of undialable entries that still count as
/// endpoints to fail over to.
pub fn node_address(node: &ClusterNode, port: u16) -> String {
    if node.ip.contains(':') && !node.ip.starts_with('[') {
        format!("[{}]:{port}", node.ip)
    } else {
        format!("{}:{port}", node.ip)
    }
}

pub const fn transport_port(node: &ClusterNode, transport: TransportProtocol) -> u16 {
    match transport {
        TransportProtocol::Tcp => node.endpoints.tcp,
        TransportProtocol::Quic => node.endpoints.quic,
        TransportProtocol::Http => node.endpoints.http,
        TransportProtocol::WebSocket => node.endpoints.websocket,
    }
}

/// Whether two addresses are written the same way, up to canonicalization
/// (`localhost` and `[::]` spellings, and a literal address compared as an
/// address rather than as text).
///
/// Cheap and non-blocking: a sweep compares spellings to skip an endpoint it
/// already has, and a name lookup there could stall it.
pub fn is_same_spelling(addr1: &str, addr2: &str) -> bool {
    match (parse_address(addr1), parse_address(addr2)) {
        (Some(sock1), Some(sock2)) => sock1.ip() == sock2.ip() && sock1.port() == sock2.port(),
        _ => normalize_address(addr1) == normalize_address(addr2),
    }
}

/// The replica of `roster` that a link reached, given `peer`, the address of
/// its socket. The configured endpoint cannot tell: a name with an address
/// for each node reaches any of them, and it resolves to the address of every
/// replica.
///
/// A literal entry compares as an address, and an entry that is a name
/// matches when one of its addresses is `peer`. The names are looked up
/// together, within one [`RESOLVE_TIMEOUT`]. `None` when no entry or more
/// than one matches, or when a lookup has not answered by then, and every
/// replica then dials a link of its own.
pub async fn replica_at(peer: SocketAddr, roster: &BTreeMap<u8, String>) -> Option<u8> {
    replica_at_with(peer, roster, resolve_all).await
}

/// [`replica_at`] against a caller-provided resolver, so names can be matched
/// without depending on what the machine's resolver answers.
async fn replica_at_with<R, F>(
    peer: SocketAddr,
    roster: &BTreeMap<u8, String>,
    resolve: R,
) -> Option<u8>
where
    R: Fn(String) -> F,
    F: Future<Output = Option<Vec<SocketAddr>>>,
{
    let mut reached = Vec::new();
    let mut lookups = Vec::new();
    for (id, entry) in roster {
        // Not `parse_address`: it rewrites `localhost` to `127.0.0.1`, and
        // only the resolver knows whether that name also reaches `::1`.
        match SocketAddr::from_str(entry) {
            Ok(address) if is_same_socket(address, peer) => reached.push(*id),
            Ok(_) => {}
            Err(_) => lookups.push((*id, resolve(entry.clone()))),
        }
    }
    let lookups = join_all(
        lookups
            .into_iter()
            .map(|(id, lookup)| async move { (id, lookup.await) }),
    );
    // A name server can stall, and `lookup_host` has no deadline of its own.
    // A name still unresolved at the deadline may also reach `peer`, so even
    // a single match so far does not prove which replica the link reached.
    let resolved = tokio::time::timeout(RESOLVE_TIMEOUT, lookups).await.ok()?;
    reached.extend(resolved.into_iter().filter_map(|(id, addresses)| {
        addresses?
            .iter()
            .any(|&address| is_same_socket(address, peer))
            .then_some(id)
    }));
    match reached[..] {
        [id] => Some(id),
        _ => None,
    }
}

/// A dual-stack socket reports an IPv4 peer as an IPv4-mapped IPv6 address.
pub fn is_same_socket(first: SocketAddr, second: SocketAddr) -> bool {
    first.ip().to_canonical() == second.ip().to_canonical() && first.port() == second.port()
}

/// Every socket address a host:port spelling resolves to, `None` when the
/// resolver does not know the name (which then matches no peer, at worst
/// costing one extra dial). No deadline: [`replica_at`] bounds all its
/// lookups with one.
async fn resolve_all(addr: String) -> Option<Vec<SocketAddr>> {
    // The runtime's resolver, because a blocking `getaddrinfo` would stall
    // every task that shares the worker.
    let resolved: Vec<SocketAddr> = tokio::net::lookup_host(addr).await.ok()?.collect();
    (!resolved.is_empty()).then_some(resolved)
}

/// Parse address string to `SocketAddr`, handling various formats
fn parse_address(addr: &str) -> Option<SocketAddr> {
    if let Ok(socket_addr) = SocketAddr::from_str(addr) {
        return Some(socket_addr);
    }

    let normalized = addr
        .replace("localhost", "127.0.0.1")
        .replace("[::]", "[::1]");

    SocketAddr::from_str(&normalized).ok()
}

/// Normalize address string for comparison
fn normalize_address(addr: &str) -> String {
    addr.to_lowercase()
        .replace("localhost", "127.0.0.1")
        .replace("[::]", "[::1]")
}

/// Whether a transport in state `current` takes a write of `next`.
///
/// Shutdown is final: a later write, such as a disconnect or a lost
/// connection, must not make the client usable again. After an explicit
/// disconnect, a reply that was in flight across it, such as a sign-in, must
/// not bring the client back up either. A sweep that owns `Connecting` moves
/// on from it as before, and its own checks of the disconnect end it.
pub const fn accepts_state(
    current: ClientState,
    next: ClientState,
    caller_disconnected: bool,
) -> bool {
    match current {
        ClientState::Shutdown => false,
        ClientState::Disconnected if caller_disconnected => !matches!(
            next,
            ClientState::Connected | ClientState::Authenticating | ClientState::Authenticated
        ),
        ClientState::Disconnected
        | ClientState::Connecting
        | ClientState::Connected
        | ClientState::Authenticating
        | ClientState::Authenticated => true,
    }
}

#[derive(Debug, Default)]
enum ConnectState {
    #[default]
    Idle,
    Active(watch::Receiver<Option<Result<(), IggyError>>>),
    Abandoned,
}

/// Coordinates callers of one client's complete connect and authentication
/// sequence. Only the owner runs connection work. Concurrent callers receive
/// that exact result instead of treating `Connecting` as success.
#[derive(Debug)]
pub struct ConnectCoordinator {
    state: StdMutex<ConnectState>,
}

impl ConnectCoordinator {
    pub(crate) fn new() -> Self {
        Self {
            state: StdMutex::default(),
        }
    }

    #[cfg(test)]
    pub(crate) async fn run<F, Fut>(&self, operation: F) -> Result<(), IggyError>
    where
        F: FnOnce(bool) -> Fut,
        Fut: Future<Output = Result<(), IggyError>>,
    {
        self.run_with_cancel(operation, || {}).await
    }

    /// Runs `operation` as the single active connect owner, or waits for the
    /// active owner's result. If the active owner is dropped before completing,
    /// `on_cancel` runs synchronously before waiters wake, and each waiter
    /// loops to start its own attempt.
    pub(crate) async fn run_with_cancel<F, Fut, C>(
        &self,
        operation: F,
        on_cancel: C,
    ) -> Result<(), IggyError>
    where
        F: FnOnce(bool) -> Fut,
        Fut: Future<Output = Result<(), IggyError>>,
        C: FnOnce(),
    {
        loop {
            let attempt = {
                let mut state = self.state();
                if let ConnectState::Active(waiter) = &*state {
                    Err(waiter.clone())
                } else {
                    let abandoned = matches!(*state, ConnectState::Abandoned);
                    let (sender, receiver) = watch::channel(None);
                    *state = ConnectState::Active(receiver);
                    drop(state);
                    Ok((sender, abandoned))
                }
            };
            match attempt {
                Ok((sender, abandoned)) => {
                    let mut owner = ConnectOwner {
                        coordinator: self,
                        on_cancel: Some(on_cancel),
                        sender: Some(sender),
                    };
                    let result = operation(abandoned).await;
                    owner.complete(result.clone());
                    return result;
                }
                Err(mut waiter) => {
                    if waiter.changed().await.is_ok()
                        && let Some(result) = waiter.borrow().as_ref()
                    {
                        return result.clone();
                    }
                }
            }
        }
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        matches!(*self.state(), ConnectState::Abandoned)
    }

    pub(crate) async fn wait_until_inactive(&self) {
        loop {
            let mut waiter = match &*self.state() {
                ConnectState::Active(waiter) => waiter.clone(),
                ConnectState::Idle | ConnectState::Abandoned => return,
            };
            let _: Option<()> = waiter.changed().await.ok();
        }
    }

    fn state(&self) -> MutexGuard<'_, ConnectState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for ConnectCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

struct ConnectOwner<'a, C: FnOnce()> {
    coordinator: &'a ConnectCoordinator,
    on_cancel: Option<C>,
    sender: Option<watch::Sender<Option<Result<(), IggyError>>>>,
}

impl<C: FnOnce()> ConnectOwner<'_, C> {
    fn complete(&mut self, result: Result<(), IggyError>) {
        self.on_cancel = None;
        *self.coordinator.state() = ConnectState::Idle;
        if let Some(sender) = self.sender.take() {
            let _: Option<Result<(), IggyError>> = sender.send_replace(Some(result));
        }
    }
}

impl<C: FnOnce()> Drop for ConnectOwner<'_, C> {
    fn drop(&mut self) {
        if let Some(on_cancel) = self.on_cancel.take() {
            on_cancel();
            *self.coordinator.state() = ConnectState::Abandoned;
        }
        drop(self.sender.take());
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Notify;
    use tokio::time::Instant;

    const PORT: u16 = 8090;

    fn replica(id: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, id + 1], PORT))
    }

    fn literal_roster() -> BTreeMap<u8, String> {
        (0..3).map(|id| (id, replica(id).to_string())).collect()
    }

    /// A stand-in resolver: each `node-<id>` name resolves to its replica,
    /// and `cluster` to every replica, as a name with an A record per node
    /// does. `None` for anything else, like a name the resolver does not
    /// know.
    async fn resolve_cluster(addr: String) -> Option<Vec<SocketAddr>> {
        let host = addr.strip_suffix(&format!(":{PORT}"))?;
        if host == "cluster" {
            return Some((0..3).map(replica).collect());
        }
        let id = host.strip_prefix("node-")?.parse().ok()?;
        Some(vec![replica(id)])
    }

    /// [`resolve_cluster`], answering after half the lookup deadline.
    async fn resolve_cluster_slowly(addr: String) -> Option<Vec<SocketAddr>> {
        tokio::time::sleep(RESOLVE_TIMEOUT / 2).await;
        resolve_cluster(addr).await
    }

    /// A resolver that answers only after the lookup deadline, as one stuck
    /// on an unreachable name server does.
    async fn resolve_too_late(_addr: String) -> Option<Vec<SocketAddr>> {
        tokio::time::sleep(RESOLVE_TIMEOUT * 2).await;
        None
    }

    /// Each `localhost:<port>` resolves to both loopback addresses, as most
    /// hosts files list them.
    async fn resolve_loopback(addr: String) -> Option<Vec<SocketAddr>> {
        let port = addr.strip_prefix("localhost:")?.parse().ok()?;
        Some(vec![
            SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
            SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
        ])
    }

    #[test]
    fn test_is_same_spelling() {
        assert!(is_same_spelling("127.0.0.1:8090", "127.0.0.1:8090"));
        assert!(is_same_spelling("localhost:8090", "127.0.0.1:8090"));
        assert!(is_same_spelling("Iggy-Leader:8091", "iggy-leader:8091"));
        assert!(!is_same_spelling("127.0.0.1:8090", "127.0.0.1:8091"));
        assert!(!is_same_spelling("192.168.1.1:8090", "127.0.0.1:8090"));
        assert!(!is_same_spelling("iggy-leader:8091", "172.28.0.101:8091"));
    }

    #[tokio::test]
    async fn given_a_roster_of_addresses_when_matching_a_peer_should_pick_its_replica() {
        let roster = literal_roster();

        assert_eq!(
            replica_at_with(replica(1), &roster, resolve_cluster).await,
            Some(1)
        );
        let mapped = SocketAddr::from((Ipv4Addr::new(10, 0, 0, 3).to_ipv6_mapped(), PORT));
        assert_eq!(
            replica_at_with(mapped, &roster, resolve_cluster).await,
            Some(2)
        );
    }

    #[tokio::test]
    async fn given_a_peer_outside_the_roster_when_matching_should_pick_no_replica() {
        let roster = literal_roster();
        let balancer = SocketAddr::from(([10, 0, 9, 9], PORT));
        let other_port = SocketAddr::from(([10, 0, 0, 1], PORT + 1));

        assert_eq!(
            replica_at_with(balancer, &roster, resolve_cluster).await,
            None
        );
        assert_eq!(
            replica_at_with(other_port, &roster, resolve_cluster).await,
            None
        );
    }

    #[tokio::test]
    async fn given_a_roster_of_names_when_matching_a_peer_should_pick_the_name_that_resolves_to_it()
    {
        let mut roster: BTreeMap<u8, String> =
            (0..3).map(|id| (id, format!("node-{id}:{PORT}"))).collect();

        assert_eq!(
            replica_at_with(replica(2), &roster, resolve_cluster).await,
            Some(2)
        );
        roster.insert(2, format!("unknown:{PORT}"));
        assert_eq!(
            replica_at_with(replica(2), &roster, resolve_cluster).await,
            None
        );
    }

    #[tokio::test]
    async fn given_a_name_of_every_replica_in_the_roster_when_matching_a_peer_should_pick_no_replica()
     {
        let roster: BTreeMap<u8, String> =
            (0..3).map(|id| (id, format!("cluster:{PORT}"))).collect();

        assert_eq!(
            replica_at_with(replica(1), &roster, resolve_cluster).await,
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_names_that_resolve_slowly_when_matching_a_peer_should_pick_its_replica_within_one_lookup_deadline()
     {
        let roster: BTreeMap<u8, String> =
            (0..3).map(|id| (id, format!("node-{id}:{PORT}"))).collect();
        let started = Instant::now();

        let found = replica_at_with(replica(2), &roster, resolve_cluster_slowly).await;

        let elapsed = started.elapsed();
        assert!(elapsed < RESOLVE_TIMEOUT, "matched after {elapsed:?}");
        assert_eq!(found, Some(2));
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_literal_match_and_names_that_resolve_too_late_when_matching_should_pick_no_replica_after_one_lookup_deadline()
     {
        let mut roster: BTreeMap<u8, String> =
            (1..4).map(|id| (id, format!("slow-{id}:{PORT}"))).collect();
        roster.insert(0, replica(0).to_string());
        let started = Instant::now();

        let found = replica_at_with(replica(0), &roster, resolve_too_late).await;

        let elapsed = started.elapsed();
        assert!(
            (RESOLVE_TIMEOUT..=RESOLVE_TIMEOUT + Duration::from_millis(5)).contains(&elapsed),
            "gave up after {elapsed:?}"
        );
        assert_eq!(found, None);
    }

    #[tokio::test]
    async fn given_a_roster_of_localhost_names_when_a_link_reaches_the_ipv6_loopback_should_pick_its_replica()
     {
        let roster: BTreeMap<u8, String> = (0..3)
            .map(|id| (id, format!("localhost:{}", PORT + u16::from(id))))
            .collect();
        let ipv6_peer = SocketAddr::from((Ipv6Addr::LOCALHOST, PORT + 1));
        let ipv4_peer = SocketAddr::from((Ipv4Addr::LOCALHOST, PORT + 2));

        assert_eq!(
            replica_at_with(ipv6_peer, &roster, resolve_loopback).await,
            Some(1)
        );
        assert_eq!(
            replica_at_with(ipv4_peer, &roster, resolve_loopback).await,
            Some(2)
        );
    }

    #[tokio::test]
    async fn given_waiters_when_another_connect_completes_first_should_keep_the_original_result() {
        let coordinator = ConnectCoordinator::new();
        let release = Notify::new();
        let mut owner = Box::pin(coordinator.run(|_| async {
            release.notified().await;
            Err(IggyError::InvalidCredentials)
        }));
        assert!(futures::poll!(&mut owner).is_pending());
        let mut first = Box::pin(coordinator.run(|_| async { Ok(()) }));
        let mut second = Box::pin(coordinator.run(|_| async { Ok(()) }));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        release.notify_one();
        assert_eq!(owner.await, Err(IggyError::InvalidCredentials));
        coordinator.run(|_| async { Ok(()) }).await.unwrap();
        assert_eq!(first.await, Err(IggyError::InvalidCredentials));
        assert_eq!(second.await, Err(IggyError::InvalidCredentials));
    }

    #[tokio::test]
    async fn concurrent_connect_callers_share_the_owners_result() {
        let coordinator = Arc::new(ConnectCoordinator::new());
        let operations = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let owner = {
            let coordinator = Arc::clone(&coordinator);
            let operations = Arc::clone(&operations);
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                coordinator
                    .run(|abandoned| async move {
                        assert!(!abandoned);
                        operations.fetch_add(1, Ordering::SeqCst);
                        started.notify_one();
                        release.notified().await;
                        Err(IggyError::InvalidCredentials)
                    })
                    .await
            })
        };
        started.notified().await;
        let waiter = {
            let coordinator = Arc::clone(&coordinator);
            let operations = Arc::clone(&operations);
            tokio::spawn(async move {
                coordinator
                    .run(|_| async move {
                        operations.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .await
            })
        };
        tokio::task::yield_now().await;
        release.notify_one();

        assert!(matches!(
            owner.await.unwrap(),
            Err(IggyError::InvalidCredentials)
        ));
        assert!(matches!(
            waiter.await.unwrap(),
            Err(IggyError::InvalidCredentials)
        ));
        assert_eq!(operations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_cancelled_connect_releases_waiters_and_marks_cleanup_needed() {
        let coordinator = Arc::new(ConnectCoordinator::new());
        let started = Arc::new(Notify::new());
        let owner = {
            let coordinator = Arc::clone(&coordinator);
            let started = Arc::clone(&started);
            tokio::spawn(async move {
                coordinator
                    .run(|_| async move {
                        started.notify_one();
                        std::future::pending::<Result<(), IggyError>>().await
                    })
                    .await
            })
        };
        started.notified().await;
        let waiter_abandoned = Arc::new(AtomicBool::new(false));
        let waiter = {
            let coordinator = Arc::clone(&coordinator);
            let marker = Arc::clone(&waiter_abandoned);
            tokio::spawn(async move {
                coordinator
                    .run(|abandoned| {
                        let marker = Arc::clone(&marker);
                        async move {
                            marker.store(abandoned, Ordering::SeqCst);
                            Ok(())
                        }
                    })
                    .await
            })
        };
        tokio::task::yield_now().await;
        owner.abort();

        assert!(matches!(waiter.await.unwrap(), Ok(())));
        assert!(waiter_abandoned.load(Ordering::SeqCst));
        let observed_abandoned = Arc::new(AtomicBool::new(false));
        let marker = Arc::clone(&observed_abandoned);
        coordinator
            .run(|abandoned| {
                let marker = Arc::clone(&marker);
                async move {
                    marker.store(abandoned, Ordering::SeqCst);
                    Ok(())
                }
            })
            .await
            .unwrap();
        assert!(!observed_abandoned.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn given_cancelled_owner_when_waiter_wakes_should_observe_on_cancel_already_ran() {
        let coordinator = Arc::new(ConnectCoordinator::new());
        let started = Arc::new(Notify::new());
        let cleaned_up = Arc::new(AtomicBool::new(false));
        let owner = {
            let coordinator = Arc::clone(&coordinator);
            let started = Arc::clone(&started);
            let cleaned_up = Arc::clone(&cleaned_up);
            tokio::spawn(async move {
                coordinator
                    .run_with_cancel(
                        |_| async move {
                            started.notify_one();
                            std::future::pending::<Result<(), IggyError>>().await
                        },
                        move || cleaned_up.store(true, Ordering::SeqCst),
                    )
                    .await
            })
        };
        started.notified().await;

        let saw_cleanup = Arc::new(AtomicBool::new(false));
        let waiter = {
            let coordinator = Arc::clone(&coordinator);
            let cleaned_up = Arc::clone(&cleaned_up);
            let saw_cleanup = Arc::clone(&saw_cleanup);
            tokio::spawn(async move {
                coordinator
                    .run_with_cancel(
                        |_| {
                            let cleaned = cleaned_up.load(Ordering::SeqCst);
                            let saw_cleanup = Arc::clone(&saw_cleanup);
                            async move {
                                saw_cleanup.store(cleaned, Ordering::SeqCst);
                                Ok(())
                            }
                        },
                        || {},
                    )
                    .await
            })
        };
        tokio::task::yield_now().await;
        owner.abort();

        waiter.await.unwrap().unwrap();
        assert!(saw_cleanup.load(Ordering::SeqCst));
    }

    #[test]
    fn test_normalize_address() {
        assert_eq!(normalize_address("localhost:8090"), "127.0.0.1:8090");
        assert_eq!(normalize_address("LOCALHOST:8090"), "127.0.0.1:8090");
        assert_eq!(normalize_address("[::]:8090"), "[::1]:8090");
    }
}
