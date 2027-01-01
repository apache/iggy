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

//! The links of a shard to the geo peers that this cluster dials.
//!
//! Every shard holds one [`PeerLink`] per peer with link settings, see
//! [`PeerLinks::peer_link`]. A link belongs to the shard that built it,
//! because its connections run on that shard's runtime.
//!
//! A link dials socket addresses only: a shard cannot resolve a host name.
//! The node resolves the names off the shards and publishes the addresses of
//! each peer in a [`SharedLinkAddresses`]. A shard builds its link from what
//! is published, and builds it again when that changes. A link also reports
//! the host names under which the peer lists nodes that it has no address
//! for, and the shard asks the node to resolve them.
//!
//! Before anything of a peer is trusted, the cluster that the link reached
//! has to prove which one it is, see [`PeerLinks::verified`]. The check runs
//! on the first use of a link and again whenever the link holds another
//! session, because a new session can be one on another cluster: the peer's
//! address may lead somewhere else by then. The cluster has to name the
//! peer's origin as its `[geo] origin`. Its `cluster_uid` has to stay the one
//! that the first check of this process read, on any shard: a cluster that
//! was built again under the same origin holds other logs under the same
//! names and ids.
//!
//! What the node knows of a link is one [`SharedLinkStatus`] for all its
//! shards. Each shard that uses the link reports what it finds, so the status
//! is the last finding of any of them.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use iggy_binary_protocol::codes::GET_CLUSTER_IDENTITY_CODE;
use iggy_binary_protocol::requests::system::get_cluster_identity::GetClusterIdentityRequest;
use iggy_binary_protocol::responses::system::get_cluster_identity::{
    ClusterIdentityResponse, PeerIdentityResponse,
};
use iggy_common::Credentials;
use peer_link::{LinkError, PeerLink, PeerLinkSettings, PeerSession, PeerTlsSettings};
use tracing::{info, warn};

use crate::metrics::ShardMetrics;
use crate::peers::SharedPeerStatus;

/// How often one call of [`PeerLinks::verified`] asks the peer which cluster
/// it is, when the link changes its session while the answer is on its way.
const IDENTITY_ATTEMPTS: usize = 3;

/// How a shard dials one peer and signs in, without the addresses.
#[derive(Clone)]
pub struct LinkDial {
    /// `None` connects in plain TCP.
    pub tls: Option<PeerTlsSettings>,
    /// Credentials presented to the peer when opening a session.
    pub credentials: Credentials,
    /// How long to wait for a connection to a peer node.
    pub connect_timeout: Duration,
    /// How long a request may wait for its reply.
    pub request_timeout: Duration,
}

/// The addresses of one peer as the node resolved them last.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkAddresses {
    /// Where a link first connects.
    pub seeds: Vec<SocketAddr>,
    /// Every address of each host name that a seed or the peer's list of its
    /// nodes names, the address a listed node is dialled at first.
    pub hosts: Vec<(String, IpAddr)>,
}

/// The addresses of one peer for every shard, and the host names that the
/// shards ask the node to resolve.
///
/// The node's resolver publishes, and every shard reads. A lock taken here
/// is held for a copy and never across a wait.
#[derive(Clone, Default)]
pub struct SharedLinkAddresses {
    book: Arc<Mutex<AddressBook>>,
    wake: ResolverWake,
}

#[derive(Default)]
struct AddressBook {
    /// Counts the changes of `addresses`.
    version: u64,
    addresses: LinkAddresses,
    /// Host names that links found in the peer's list of its nodes.
    wanted: BTreeSet<String>,
    /// Set once a recovery-only link is no longer needed, so the DNS thread
    /// stops resolving its host names.
    retired: bool,
}

/// Wakes the node's resolver before its next round is due.
#[derive(Clone, Default)]
pub struct ResolverWake(Arc<(Mutex<bool>, Condvar)>);

impl ResolverWake {
    /// Ask for a round now.
    pub fn wake(&self) {
        let (asked, changed) = &*self.0;
        *asked.lock().unwrap_or_else(PoisonError::into_inner) = true;
        changed.notify_all();
    }

    /// Wait until a round is asked for, at most `timeout`.
    pub fn wait(&self, timeout: Duration) {
        let (asked, changed) = &*self.0;
        let (mut asked, _) = changed
            .wait_timeout_while(
                asked.lock().unwrap_or_else(PoisonError::into_inner),
                timeout,
                |asked| !*asked,
            )
            .unwrap_or_else(PoisonError::into_inner);
        *asked = false;
    }
}

impl SharedLinkAddresses {
    /// The addresses of a peer whose every shard wakes the resolver through
    /// `wake`.
    #[must_use]
    pub fn new(addresses: LinkAddresses, wake: ResolverWake) -> Self {
        Self {
            book: Arc::new(Mutex::new(AddressBook {
                version: 0,
                addresses,
                wanted: BTreeSet::new(),
                retired: false,
            })),
            wake,
        }
    }

    fn book(&self) -> std::sync::MutexGuard<'_, AddressBook> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts the changes that [`Self::publish`] made.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.book().version
    }

    /// The addresses and the count of their changes.
    #[must_use]
    pub fn read(&self) -> (u64, LinkAddresses) {
        let book = self.book();
        (book.version, book.addresses.clone())
    }

    /// Replace the addresses. Returns whether they changed.
    #[must_use]
    pub fn publish(&self, addresses: LinkAddresses) -> bool {
        let mut book = self.book();
        if book.addresses == addresses {
            return false;
        }
        book.addresses = addresses;
        book.version += 1;
        true
    }

    /// Ask the node to resolve `hosts` too. A name it already knows of costs
    /// nothing.
    pub fn want_hosts(&self, hosts: &[String]) {
        if hosts.is_empty() {
            return;
        }
        let added = {
            let mut book = self.book();
            hosts
                .iter()
                .filter(|host| !book.wanted.contains(*host))
                .cloned()
                .collect::<Vec<_>>()
                .into_iter()
                .fold(false, |_, host| book.wanted.insert(host))
        };
        if added {
            self.wake.wake();
        }
    }

    /// The host names that the shards asked for.
    #[must_use]
    pub fn wanted_hosts(&self) -> Vec<String> {
        self.book().wanted.iter().cloned().collect()
    }

    /// Stop resolving host names for this peer once it is no longer needed.
    pub fn retire(&self) {
        let mut book = self.book();
        if !book.retired {
            book.retired = true;
            drop(book);
            self.wake.wake();
        }
    }

    /// Whether the node retired this peer's resolver entry.
    #[must_use]
    pub fn is_retired(&self) -> bool {
        self.book().retired
    }
}

/// What the node last found of the link to one peer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum LinkState {
    /// The peer has no link settings, so this cluster pulls nothing from it.
    #[default]
    NotConfigured,
    /// No shard reached the peer yet, or the cluster it reached does not
    /// name an origin or a `cluster_uid` yet.
    Connecting,
    /// The last check reached the cluster that the peer's origin names.
    Connected,
    /// The last call got no answer from any node of the peer, or no address
    /// of the peer is resolved.
    Unreachable,
    /// The peer refused the credentials, the permission or the command.
    Refused,
    /// The cluster that the link reached names another origin, or another
    /// `cluster_uid` than the first check of this process read.
    WrongCluster,
}

impl LinkState {
    pub(crate) const ALL: [Self; 6] = [
        Self::NotConfigured,
        Self::Connecting,
        Self::Connected,
        Self::Unreachable,
        Self::Refused,
        Self::WrongCluster,
    ];

    /// The value of the `state` label of the `geo_link_state` gauge.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::NotConfigured => "not_configured",
            Self::Connecting => "connecting",
            Self::Connected => "connected",
            Self::Unreachable => "unreachable",
            Self::Refused => "refused",
            Self::WrongCluster => "wrong_cluster",
        }
    }
}

/// What the node knows of the link to one peer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LinkStatus {
    /// The link state most recently reported by any shard.
    pub state: LinkState,
    /// The cluster that the first check of this process verified. Later
    /// checks accept no other.
    pub cluster_uid: Option<u128>,
    /// The last successor of `cluster_uid` that the link refused because
    /// the operator did not name it, which the node warned of.
    pub refused_successor: Option<u128>,
}

/// The [`LinkStatus`] of one peer for every shard of the node.
#[derive(Clone, Default)]
pub struct SharedLinkStatus(Arc<Mutex<LinkStatus>>);

impl SharedLinkStatus {
    /// The status of a peer with link settings that no shard dialled yet.
    #[must_use]
    pub fn configured() -> Self {
        Self(Arc::new(Mutex::new(LinkStatus {
            state: LinkState::Connecting,
            cluster_uid: None,
            refused_successor: None,
        })))
    }

    /// A snapshot of the last link check across the node's shards.
    #[must_use]
    pub fn get(&self) -> LinkStatus {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns whether the state changed.
    fn set_state(&self, state: LinkState) -> bool {
        let mut status = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let changed = status.state != state;
        status.state = state;
        changed
    }

    /// Record `successor` as the peer's cluster in place of `predecessor`,
    /// or as the first one. Returns the recorded one, which stays when a
    /// check recorded another cluster than `predecessor` meanwhile.
    fn follow_successor(&self, predecessor: u128, successor: u128) -> u128 {
        let mut status = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match status.cluster_uid {
            Some(recorded) if recorded != predecessor => recorded,
            _ => *status.cluster_uid.insert(successor),
        }
    }

    /// Record `successor` as the last one that the link refused. Returns
    /// whether it is another one than before, so that every shard of the
    /// node warns of it once between them.
    fn refuse_successor(&self, successor: u128) -> bool {
        let mut status = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        status.refused_successor.replace(successor) != Some(successor)
    }

    /// Record `cluster_uid` as the peer's cluster unless a check recorded
    /// one before. Returns the recorded one.
    fn expect_cluster(&self, cluster_uid: u128) -> u128 {
        *self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cluster_uid
            .get_or_insert(cluster_uid)
    }
}

/// What a cluster's answer to `GetClusterIdentity` says of a link that
/// expects the peer `origin`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum IdentityVerdict {
    /// The cluster is the peer.
    Verified { cluster_uid: u128 },
    /// The cluster is the peer: it took back in an origin recovery the
    /// store of `predecessor`, the cluster that an earlier check read.
    Successor {
        cluster_uid: u128,
        predecessor: u128,
    },
    /// The cluster sets no origin, or committed no metadata operation yet,
    /// so it has no `cluster_uid`. A later check can pass.
    NotReady,
    /// The cluster is another one: it names the origin `found`.
    WrongOrigin { found: String },
    /// The cluster names the peer's origin, but it is not the cluster
    /// `expected` that an earlier check of this process read.
    WrongCluster { expected: u128, found: u128 },
}

impl IdentityVerdict {
    /// Judge `identity` for a link to the peer `origin`, whose earlier
    /// checks in this process read the cluster `expected`.
    #[must_use]
    fn of(origin: &str, expected: Option<u128>, identity: &ClusterIdentityResponse) -> Self {
        if identity.geo_origin.is_empty() {
            return Self::NotReady;
        }
        if identity.geo_origin != origin {
            return Self::WrongOrigin {
                found: identity.geo_origin.clone(),
            };
        }
        match (identity.cluster_uid, expected) {
            (None, _) => Self::NotReady,
            (Some(found), Some(expected))
                if found != expected && identity.predecessors.contains(&expected) =>
            {
                Self::Successor {
                    cluster_uid: found,
                    predecessor: expected,
                }
            }
            (Some(found), Some(expected)) if found != expected => {
                Self::WrongCluster { expected, found }
            }
            (Some(cluster_uid), _) => Self::Verified { cluster_uid },
        }
    }
}

/// Why a shard cannot use the link to a peer now.
#[derive(Debug, Clone, thiserror::Error)]
pub enum LinkUnusable {
    /// The peer has no configured link.
    #[error("the peer has no link settings")]
    NotConfigured,
    /// The link cannot dial a usable address for the peer.
    #[error("no address of the peer is resolved yet, or its link settings cannot build a link")]
    NoAddress,
    /// The peer has not published its origin and cluster identity yet.
    #[error("the cluster that the link reached names no geo origin or no cluster_uid yet")]
    NotReady,
    /// The endpoint serves a different geo origin.
    #[error("the cluster that the link reached names the origin {found:?}")]
    WrongOrigin {
        /// Origin returned by the endpoint.
        found: String,
    },
    /// The endpoint serves a different cluster under the expected origin.
    #[error(
        "the cluster that the link reached is {found:032x}, and the peer was {expected:032x} \
         when this node first reached it"
    )]
    WrongCluster {
        /// Cluster UID verified earlier by this node.
        expected: u128,
        /// Cluster UID returned by the endpoint.
        found: u128,
    },
    /// The peer claims succession before the store identity checks have verified it.
    #[error(
        "the cluster that the link reached, {successor:032x}, names itself the successor of \
         {predecessor:032x}, and the identity checks of the peer's store did not prove it yet"
    )]
    SuccessorUnproven {
        /// Previously verified cluster UID.
        predecessor: u128,
        /// Cluster UID claiming to have recovered the predecessor.
        successor: u128,
    },
    /// The operator has not accepted the successor named by the peer.
    #[error(
        "the cluster that the link reached, {successor:032x}, names itself the successor of \
         {predecessor:032x}, and the peer's link.accept_successor_uid does not name it"
    )]
    SuccessorNotAccepted {
        /// Previously verified cluster UID.
        predecessor: u128,
        /// Cluster UID claiming to have recovered the predecessor.
        successor: u128,
    },
    /// The peer link failed during the identity check.
    #[error(transparent)]
    Link(#[from] LinkError),
}

impl LinkUnusable {
    /// Whether the link can become usable without a change of the settings
    /// of either cluster.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::NoAddress | Self::NotReady | Self::SuccessorUnproven { .. } => true,
            Self::NotConfigured
            | Self::WrongOrigin { .. }
            | Self::WrongCluster { .. }
            | Self::SuccessorNotAccepted { .. } => false,
            Self::Link(error) => error.is_retryable(),
        }
    }
}

/// A link whose peer proved to be the cluster that its origin names.
#[derive(Clone)]
pub struct VerifiedLink {
    link: PeerLink,
    session: PeerSession,
    cluster_uid: u128,
    recovery: Rc<PeerRecovery>,
}

/// What the peer's cluster says of the origin recoveries it made.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PeerRecovery {
    /// The clusters that it succeeds.
    pub predecessors: Vec<u128>,
    /// The highest revision that a topic it restored can have, see
    /// [`PeerIdentityResponse::restored_revision`].
    pub restored_revision: Option<u64>,
}

impl VerifiedLink {
    /// The underlying link, which may reconnect after the identity check.
    #[must_use]
    pub const fn link(&self) -> &PeerLink {
        &self.link
    }

    /// The link bound to the checked session, for the writes that must reach
    /// the checked cluster. Its calls fail with [`LinkError::SessionChanged`]
    /// once the link holds another session, which [`PeerLinks::verified`]
    /// checks again before it hands the link out.
    #[must_use]
    pub fn checked_link(&self) -> PeerLink {
        self.link.bound_to(self.session)
    }

    /// The `cluster_uid` of the cluster that the link reached. A caller
    /// that holds data of the peer compares it with the cluster that the
    /// data came from, which committed metadata records for a shadow
    /// stream.
    #[must_use]
    pub const fn cluster_uid(&self) -> u128 {
        self.cluster_uid
    }

    /// The origin recoveries of the peer, as its identity named them when
    /// this session was checked. One that ended since is not in it, see
    /// [`PeerLinks::check_again`].
    #[must_use]
    pub fn recovery(&self) -> &PeerRecovery {
        &self.recovery
    }

    /// The session that was checked. Answers kept from one session need
    /// not continue those of another, which can reach another node.
    #[must_use]
    pub const fn session(&self) -> PeerSession {
        self.session
    }

    /// Whether the link still holds the session that was checked. A caller
    /// asks after the calls whose answers it is about to keep: `true` says
    /// that the checked cluster gave every one of them.
    #[must_use]
    pub fn is_current(&self) -> bool {
        self.link.session() == Some(self.session)
    }
}

/// One peer of the node as [`PeerLinks::new`] takes it.
pub struct PeerLinkEntry {
    /// The peer's `geo.origin`.
    pub origin: String,
    /// `None` for a peer without link settings.
    pub dial: Option<LinkDial>,
    /// Addresses published by the node's resolver for this peer.
    pub addresses: SharedLinkAddresses,
    /// Peer identity and connection state shared by the node's shards.
    pub status: SharedLinkStatus,
    /// What the identity checks of the peer's store found, `None` for a peer
    /// whose store the node does not read. The link takes a successor of
    /// the peer's cluster only once these checks verified it: they follow
    /// the recovery record in the peer's store, which a cluster recovered
    /// from a copy of that store cannot write.
    pub store_status: Option<SharedPeerStatus>,
    /// The successor of the peer's cluster that the operator named in the
    /// peer's `link.accept_successor_uid`, see [`accepts_successor`].
    pub accepted_successor: Option<u128>,
    /// Whether only an origin recovery dials the peer: nothing is pulled
    /// from it, and [`PeerLinks::origins`] and [`PeerLinks::is_configured`]
    /// leave it out.
    pub recovery_only: bool,
}

/// Whether a link may follow `successor` as the cluster that recovered the
/// peer, given `accepted`, the successor that the operator named.
///
/// A cluster restored from a copy of the peer's store names the peer's
/// cluster among its predecessors as the real successor does. Of a peer
/// whose store the node reads, `reads_store`, the recovery record tells them
/// apart, so a peer without a named successor follows what the record
/// proves, and one with it follows only the named one. Of a peer that the
/// node only dials, only the operator can, so the link follows no successor
/// unless it is named.
#[must_use]
pub fn accepts_successor(accepted: Option<u128>, reads_store: bool, successor: u128) -> bool {
    accepted.map_or(reads_store, |accepted| accepted == successor)
}

/// The links of one shard to the node's geo peers.
#[derive(Default)]
pub struct PeerLinks {
    peers: Vec<LinkedPeer>,
    metrics: Option<ShardMetrics>,
}

struct LinkedPeer {
    origin: String,
    dial: Option<LinkDial>,
    addresses: SharedLinkAddresses,
    status: SharedLinkStatus,
    store_status: Option<SharedPeerStatus>,
    accepted_successor: Option<u128>,
    recovery_only: bool,
    built: RefCell<Option<Built>>,
    /// The session of the built link that passed the identity check, with
    /// the cluster it reached.
    checked: Cell<Option<(PeerSession, u128)>>,
    /// The recoveries that the last check that passed read.
    recovery: RefCell<Rc<PeerRecovery>>,
    /// One check at a time. The others wait for its verdict.
    checking: futures::lock::Mutex<()>,
    /// Incremented after each identity check finishes, so callers that queued
    /// behind a check that failed share its failure instead of re-dialling
    /// serially.
    check_epoch: Cell<u64>,
    /// The error of the check at `check_epoch`, when it failed.
    last_check_error: RefCell<Option<(u64, LinkUnusable)>>,
    /// The version of the addresses that built no link, so the log names
    /// the failure once.
    unbuildable: Cell<Option<u64>>,
}

/// The link of a peer with the addresses it was built from.
struct Built {
    version: u64,
    addresses: LinkAddresses,
    link: PeerLink,
}

impl PeerLinks {
    /// The links of a shard to `peers`. `metrics` exports the state of each
    /// link.
    #[must_use]
    pub fn new(peers: Vec<PeerLinkEntry>, metrics: ShardMetrics) -> Self {
        Self {
            peers: peers
                .into_iter()
                .map(|peer| LinkedPeer {
                    origin: peer.origin,
                    dial: peer.dial,
                    addresses: peer.addresses,
                    status: peer.status,
                    store_status: peer.store_status,
                    accepted_successor: peer.accepted_successor,
                    recovery_only: peer.recovery_only,
                    built: RefCell::new(None),
                    checked: Cell::new(None),
                    recovery: RefCell::new(Rc::default()),
                    checking: futures::lock::Mutex::new(()),
                    check_epoch: Cell::new(0),
                    last_check_error: RefCell::new(None),
                    unbuildable: Cell::new(None),
                })
                .collect(),
            metrics: Some(metrics),
        }
    }

    /// Build the link of every regular peer whose addresses are resolved. A
    /// link with a CA file reads the file when it is built, so a shard calls
    /// this before it serves. Recovery-only links build lazily when a
    /// recovery dials them.
    pub fn build(&self) {
        for peer in &self.peers {
            if !peer.recovery_only {
                let _: Option<PeerLink> = Self::link_of(peer);
            }
        }
    }

    /// Close and drop every recovery-only link on this shard and retire its
    /// DNS resolver entry once the store is verified.
    pub fn close_recovery_links(&self) {
        for peer in &self.peers {
            if !peer.recovery_only {
                continue;
            }
            if let Some(built) = peer.built.borrow_mut().take() {
                built.link.close();
            }
            peer.checked.set(None);
            peer.addresses.retire();
        }
    }

    /// Whether the peer `origin` has link settings that pull from it.
    #[must_use]
    pub fn is_configured(&self, origin: &str) -> bool {
        self.peer(origin)
            .is_some_and(|peer| peer.dial.is_some() && !peer.recovery_only)
    }

    /// The origins of the peers with link settings that pull from them, in
    /// the order of the configuration.
    pub fn origins(&self) -> impl Iterator<Item = &str> {
        self.peers
            .iter()
            .filter(|peer| peer.dial.is_some() && !peer.recovery_only)
            .map(|peer| peer.origin.as_str())
    }

    /// Whether an origin recovery can ask the peer `origin`: it has link
    /// settings, also ones that only the recovery dials.
    #[must_use]
    pub fn reaches_for_recovery(&self, origin: &str) -> bool {
        self.peer(origin).is_some_and(|peer| peer.dial.is_some())
    }

    /// The origins that an origin recovery asks: every peer with link
    /// settings, also one that only the recovery dials, in the order of the
    /// configuration.
    pub fn recovery_origins(&self) -> impl Iterator<Item = &str> {
        self.peers
            .iter()
            .filter(|peer| peer.dial.is_some())
            .map(|peer| peer.origin.as_str())
    }

    /// The successor of the peer `origin` that the operator named, see
    /// [`accepts_successor`].
    #[must_use]
    pub fn accepted_successor(&self, origin: &str) -> Option<u128> {
        self.peer(origin)?.accepted_successor
    }

    /// What the node last found of the link to the peer `origin`, `None`
    /// for an origin that is no peer.
    #[must_use]
    pub fn status(&self, origin: &str) -> Option<LinkStatus> {
        self.peer(origin).map(|peer| peer.status.get())
    }

    /// This shard's link to the peer `origin`, built when there is none or
    /// when the node resolved other addresses for the peer. `None` for a
    /// peer without link settings, and while no address of it is resolved.
    ///
    /// The link is not checked: use [`Self::verified`] for anything that
    /// trusts what the peer answers.
    #[must_use]
    pub fn peer_link(&self, origin: &str) -> Option<PeerLink> {
        Self::link_of(self.peer(origin)?)
    }

    /// This shard's link to the peer `origin`, once the cluster it reaches
    /// proved to be that peer.
    ///
    /// Costs nothing while the link holds the session that the last check
    /// ran in. Otherwise it asks the peer which cluster it is, which waits
    /// for the peer up to the link's request timeout.
    ///
    /// # Errors
    /// [`LinkUnusable`] names why nothing of the peer can be trusted now.
    pub async fn verified(&self, origin: &str) -> Result<VerifiedLink, LinkUnusable> {
        let peer = self.peer(origin).ok_or(LinkUnusable::NotConfigured)?;
        if peer.dial.is_none() {
            return Err(LinkUnusable::NotConfigured);
        }
        let Some(link) = Self::link_of(peer) else {
            self.transition(peer, LinkState::Unreachable, "no address is resolved");
            return Err(LinkUnusable::NoAddress);
        };
        if let Some(verified) = Self::checked(peer, &link) {
            return Ok(verified);
        }
        let before_epoch = peer.check_epoch.get();
        let _checking = peer.checking.lock().await;
        if let Some(verified) = Self::checked(peer, &link) {
            return Ok(verified);
        }
        if peer.check_epoch.get() != before_epoch
            && let Some((epoch, error)) = peer.last_check_error.borrow().as_ref()
            && *epoch == peer.check_epoch.get()
        {
            return Err(error.clone());
        }
        let outcome = self.verify_under_lock(peer, link).await;
        let epoch = peer.check_epoch.get().wrapping_add(1);
        peer.check_epoch.set(epoch);
        match &outcome {
            Ok(_) => *peer.last_check_error.borrow_mut() = None,
            Err(error) => *peer.last_check_error.borrow_mut() = Some((epoch, error.clone())),
        }
        outcome
    }

    async fn verify_under_lock(
        &self,
        peer: &LinkedPeer,
        link: PeerLink,
    ) -> Result<VerifiedLink, LinkUnusable> {
        for _ in 0..IDENTITY_ATTEMPTS {
            if link.session().is_none() {
                let connected = link.connect().await;
                peer.addresses.want_hosts(&link.unresolved_hosts());
                connected.map_err(|error| self.failed(peer, error))?;
            }
            let Some(session) = link.session() else {
                continue;
            };
            let answer: PeerIdentityResponse = link
                .call(GET_CLUSTER_IDENTITY_CODE, &GetClusterIdentityRequest)
                .await
                .map_err(|error| self.failed(peer, error))?;
            peer.addresses.want_hosts(&link.unresolved_hosts());
            // The answer came in `session` only when the link held it
            // before and after the call.
            if link.session() != Some(session) {
                continue;
            }
            return self.judge(peer, link, session, &answer);
        }
        Err(self.failed(peer, LinkError::ConnectionLost))
    }

    /// [`Self::verified`] with a new identity check, whatever the last one
    /// said: a cluster can finish an origin recovery after the link checked
    /// it, in the same session.
    ///
    /// # Errors
    /// As [`Self::verified`].
    pub async fn check_again(&self, origin: &str) -> Result<VerifiedLink, LinkUnusable> {
        if let Some(peer) = self.peer(origin) {
            peer.checked.set(None);
        }
        self.verified(origin).await
    }

    /// Report that a call through the link to `origin` failed with `error`,
    /// so the node's status of the link follows what its users see. An
    /// error that says nothing of the link, such as a refusal of one
    /// request, changes nothing.
    pub fn note_failure(&self, origin: &str, error: &LinkError) {
        if let Some(peer) = self.peer(origin)
            && peer.dial.is_some()
        {
            if let Some(built) = &*peer.built.borrow() {
                peer.addresses.want_hosts(&built.link.unresolved_hosts());
            }
            if let Some(state) = failure_state(error) {
                self.transition(peer, state, &error.to_string());
            }
        }
    }

    /// Judge the identity that a sign-in on the side of the link to `origin`
    /// read, which named another cluster than the last check did. The last
    /// check stands no longer either way.
    ///
    /// # Errors
    /// [`LinkUnusable`] when the identity is not one the link may follow,
    /// reported as a mismatch where it names another cluster.
    pub fn admit_separate(
        &self,
        origin: &str,
        identity: &ClusterIdentityResponse,
    ) -> Result<(), LinkUnusable> {
        let peer = self.peer(origin).ok_or(LinkUnusable::NotConfigured)?;
        peer.checked.set(None);
        let expected = peer.status.get().cluster_uid;
        self.admit_identity(peer, expected, identity).map(drop)
    }

    fn peer(&self, origin: &str) -> Option<&LinkedPeer> {
        self.peers.iter().find(|peer| peer.origin == origin)
    }

    /// The verdict of the last check, while it still stands: the link holds
    /// the session it ran in, and no shard reported a failure since.
    fn checked(peer: &LinkedPeer, link: &PeerLink) -> Option<VerifiedLink> {
        let (session, cluster_uid) = peer.checked.get()?;
        (link.session() == Some(session) && peer.status.get().state == LinkState::Connected).then(
            || VerifiedLink {
                link: link.clone(),
                session,
                cluster_uid,
                recovery: Rc::clone(&peer.recovery.borrow()),
            },
        )
    }

    fn judge(
        &self,
        peer: &LinkedPeer,
        link: PeerLink,
        session: PeerSession,
        answer: &PeerIdentityResponse,
    ) -> Result<VerifiedLink, LinkUnusable> {
        let identity = &answer.identity;
        let expected = peer.status.get().cluster_uid;
        let cluster_uid = self.admit_identity(peer, expected, identity)?;
        let recovery = Rc::new(PeerRecovery {
            predecessors: identity.predecessors.clone(),
            restored_revision: answer.restored_revision,
        });
        *peer.recovery.borrow_mut() = Rc::clone(&recovery);
        peer.checked.set(Some((session, cluster_uid)));
        self.transition(peer, LinkState::Connected, &identity.name);
        Ok(VerifiedLink {
            link,
            session,
            cluster_uid,
            recovery,
        })
    }

    /// The cluster that `identity` proves the link to `peer` reached, judged
    /// against `expected`, the cluster that the node's status named when
    /// this check read it. A refusal forgets the last check and reports why.
    fn admit_identity(
        &self,
        peer: &LinkedPeer,
        expected: Option<u128>,
        identity: &ClusterIdentityResponse,
    ) -> Result<u128, LinkUnusable> {
        let unusable = match IdentityVerdict::of(&peer.origin, expected, identity) {
            IdentityVerdict::Verified { cluster_uid: found } => {
                // Another shard can record its first cluster between the
                // read of `expected` and this one.
                let cluster_uid = peer.status.expect_cluster(found);
                if cluster_uid == found {
                    return Ok(cluster_uid);
                }
                LinkUnusable::WrongCluster {
                    expected: cluster_uid,
                    found,
                }
            }
            IdentityVerdict::Successor {
                cluster_uid: found,
                predecessor,
            } => {
                if let Some(store) = &peer.store_status
                    && store.get().identity.readable() != Some(found)
                {
                    store.request_check();
                    let unproven = LinkUnusable::SuccessorUnproven {
                        predecessor,
                        successor: found,
                    };
                    peer.checked.set(None);
                    self.transition(peer, LinkState::Connecting, &unproven.to_string());
                    return Err(unproven);
                }
                if !accepts_successor(peer.accepted_successor, peer.store_status.is_some(), found) {
                    return Err(self.refuse_successor(peer, predecessor, found));
                }
                let cluster_uid = peer.status.follow_successor(predecessor, found);
                if cluster_uid == found {
                    info!(
                        origin = peer.origin.as_str(),
                        predecessor = format!("{predecessor:032x}"),
                        successor = format!("{found:032x}"),
                        "a geo peer took back the store of the cluster that the link reached \
                         before; the link follows it as that cluster's successor"
                    );
                    return Ok(cluster_uid);
                }
                LinkUnusable::WrongCluster {
                    expected: cluster_uid,
                    found,
                }
            }
            IdentityVerdict::NotReady => {
                peer.checked.set(None);
                self.transition(
                    peer,
                    LinkState::Connecting,
                    "the cluster names no geo origin or no cluster_uid yet",
                );
                return Err(LinkUnusable::NotReady);
            }
            IdentityVerdict::WrongOrigin { found } => LinkUnusable::WrongOrigin { found },
            IdentityVerdict::WrongCluster { expected, found } => {
                LinkUnusable::WrongCluster { expected, found }
            }
        };
        peer.checked.set(None);
        self.mismatched(peer, &unusable);
        Err(unusable)
    }

    /// Refuse `successor`, which the operator did not name, and warn of it
    /// once. The link waits as it does for a peer that is not ready: the
    /// cluster that it reached may be the real successor, and the operator
    /// has to tell.
    fn refuse_successor(
        &self,
        peer: &LinkedPeer,
        predecessor: u128,
        successor: u128,
    ) -> LinkUnusable {
        let refused = LinkUnusable::SuccessorNotAccepted {
            predecessor,
            successor,
        };
        peer.checked.set(None);
        if peer.status.refuse_successor(successor) {
            warn!(
                origin = peer.origin.as_str(),
                predecessor = format!("{predecessor:032x}"),
                successor = format!("{successor:032x}"),
                accepted = peer
                    .accepted_successor
                    .map_or_else(|| "none".to_owned(), |uid| format!("{uid:032x}")),
                to_accept = format!("link.accept_successor_uid = \"{successor:032x}\""),
                "the link to a geo peer reached a cluster that names itself the successor of \
                 the peer's cluster, and does not follow it; once the operator confirmed that \
                 this cluster recovered the peer, set to_accept in the peer's [[geo.peers]] \
                 entry on every node and restart them"
            );
        }
        self.transition(peer, LinkState::Connecting, &refused.to_string());
        refused
    }

    fn mismatched(&self, peer: &LinkedPeer, unusable: &LinkUnusable) {
        if let Some(metrics) = &self.metrics {
            metrics.inc_geo_link_identity_mismatches(&peer.origin);
        }
        self.transition(peer, LinkState::WrongCluster, &unusable.to_string());
    }

    fn failed(&self, peer: &LinkedPeer, error: LinkError) -> LinkUnusable {
        peer.checked.set(None);
        let state = failure_state(&error).unwrap_or(LinkState::Refused);
        self.transition(peer, state, &error.to_string());
        LinkUnusable::Link(error)
    }

    /// Move the node's status of the link to `state`, and log and export the
    /// change. A state that the link already has does neither.
    fn transition(&self, peer: &LinkedPeer, state: LinkState, detail: &str) {
        if !peer.status.set_state(state) {
            return;
        }
        if let Some(metrics) = &self.metrics {
            metrics.set_geo_link_state(&peer.origin, state.label());
        }
        let origin = peer.origin.as_str();
        match state {
            LinkState::Connected => info!(
                origin,
                cluster = detail,
                "the link to a geo peer reached the cluster that its origin names"
            ),
            LinkState::Connecting => info!(
                origin,
                detail, "the link to a geo peer waits for the peer to be ready"
            ),
            LinkState::Unreachable => warn!(
                origin,
                detail, "the link to a geo peer does not reach the peer; nothing is pulled from it"
            ),
            LinkState::Refused => warn!(
                origin,
                detail, "a geo peer refused the link; nothing is pulled from it"
            ),
            LinkState::WrongCluster => warn!(
                origin,
                detail,
                "the link to a geo peer reached another cluster; nothing of it is used until \
                 the link reaches the peer again"
            ),
            LinkState::NotConfigured => {}
        }
    }

    /// The link of `peer`, built from the addresses that the node published
    /// last.
    fn link_of(peer: &LinkedPeer) -> Option<PeerLink> {
        let dial = peer.dial.as_ref()?;
        let published_version = peer.addresses.version();
        if let Some(built) = &*peer.built.borrow()
            && built.version == published_version
        {
            peer.addresses.want_hosts(&built.link.unresolved_hosts());
            return Some(built.link.clone());
        }
        let (version, addresses) = peer.addresses.read();
        let mut built = peer.built.borrow_mut();
        if let Some(built) = built.as_mut()
            && built.addresses == addresses
        {
            built.version = version;
            return Some(built.link.clone());
        }
        if addresses.seeds.is_empty() || peer.unbuildable.get() == Some(version) {
            return None;
        }
        let mut settings = PeerLinkSettings::new(addresses.seeds.clone(), dial.credentials.clone());
        settings.host_addresses.clone_from(&addresses.hosts);
        settings.tls.clone_from(&dial.tls);
        settings.connect_timeout = dial.connect_timeout;
        settings.request_timeout = dial.request_timeout;
        match PeerLink::new(settings) {
            Ok(link) => {
                // The new link starts a session of its own, which the next
                // use checks.
                peer.checked.set(None);
                peer.unbuildable.set(None);
                *built = Some(Built {
                    version,
                    addresses,
                    link: link.clone(),
                });
                Some(link)
            }
            Err(error) => {
                peer.unbuildable.set(Some(version));
                warn!(
                    origin = peer.origin,
                    %error,
                    "the link settings of a geo peer build no link; nothing is pulled from it"
                );
                None
            }
        }
    }
}

/// The state that a failed call leaves the link in, `None` for a failure of
/// the one request.
const fn failure_state(error: &LinkError) -> Option<LinkState> {
    match error {
        LinkError::Unreachable
        | LinkError::ConnectionLost
        | LinkError::Timeout
        | LinkError::Transient(_)
        | LinkError::NotCommitted
        | LinkError::NotPrimary => Some(LinkState::Unreachable),
        LinkError::Permission(_) => Some(LinkState::Refused),
        LinkError::Fenced
        | LinkError::NotRead
        | LinkError::Rejected(_)
        | LinkError::Protocol(_)
        | LinkError::InvalidRequest(_)
        | LinkError::SessionChanged
        | LinkError::Settings(_) => None,
    }
}

#[cfg(test)]
mod tests {
    #![expect(
        clippy::shadow_unrelated,
        reason = "tests check the resulting state at each step"
    )]

    use super::*;
    use crate::peers::{PeerIdentity, PeerStatus};
    use secrecy::SecretString;

    const PEER_UID: u128 = 0x0b0b;
    const OTHER_UID: u128 = 0x0c0c;

    fn identity(origin: &str, cluster_uid: Option<u128>) -> ClusterIdentityResponse {
        ClusterIdentityResponse {
            name: "cluster".to_owned(),
            geo_origin: origin.to_owned(),
            cluster_uid,
            predecessors: Vec::new(),
        }
    }

    fn successor(cluster_uid: u128, predecessors: &[u128]) -> ClusterIdentityResponse {
        ClusterIdentityResponse {
            predecessors: predecessors.to_vec(),
            ..identity("dc-b", Some(cluster_uid))
        }
    }

    const NEXT_UID: u128 = 0x0d0d;

    #[test]
    fn given_a_cluster_that_names_the_first_one_its_predecessor_when_judged_should_take_it_as_the_successor()
     {
        assert_eq!(
            IdentityVerdict::of("dc-b", Some(PEER_UID), &successor(OTHER_UID, &[PEER_UID])),
            IdentityVerdict::Successor {
                cluster_uid: OTHER_UID,
                predecessor: PEER_UID
            }
        );
        assert_eq!(
            IdentityVerdict::of("dc-b", Some(PEER_UID), &successor(PEER_UID, &[OTHER_UID])),
            IdentityVerdict::Verified {
                cluster_uid: PEER_UID
            }
        );
        assert_eq!(
            IdentityVerdict::of("dc-b", Some(PEER_UID), &successor(NEXT_UID, &[OTHER_UID])),
            IdentityVerdict::WrongCluster {
                expected: PEER_UID,
                found: NEXT_UID
            }
        );
    }

    #[test]
    fn given_two_recoveries_in_a_row_when_admitted_should_follow_each_successor_and_refuse_a_skipped_one()
     {
        let store = SharedPeerStatus::default();
        let links = PeerLinks::new(
            vec![PeerLinkEntry {
                store_status: Some(store.clone()),
                ..entry("dc-b", Some(dial()), &["127.0.0.1:8090"])
            }],
            ShardMetrics::for_shard(),
        );
        let peer = links.peer("dc-b").expect("the peer");
        let admit = |answer: &ClusterIdentityResponse| {
            links.admit_identity(peer, peer.status.get().cluster_uid, answer)
        };

        assert_eq!(
            admit(&identity("dc-b", Some(PEER_UID))).ok(),
            Some(PEER_UID)
        );
        assert!(matches!(
            admit(&successor(NEXT_UID, &[OTHER_UID])),
            Err(LinkUnusable::WrongCluster {
                expected: PEER_UID,
                found: NEXT_UID
            })
        ));
        store.set(store_verified(OTHER_UID));
        assert_eq!(
            admit(&successor(OTHER_UID, &[PEER_UID])).ok(),
            Some(OTHER_UID)
        );
        assert_eq!(peer.status.get().cluster_uid, Some(OTHER_UID));
        assert!(matches!(
            admit(&identity("dc-b", Some(PEER_UID))),
            Err(LinkUnusable::WrongCluster {
                expected: OTHER_UID,
                found: PEER_UID
            })
        ));
        store.set(store_verified(NEXT_UID));
        assert_eq!(
            admit(&successor(NEXT_UID, &[OTHER_UID])).ok(),
            Some(NEXT_UID)
        );
        assert_eq!(peer.status.get().cluster_uid, Some(NEXT_UID));
    }

    #[test]
    fn given_another_shard_moved_to_another_cluster_when_a_successor_is_followed_should_keep_that_one()
     {
        let status = SharedLinkStatus::configured();
        assert_eq!(status.expect_cluster(PEER_UID), PEER_UID);

        assert_eq!(status.follow_successor(OTHER_UID, NEXT_UID), PEER_UID);
        assert_eq!(status.follow_successor(PEER_UID, NEXT_UID), NEXT_UID);
        assert_eq!(status.get().cluster_uid, Some(NEXT_UID));
    }

    fn dial() -> LinkDial {
        LinkDial {
            tls: None,
            credentials: Credentials::UsernamePassword(
                "link".to_owned(),
                SecretString::from("secret".to_owned()),
            ),
            connect_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(2),
        }
    }

    fn entry(origin: &str, dial: Option<LinkDial>, seeds: &[&str]) -> PeerLinkEntry {
        let addresses = LinkAddresses {
            seeds: seeds.iter().map(|seed| seed.parse().unwrap()).collect(),
            hosts: Vec::new(),
        };
        PeerLinkEntry {
            origin: origin.to_owned(),
            status: if dial.is_some() {
                SharedLinkStatus::configured()
            } else {
                SharedLinkStatus::default()
            },
            dial,
            addresses: SharedLinkAddresses::new(addresses, ResolverWake::default()),
            store_status: None,
            accepted_successor: None,
            recovery_only: false,
        }
    }

    /// What the identity checks of a peer's store found once they verified
    /// `cluster_uid`.
    fn store_verified(cluster_uid: u128) -> PeerStatus {
        PeerStatus {
            identity: PeerIdentity::Verified { cluster_uid },
            ..PeerStatus::default()
        }
    }

    #[test]
    fn given_a_named_successor_and_a_read_store_when_asked_should_accept_by_the_table() {
        for (accepted, reads_store, expected) in [
            (None, false, false),
            (None, true, true),
            (Some(OTHER_UID), false, true),
            (Some(OTHER_UID), true, true),
            (Some(NEXT_UID), false, false),
            (Some(NEXT_UID), true, false),
        ] {
            assert_eq!(
                accepts_successor(accepted, reads_store, OTHER_UID),
                expected,
                "{accepted:?} {reads_store}"
            );
        }
    }

    #[test]
    fn given_a_link_only_peer_without_a_named_successor_when_a_successor_answers_should_refuse_it()
    {
        let links = PeerLinks::new(
            vec![entry("dc-b", Some(dial()), &["127.0.0.1:8090"])],
            ShardMetrics::for_shard(),
        );
        let peer = links.peer("dc-b").expect("the peer");
        let admit = |answer: &ClusterIdentityResponse| {
            links.admit_identity(peer, peer.status.get().cluster_uid, answer)
        };
        assert_eq!(
            admit(&identity("dc-b", Some(PEER_UID))).ok(),
            Some(PEER_UID)
        );

        let refused = admit(&successor(OTHER_UID, &[PEER_UID]));

        assert!(
            matches!(
                &refused,
                Err(error @ LinkUnusable::SuccessorNotAccepted {
                    predecessor: PEER_UID,
                    successor: OTHER_UID
                }) if !error.is_retryable()
            ),
            "{refused:?}"
        );
        let status = peer.status.get();
        assert_eq!(status.cluster_uid, Some(PEER_UID));
        assert_eq!(status.state, LinkState::Connecting);
        assert_eq!(status.refused_successor, Some(OTHER_UID));
        assert_eq!(
            admit(&identity("dc-b", Some(PEER_UID))).ok(),
            Some(PEER_UID),
            "the peer's cluster is still taken"
        );
    }

    #[test]
    fn given_a_link_only_peer_with_a_named_successor_when_a_successor_answers_should_follow_only_that_one()
     {
        let links = PeerLinks::new(
            vec![PeerLinkEntry {
                accepted_successor: Some(NEXT_UID),
                ..entry("dc-b", Some(dial()), &["127.0.0.1:8090"])
            }],
            ShardMetrics::for_shard(),
        );
        let peer = links.peer("dc-b").expect("the peer");
        let admit = |answer: &ClusterIdentityResponse| {
            links.admit_identity(peer, peer.status.get().cluster_uid, answer)
        };
        assert_eq!(
            admit(&identity("dc-b", Some(PEER_UID))).ok(),
            Some(PEER_UID)
        );
        assert_eq!(links.accepted_successor("dc-b"), Some(NEXT_UID));

        let refused = admit(&successor(OTHER_UID, &[PEER_UID]));
        let Err(error @ LinkUnusable::SuccessorNotAccepted { .. }) = &refused else {
            panic!("{refused:?}");
        };
        let shown = error.to_string();
        assert!(shown.contains(&format!("{OTHER_UID:032x}")), "{shown}");
        assert!(shown.contains("link.accept_successor_uid"), "{shown}");
        assert_eq!(peer.status.get().refused_successor, Some(OTHER_UID));
        assert_eq!(peer.status.get().cluster_uid, Some(PEER_UID));

        assert_eq!(
            admit(&successor(NEXT_UID, &[PEER_UID])).ok(),
            Some(NEXT_UID)
        );
        assert_eq!(peer.status.get().cluster_uid, Some(NEXT_UID));
    }

    #[test]
    fn given_refused_successors_when_noted_should_warn_once_per_successor() {
        let status = SharedLinkStatus::configured();

        assert!(
            status.refuse_successor(OTHER_UID),
            "the first refusal warns"
        );
        assert!(!status.refuse_successor(OTHER_UID), "a repeat does not");
        assert!(status.refuse_successor(NEXT_UID), "another successor warns");
        assert!(status.refuse_successor(OTHER_UID));
    }

    #[test]
    fn given_a_peer_whose_store_is_read_and_a_named_successor_when_a_successor_answers_should_need_both_proofs()
     {
        let store = SharedPeerStatus::default();
        let links = PeerLinks::new(
            vec![PeerLinkEntry {
                store_status: Some(store.clone()),
                accepted_successor: Some(OTHER_UID),
                ..entry("dc-b", Some(dial()), &["127.0.0.1:8090"])
            }],
            ShardMetrics::for_shard(),
        );
        let peer = links.peer("dc-b").expect("the peer");
        let admit = |answer: &ClusterIdentityResponse| {
            links.admit_identity(peer, peer.status.get().cluster_uid, answer)
        };
        assert_eq!(
            admit(&identity("dc-b", Some(PEER_UID))).ok(),
            Some(PEER_UID)
        );

        store.set(store_verified(PEER_UID));
        assert!(matches!(
            admit(&successor(OTHER_UID, &[PEER_UID])),
            Err(LinkUnusable::SuccessorUnproven { .. })
        ));
        store.set(store_verified(NEXT_UID));
        assert!(matches!(
            admit(&successor(NEXT_UID, &[PEER_UID])),
            Err(LinkUnusable::SuccessorNotAccepted {
                successor: NEXT_UID,
                ..
            })
        ));
        assert_eq!(peer.status.get().cluster_uid, Some(PEER_UID));

        store.set(store_verified(OTHER_UID));
        assert_eq!(
            admit(&successor(OTHER_UID, &[PEER_UID])).ok(),
            Some(OTHER_UID)
        );
    }

    #[test]
    fn given_a_peer_whose_store_is_read_when_a_successor_answers_should_take_it_only_once_the_store_checks_verified_it()
     {
        let store = SharedPeerStatus::default();
        let links = PeerLinks::new(
            vec![PeerLinkEntry {
                store_status: Some(store.clone()),
                ..entry("dc-b", Some(dial()), &["127.0.0.1:8090"])
            }],
            ShardMetrics::for_shard(),
        );
        let peer = links.peer("dc-b").expect("the peer");
        let admit = |answer: &ClusterIdentityResponse| {
            links.admit_identity(peer, peer.status.get().cluster_uid, answer)
        };
        assert_eq!(
            admit(&identity("dc-b", Some(PEER_UID))).ok(),
            Some(PEER_UID)
        );
        for store_found in [None, Some(PEER_UID)] {
            store.set(store_found.map_or_else(PeerStatus::default, store_verified));
            let refused = admit(&successor(OTHER_UID, &[PEER_UID]));
            assert!(
                matches!(
                    &refused,
                    Err(error @ LinkUnusable::SuccessorUnproven {
                        predecessor: PEER_UID,
                        successor: OTHER_UID
                    }) if error.is_retryable()
                ),
                "{refused:?}"
            );
            assert_eq!(peer.status.get().cluster_uid, Some(PEER_UID));
            assert!(store.take_check_request(), "the store is checked at once");
        }

        store.set(store_verified(OTHER_UID));
        assert_eq!(
            admit(&successor(OTHER_UID, &[PEER_UID])).ok(),
            Some(OTHER_UID)
        );
        assert_eq!(peer.status.get().cluster_uid, Some(OTHER_UID));
    }

    #[test]
    fn given_the_peers_origin_and_a_cluster_uid_when_judged_should_verify_the_cluster() {
        for expected in [None, Some(PEER_UID)] {
            assert_eq!(
                IdentityVerdict::of("dc-b", expected, &identity("dc-b", Some(PEER_UID))),
                IdentityVerdict::Verified {
                    cluster_uid: PEER_UID
                }
            );
        }
    }

    #[test]
    fn given_no_origin_or_no_cluster_uid_when_judged_should_not_be_ready() {
        for answer in [identity("", Some(PEER_UID)), identity("dc-b", None)] {
            assert_eq!(
                IdentityVerdict::of("dc-b", Some(PEER_UID), &answer),
                IdentityVerdict::NotReady
            );
        }
    }

    #[test]
    fn given_another_origin_when_judged_should_name_it_whatever_the_cluster_uid() {
        for cluster_uid in [None, Some(PEER_UID)] {
            assert_eq!(
                IdentityVerdict::of("dc-b", Some(PEER_UID), &identity("dc-c", cluster_uid)),
                IdentityVerdict::WrongOrigin {
                    found: "dc-c".to_owned()
                }
            );
        }
    }

    #[test]
    fn given_another_cluster_uid_than_the_first_when_judged_should_refuse_the_cluster() {
        assert_eq!(
            IdentityVerdict::of("dc-b", Some(PEER_UID), &identity("dc-b", Some(OTHER_UID))),
            IdentityVerdict::WrongCluster {
                expected: PEER_UID,
                found: OTHER_UID
            }
        );
    }

    #[test]
    fn given_a_status_when_a_second_cluster_is_expected_should_keep_the_first() {
        let status = SharedLinkStatus::configured();

        assert_eq!(status.expect_cluster(PEER_UID), PEER_UID);
        assert_eq!(status.expect_cluster(OTHER_UID), PEER_UID);
        assert_eq!(status.get().cluster_uid, Some(PEER_UID));
    }

    #[test]
    fn given_another_shard_recorded_another_cluster_when_a_check_admits_its_own_should_refuse_and_count_it()
     {
        let links = PeerLinks::new(
            vec![entry("dc-b", Some(dial()), &["127.0.0.1:8090"])],
            ShardMetrics::for_shard(),
        );
        let peer = links.peer("dc-b").expect("the peer");
        // This check read no cluster, and another shard recorded its own
        // before this one got its answer.
        let expected = peer.status.get().cluster_uid;
        assert_eq!(peer.status.expect_cluster(OTHER_UID), OTHER_UID);

        let refused = links.admit_identity(peer, expected, &identity("dc-b", Some(PEER_UID)));

        assert!(matches!(
            refused,
            Err(LinkUnusable::WrongCluster {
                expected: OTHER_UID,
                found: PEER_UID
            })
        ));
        assert_eq!(peer.status.get().cluster_uid, Some(OTHER_UID));
        assert_eq!(peer.status.get().state, LinkState::WrongCluster);
        assert!(peer.checked.get().is_none());
        let metrics = links.metrics.as_ref().expect("metrics");
        assert_eq!(metrics.geo_link_identity_mismatches_value("dc-b"), 1);
        assert_eq!(metrics.geo_link_state_value("dc-b"), Some("wrong_cluster"));

        let admitted = links.admit_identity(
            peer,
            peer.status.get().cluster_uid,
            &identity("dc-b", Some(OTHER_UID)),
        );
        assert_eq!(admitted.ok(), Some(OTHER_UID));
        assert_eq!(metrics.geo_link_identity_mismatches_value("dc-b"), 1);
    }

    #[test]
    fn given_a_link_that_only_a_recovery_dials_when_asked_should_pull_nothing_over_it_and_hand_it_to_the_recovery()
     {
        let links = PeerLinks {
            metrics: None,
            ..PeerLinks::new(
                vec![
                    entry("dc-b", Some(dial()), &["127.0.0.1:8090"]),
                    entry("dc-c", None, &[]),
                    PeerLinkEntry {
                        recovery_only: true,
                        ..entry("dc-q", Some(dial()), &["127.0.0.1:8091"])
                    },
                ],
                ShardMetrics::for_shard(),
            )
        };

        assert!(links.is_configured("dc-b"));
        assert!(!links.is_configured("dc-q"));
        assert_eq!(links.origins().collect::<Vec<_>>(), ["dc-b"]);
        assert!(links.reaches_for_recovery("dc-b"));
        assert!(links.reaches_for_recovery("dc-q"));
        assert!(!links.reaches_for_recovery("dc-c"));
        assert!(!links.reaches_for_recovery("dc-z"));
        assert_eq!(
            links.recovery_origins().collect::<Vec<_>>(),
            ["dc-b", "dc-q"]
        );
        assert!(links.peer_link("dc-q").is_some());
    }

    #[test]
    fn given_peers_with_and_without_link_settings_when_asked_should_hand_out_one_link_per_peer() {
        let links = PeerLinks {
            metrics: None,
            ..PeerLinks::new(
                vec![
                    entry("dc-b", Some(dial()), &["127.0.0.1:8090"]),
                    entry("dc-c", None, &[]),
                    entry("dc-d", Some(dial()), &[]),
                ],
                ShardMetrics::for_shard(),
            )
        };
        links.build();

        assert!(links.is_configured("dc-b"));
        assert!(!links.is_configured("dc-c"));
        assert!(!links.is_configured("dc-e"));
        assert_eq!(links.origins().collect::<Vec<_>>(), ["dc-b", "dc-d"]);
        let first = links.peer_link("dc-b").expect("a link");
        let second = links.peer_link("dc-b").expect("the same link");
        assert_eq!(first.nodes(), second.nodes());
        assert_eq!(first.nodes().len(), 1);
        assert!(links.peer_link("dc-c").is_none());
        assert!(links.peer_link("dc-d").is_none(), "no address yet");
        assert!(links.peer_link("dc-e").is_none());
        assert_eq!(
            links.status("dc-c").map(|status| status.state),
            Some(LinkState::NotConfigured)
        );
        assert_eq!(
            links.status("dc-b").map(|status| status.state),
            Some(LinkState::Connecting)
        );
    }

    #[test]
    fn given_new_addresses_when_asked_should_build_the_link_again_and_keep_it_for_the_same_ones() {
        let peer = entry("dc-b", Some(dial()), &["127.0.0.1:8090"]);
        let addresses = peer.addresses.clone();
        let links = PeerLinks {
            metrics: None,
            ..PeerLinks::new(vec![peer], ShardMetrics::for_shard())
        };
        let seeds = |links: &PeerLinks| -> Vec<SocketAddr> {
            links
                .peer_link("dc-b")
                .expect("a link")
                .nodes()
                .iter()
                .map(|node| node.address)
                .collect()
        };
        assert_eq!(seeds(&links), ["127.0.0.1:8090".parse().unwrap()]);

        let moved = LinkAddresses {
            seeds: vec!["127.0.0.2:8090".parse().unwrap()],
            hosts: vec![("node.peer".to_owned(), "127.0.0.2".parse().unwrap())],
        };
        assert!(addresses.publish(moved.clone()));
        assert!(!addresses.publish(moved));

        assert_eq!(seeds(&links), ["127.0.0.2:8090".parse().unwrap()]);
        assert_eq!(addresses.version(), 1);
    }

    #[test]
    fn given_wanted_hosts_when_asked_twice_should_keep_each_once_and_wake_the_resolver() {
        let wake = ResolverWake::default();
        let addresses = SharedLinkAddresses::new(LinkAddresses::default(), wake.clone());

        addresses.want_hosts(&["node-b.peer".to_owned(), "node-c.peer".to_owned()]);
        addresses.want_hosts(&["node-b.peer".to_owned()]);

        assert_eq!(addresses.wanted_hosts(), ["node-b.peer", "node-c.peer"]);
        // Asked for already, so the wait returns at once.
        let before = std::time::Instant::now();
        wake.wait(Duration::from_secs(30));
        assert!(before.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn given_a_failed_call_when_noted_should_set_the_state_only_for_a_failure_of_the_link() {
        let links = PeerLinks {
            metrics: None,
            ..PeerLinks::new(
                vec![entry("dc-b", Some(dial()), &["127.0.0.1:8090"])],
                ShardMetrics::for_shard(),
            )
        };
        let state = |links: &PeerLinks| links.status("dc-b").unwrap().state;

        links.note_failure("dc-b", &LinkError::Fenced);
        assert_eq!(state(&links), LinkState::Connecting);
        links.note_failure("dc-b", &LinkError::SessionChanged);
        assert_eq!(state(&links), LinkState::Connecting);
        links.note_failure("dc-b", &LinkError::Unreachable);
        assert_eq!(state(&links), LinkState::Unreachable);
        links.note_failure(
            "dc-b",
            &LinkError::Permission(iggy_common::IggyError::Unauthorized),
        );
        assert_eq!(state(&links), LinkState::Refused);
    }

    #[test]
    fn given_each_link_state_should_have_a_label_of_its_own() {
        let labels: BTreeSet<&str> = LinkState::ALL.iter().map(|state| state.label()).collect();

        assert_eq!(labels.len(), LinkState::ALL.len());
    }

    #[test]
    fn given_recovery_only_links_when_built_and_closed_should_build_lazily_and_retire_addresses() {
        let regular = entry("dc-b", Some(dial()), &["127.0.0.1:8090"]);
        let regular_addresses = regular.addresses.clone();
        let mut recovery = entry("dc-q", Some(dial()), &["127.0.0.2:8090"]);
        recovery.recovery_only = true;
        let recovery_addresses = recovery.addresses.clone();

        let links = PeerLinks::new(vec![regular, recovery], ShardMetrics::for_shard());
        links.build();

        assert!(
            links.peer("dc-b").unwrap().built.borrow().is_some(),
            "regular peer links build eagerly"
        );
        assert!(
            links.peer("dc-q").unwrap().built.borrow().is_none(),
            "recovery-only links must not build eagerly"
        );
        assert!(links.peer_link("dc-q").is_some(), "recovery dials lazily");
        assert!(links.peer("dc-q").unwrap().built.borrow().is_some());

        links.close_recovery_links();

        assert!(
            links.peer("dc-q").unwrap().built.borrow().is_none(),
            "closing drops recovery-only built links"
        );
        assert!(
            recovery_addresses.is_retired(),
            "closing retires recovery-only DNS entries"
        );
        assert!(
            links.peer("dc-b").unwrap().built.borrow().is_some() && !regular_addresses.is_retired(),
            "regular peer links remain intact"
        );
    }
}
