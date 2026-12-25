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

//! Shared shard-0 HTTP state: the [`HttpInner`] bridge (shard handle, JWT
//! issuer, per-credential VSR session table, cluster roster) plus the axum
//! `State` newtype and the per-response view-header stamp.

use crate::cluster_meta::ClusterRoster;
use crate::consumer_group::lease::{ConsumerGroupLiveness, SessionActivity};
use crate::dispatch::session_ops::{submit_logout_on_owner, submit_register_on_owner};
use crate::external_auth::{AccountRejection, validate_provisioned_account};
use crate::http::admission::RelayTargets;
use crate::http::error::{AuthError, ReadError, primary_http_authority, primary_redirect_location};
use crate::http::jwt::{JwtManager, TrustedIssuer};
use crate::http::metrics::HttpMetrics;
use crate::http::peer::PeerResolver;
use crate::http::relay_proof::RelayKey;
use crate::http::session::{
    BarrierEntry, FIRST_REQUEST_ID, FRESH_ENTRY_WATERMARK, HttpSession, RegistrationBarrier,
    forget_if_same, live_entry, sweep_expired,
};
use crate::shell::ServerShard;
use crate::store_identity::own_cluster_uid;
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use axum::response::Response;
use configs::cluster::MAX_CLUSTER_REPLICAS;
use configs::server::ServerConfig;
use consensus::{Consensus, MetadataHandle, VsrConsensus};
use futures::channel::oneshot;
use iggy_binary_protocol::requests::users::login_register::{CredentialProof, RegisterRequest};
use iggy_common::{ClusterIdentity, ClusterMetadata, IggyError, IggyTimestamp};
use iggy_common::{ReplicaEndpoint, StorageIncarnation};
use message_bus::InstanceToken;
use message_bus::MessageBus;
use metadata::MetadataSubmitError;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::ClusterState;
use send_wrapper::SendWrapper;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::net::IpAddr;
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use tokio::sync::Mutex;
use tracing::warn;

/// Response header carrying the current VSR view number. Stamped by
/// `insert_view_header` on success and redirect responses only (never on
/// errors or public probes) while this node has live consensus.
/// A response relayed from the primary already carries the serving node's
/// view, which must win over the relaying follower's possibly stale one.
pub(in crate::http) const VIEW_HEADER: HeaderName = HeaderName::from_static("iggy-view");

/// Response header carrying the SERVING node's applied metadata op, stamped by
/// [`insert_view_header`] on the same responses as [`VIEW_HEADER`].
///
/// Load-bearing, not diagnostic: a follower that RELAYS a control-plane write
/// to the primary never runs the local write path, so nothing would record
/// what that caller was told committed, and its next unqualified GET - which
/// stays local - could answer from before its own write. The relay reads this
/// header off the primary's response and records it as the caller's floor (see
/// `http::forward`). Filled if absent, so a relayed response keeps the serving
/// node's number rather than the relaying follower's lower one.
///
/// The op is a floor, not the caller's exact commit: the primary applies a
/// metadata op before it replies, so its applied frontier at reply time is at
/// or above the op the caller now holds. Above means waiting for a few of
/// someone else's committed ops too, which is stronger than read-your-writes
/// and never weaker.
pub(in crate::http) const APPLIED_OP_HEADER: HeaderName =
    HeaderName::from_static("iggy-applied-op");

/// Response header attesting what durability a produce response proves:
/// The completed topic policy after an awaited quorum commit. If namespace
/// replacement prevents attesting its incarnation, report the proven quorum
/// guarantee. `none` means `?ack=none` dispatch acceptance.
pub(in crate::http) const DURABILITY_HEADER: HeaderName =
    HeaderName::from_static("iggy-durability");

struct RegisteredSessionGuard {
    shard: Rc<ServerShard>,
    identity: Option<(u128, u64)>,
}

impl Drop for RegisteredSessionGuard {
    fn drop(&mut self) {
        if let Some((client_id, epoch)) = self.identity {
            discard_registration(Rc::clone(&self.shard), client_id, epoch);
        }
    }
}

fn discard_registration(shard: Rc<ServerShard>, client_id: u128, epoch: u64) {
    compio::runtime::spawn(async move {
        if let Err(error) = submit_logout_on_owner(
            &shard,
            client_id,
            epoch,
            consensus::client_table::EXPIRED_SESSION_REQUEST_ID,
        )
        .await
        {
            warn!(
                ?error,
                client_id, epoch, "server HTTP: orphan registration awaits lease expiry"
            );
        }
    })
    .detach();
}

/// Per-user read-your-writes floors: the highest metadata op each user has
/// been told committed BY THIS NODE.
///
/// Keyed by user id, and held outside the session table, both deliberately. A
/// session entry is dropped outright when its VSR slot dies
/// ([`HttpInner::forget_session`]) or when the expiry sweep runs, and
/// `POST /users/refresh-token` answers with a fresh `jti` that registers no
/// session at all: a floor living in the session entry, or keyed by the
/// credential, reads `0` again in all three cases while the caller's bearer
/// stays valid - the stale read this exists to prevent, for exactly the
/// callers still holding a committed reply. Keying by user also bounds the
/// table by the user count instead of by every token ever minted.
///
/// One user's floor is shared by its credentials, which is stronger than
/// read-your-writes and never weaker: the extra ops a second credential waits
/// for are the same user's.
#[derive(Debug, Default)]
pub(in crate::http) struct MetadataWatermarks(RefCell<HashMap<u32, u64>>);

impl MetadataWatermarks {
    /// Highest metadata op `user_id` was told committed here, or `0` when it
    /// was told none - no write of its ever ran on this node, so there is
    /// nothing to read back.
    ///
    /// Deliberately not expiry-filtered: the number is a consistency floor,
    /// not a capability, and the request that consults it has already
    /// re-verified the bearer.
    ///
    /// Confines the `RefCell` borrow to this call, so it can never span the
    /// read gate's `.await`.
    pub(in crate::http) fn get(&self, user_id: u32) -> u64 {
        self.0.borrow().get(&user_id).copied().unwrap_or(0)
    }

    /// Raise `user_id`'s floor to `commit`. Monotone, so a reply that lands
    /// out of order (concurrent requests on one credential are legal) cannot
    /// lower it.
    ///
    /// Only COMMITTED metadata replies belong here; see
    /// [`crate::dispatch::submit::committed_reply_commit`] for what that
    /// excludes and why.
    pub(in crate::http) fn record(&self, user_id: u32, commit: u64) {
        let mut floors = self.0.borrow_mut();
        let floor = floors.entry(user_id).or_insert(0);
        *floor = (*floor).max(commit);
    }
}

/// Axum router state: shard-0's [`HttpInner`] behind an `Rc`, `!Send` yet
/// bridged into axum's `Send + Sync` requirement by `SendWrapper`. Sound
/// because the listener and every handler run on shard 0's compio thread - the
/// same thread that builds this state. Never touch it off that thread.
pub(in crate::http) type HttpState = SendWrapper<Rc<HttpInner>>;

/// Per-node forwarding context hung off `HttpInner`: the outbound client
/// (pinned-cert TLS when the listener serves HTTPS), the scheme it dials, the
/// request-body buffer bound, the key that proves a relay comes from a node,
/// the budget of the relays this node sends, and the separate budget of the
/// relays it serves as their hop target. A relayed deferred poll holds its
/// slots for its whole wait, so it takes them from a second pair of budgets.
/// Built by `http::forward::build_forward_state`; lives here so the state hub
/// never imports the forwarding middleware.
pub(in crate::http) struct ForwardState {
    /// Derived from the cluster-wide bearer key material, so `None` when none
    /// exists (no configured JWT secret, no cluster PSK). Then forwarding is
    /// off and every relay field is refused.
    pub(in crate::http) relay_key: Option<RelayKey>,
    pub(in crate::http) tls: Arc<rustls::ClientConfig>,
    pub(in crate::http) client: cyper::Client,
    pub(in crate::http) peers: PeerResolver,
    pub(in crate::http) owners: RefCell<HttpOwners>,
    /// Also read by the 307 redirect builder: the primary is assumed to serve
    /// the same scheme as this node (uniform cluster HTTP config).
    pub(in crate::http) scheme: &'static str,
    pub(in crate::http) body_limit: usize,
    pub(in crate::http) in_flight: Rc<Cell<u32>>,
    pub(in crate::http) deferred_in_flight: Rc<Cell<u32>>,
    pub(in crate::http) relay_targets: RelayTargets,
    pub(in crate::http) deferred_relay_targets: RelayTargets,
    pub(in crate::http) floor_reads: FloorReads,
}

/// This node's metadata floor reads, single flight. A read already sent can
/// miss an op acknowledged after it left, so it serves only the waiters that
/// came before it was sent. The waiters that come while it is in flight share
/// the next read, which the first of them sends once it ends.
#[derive(Default)]
pub(in crate::http) struct FloorReads {
    /// Reads sent so far, which also numbers each read.
    sent: Cell<u64>,
    in_flight: Cell<bool>,
    /// The number and outcome of the newest read that ended.
    ended: Cell<Option<(u64, ControlFlow<Option<u64>>)>>,
    /// Waiters parked until the read in flight ends.
    parked: RefCell<Vec<Waker>>,
}

impl FloorReads {
    /// The outcome of a read sent after this call. A waiter shares the read in
    /// flight only when it was sent after the waiter came, and otherwise sends
    /// the next one with `read` unless another waiter sent it first.
    pub(in crate::http) async fn read<F>(
        &self,
        read: impl FnOnce() -> F,
    ) -> ControlFlow<Option<u64>>
    where
        F: Future<Output = ControlFlow<Option<u64>>>,
    {
        let sent_before = self.sent.get();
        loop {
            if let Some((number, outcome)) = self.ended.get()
                && number > sent_before
            {
                return outcome;
            }
            if !self.in_flight.get() {
                break;
            }
            self.park().await;
        }
        let number = self.sent.get() + 1;
        self.sent.set(number);
        self.in_flight.set(true);
        let sending = SentFloorRead { reads: self };
        let outcome = read().await;
        self.ended.set(Some((number, outcome)));
        drop(sending);
        outcome
    }

    async fn park(&self) {
        let mut parked = false;
        poll_fn(|context| {
            if parked {
                return Poll::Ready(());
            }
            parked = true;
            self.parked.borrow_mut().push(context.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// The read in flight. Its drop ends it, also when its waiter is dropped
/// mid-read, and wakes the parked waiters so one of them sends the next read.
struct SentFloorRead<'a> {
    reads: &'a FloorReads,
}

impl Drop for SentFloorRead<'_> {
    fn drop(&mut self) {
        self.reads.in_flight.set(false);
        for waker in self.reads.parked.take() {
            waker.wake();
        }
    }
}

impl ForwardState {
    /// Without cluster-wide bearer key material a forwarded bearer would 401
    /// on the primary, so the middleware passes through and followers answer
    /// with the transient 503 instead.
    pub(in crate::http) const fn active(&self) -> bool {
        self.relay_key.is_some()
    }
}

/// Shared shard-0 HTTP state.
///
/// Groups the shard handle, the JWT issuer/verifier, and the per-credential VSR
/// session table so every handler and the [`Authenticated`] extractor reach
/// them through one axum `State`.
pub(in crate::http) struct HttpInner {
    pub(crate) session_liveness: Rc<RefCell<ConsumerGroupLiveness>>,
    pub(in crate::http) shard: Rc<ServerShard>,
    pub(in crate::http) jwt: JwtManager,
    /// Read-only server config for the snapshot collector (log directory +
    /// runtime config paths); the shard does not expose config on the read
    /// path.
    pub(in crate::http) server_config: Arc<ServerConfig>,
    /// Per-credential VSR sessions keyed by JWT `jti` / PAT hash. `RefCell` is
    /// sound here - shard 0 is single-threaded and the `SendWrapper` state
    /// bridge tolerates the `!Sync` interior - but the guard must never be held
    /// across an `.await` (see [`HttpInner::resolve_session`]).
    pub(in crate::http) sessions: RefCell<HashMap<String, Rc<HttpSession>>>,
    /// Per-key registration barrier: prevents a thundering herd of first
    /// requests for one credential from each running its own `Register`.
    pub(in crate::http) registrations: RegistrationBarrier,
    pub(in crate::http) roster: Rc<ClusterRoster>,
    /// Cap on live per-credential sessions: half the configured `[metadata]
    /// clients_table_max`, so HTTP sessions cannot crowd the TCP/QUIC/WS virtual
    /// clients out of the shared VSR client table. Read by `resolve_session`
    /// when admitting a fresh session.
    pub(in crate::http) max_http_sessions: usize,
    /// Awaited partition writes currently in flight across all sessions, gated
    /// by [`MAX_IN_FLIGHT_WRITES_GLOBAL`]. Only [`InFlightWriteGuard`] touches
    /// it, so every admission is paired with exactly one release.
    pub(in crate::http) in_flight_writes: Cell<u32>,
    /// Follower-to-primary forwarding context: outbound client, scheme, body
    /// bound, and its own in-flight budget (see `http::forward`).
    pub(in crate::http) forward: ForwardState,
    /// Legacy-parity metric registry served by the scrape route; the router's
    /// counting layer holds a clone of its request counter.
    pub(in crate::http) metrics: HttpMetrics,
    /// Per-user read-your-writes floors the read gate holds reads against.
    /// Behind `Rc` because the write path records from a detached task that
    /// outlives its handler by design (see `submit_committed`).
    pub(in crate::http) metadata_watermarks: Rc<MetadataWatermarks>,
}

pub(super) struct HttpPeer {
    pub(super) endpoint: ReplicaEndpoint,
    pub(super) client: cyper::Client,
    pub(super) peers: PeerResolver,
    incarnation: StorageIncarnation,
}

#[derive(Default)]
pub(in crate::http) struct HttpOwners {
    revision: Option<u64>,
    unavailable: u32,
    slots: [Option<Rc<HttpPeer>>; MAX_CLUSTER_REPLICAS],
}

impl HttpOwners {
    fn refresh(&mut self, cluster: &ClusterState, forward: &ForwardState) {
        if self.revision == Some(cluster.revision) {
            return;
        }
        let mut previous = std::mem::take(&mut self.slots);
        self.unavailable = cluster.released_slots();
        for peer in cluster.bound_nodes() {
            let slot = usize::from(peer.slot.get());
            // Even a replacement with HTTP disabled supersedes its roster entry.
            self.unavailable |= 1 << slot;
            let Ok(endpoint) = ReplicaEndpoint::new(&peer.endpoint.ip, peer.endpoint.http) else {
                continue;
            };
            // Cyper pools by URL authority. A different disk can inherit the same
            // name and port, but must never inherit connections or pending lookups.
            if let Some(old) = previous[slot].take()
                && old.incarnation == peer.bound_incarnation
                && old.endpoint == endpoint
            {
                self.slots[slot] = Some(old);
                continue;
            }
            let peers = PeerResolver::default();
            match peers.client(Arc::clone(&forward.tls)) {
                Ok(client) => {
                    self.slots[slot] = Some(Rc::new(HttpPeer {
                        endpoint,
                        client,
                        peers,
                        incarnation: peer.bound_incarnation,
                    }));
                }
                Err(error) => warn!(slot, %error, "could not build HTTP client for admitted peer"),
            }
        }
        self.revision = Some(cluster.revision);
    }

    fn get(
        &mut self,
        node: u8,
        roster: &ClusterRoster,
        forward: &ForwardState,
    ) -> Option<Rc<HttpPeer>> {
        let slot = self.slots.get_mut(usize::from(node))?;
        if slot.is_none() && self.unavailable & (1 << node) == 0 {
            *slot = Some(Rc::new(HttpPeer {
                endpoint: primary_http_authority(roster, node)?,
                client: forward.client.clone(),
                peers: forward.peers.clone(),
                incarnation: StorageIncarnation::UNBOUND,
            }));
        }
        slot.clone()
    }
}

impl HttpInner {
    pub(in crate::http) fn release_headers(&self) -> HeaderMap {
        let cluster = &self.server_config.cluster;
        let auth = if cluster.enabled && cluster.auth.enabled {
            "true"
        } else {
            "false"
        };
        self.shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|streams| {
                let activation = &streams.cluster.activation;
                let pending = activation
                    .active()
                    .map_or(0, |operation| operation.target_level);
                let mut headers = HeaderMap::new();
                let _auth = headers.insert("iggy-replica-auth", HeaderValue::from_static(auth));
                let _level = headers.insert(
                    "iggy-activation-level",
                    HeaderValue::from(activation.level()),
                );
                let _pending =
                    headers.insert("iggy-pending-activation", HeaderValue::from(pending));
                headers
            })
    }

    /// True when this shard-0 node is the current VSR metadata primary, i.e.
    /// `primary_index(current_view) == own_replica_id` - the check consensus
    /// `is_primary` already encapsulates over the live view and this replica's
    /// id. Absent consensus (never on shard 0 under VSR, only a no-replica
    /// build) is treated as not-primary so a linearizable read fails closed
    /// rather than serving possibly-stale local state as authoritative.
    pub(in crate::http) fn is_metadata_primary(&self) -> bool {
        self.metadata_primary_node() == Some(self.shard.replica_topology().self_replica_id)
    }

    /// True when this node is both in normal status and the primary. Used
    /// by the ext-auth gate to block callouts during view changes, matching
    /// the binary transport path in `session_ops::is_metadata_primary`.
    pub(in crate::http) fn is_normal_primary(&self) -> bool {
        self.is_metadata_primary()
            && self
                .shard
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(VsrConsensus::is_normal)
    }

    /// True when this node is the settled metadata primary: normal, unceded,
    /// not transferring, without an observed newer view, holding a fresh
    /// quorum lease, past its recovery barrier, and having applied its view
    /// start.
    pub(in crate::http) fn is_settled_metadata_primary(&self) -> bool {
        self.is_metadata_primary()
            && self
                .shard
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(|consensus| {
                    consensus::is_settled_primary(consensus)
                        && consensus.has_quorum_lease()
                        && consensus.applied_view_start()
                })
    }

    pub(in crate::http) fn metadata_primary_node(&self) -> Option<u8> {
        let metadata = self.shard.plane.metadata();
        let consensus = metadata.consensus.as_ref()?;
        metadata.mux_stm.streams().read(|streams| {
            streams
                .cluster
                .removed_metadata_voter(consensus.node_id())
                .map(|record| record.primary_node)
                .or_else(|| consensus.advertised_primary_node())
        })
    }

    pub(in crate::http) fn node_http_authority(&self, node: u8) -> Option<Rc<HttpPeer>> {
        let mut owners = self.forward.owners.borrow_mut();
        self.shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|streams| {
                owners.refresh(&streams.cluster, &self.forward);
                owners.get(node, &self.roster, &self.forward)
            })
    }

    pub(in crate::http) fn not_primary_read_error(
        &self,
        path_and_query: &str,
        client_ip: Option<IpAddr>,
    ) -> ReadError {
        let self_id = self.shard.replica_topology().self_replica_id;
        let primary = self.metadata_primary_node();
        if primary == Some(self_id)
            && self
                .shard
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(|group| !group.has_quorum_lease())
        {
            return ReadError::AwaitingQuorum;
        }
        let location = primary
            .filter(|&primary| primary != self_id)
            .and_then(|primary| {
                let peer = self.node_http_authority(primary)?;
                if peer.incarnation.is_bound() {
                    Some(format!(
                        "{}://{}{path_and_query}",
                        self.forward.scheme, peer.endpoint
                    ))
                } else {
                    primary_redirect_location(
                        &self.roster,
                        primary,
                        self.forward.scheme,
                        path_and_query,
                        client_ip,
                    )
                }
            });
        location.map_or(ReadError::NotPrimary, ReadError::RedirectToPrimary)
    }

    /// Resolve the VSR session for `key`, minting and Registering one on first
    /// use. Every later request bearing the same credential reuses it.
    ///
    /// Borrow discipline: the `RefCell` table guard is taken, read, and dropped
    /// WITHOUT crossing the `.await`. Holding it across the Register suspend
    /// would panic the moment a sibling shard-0 task borrowed the table while
    /// this one is parked (single-threaded `RefCell` + cooperative scheduling).
    pub(in crate::http) async fn resolve_session(
        &self,
        key: &str,
        user_id: u32,
        credential: CredentialProof,
        expiry: u64,
    ) -> Result<Rc<HttpSession>, AuthError> {
        loop {
            let _: u64 = ensure_active_user(&self.shard, user_id, &credential)?;
            let now = self.shard.bus.realtime_micros();
            if let Some(session) = self.live_session(key, now) {
                return Ok(session);
            }
            {
                let metadata = self.shard.plane.metadata();
                let mut registry = metadata.client_table.borrow_mut();
                for session in self
                    .sessions
                    .borrow()
                    .values()
                    .filter(|session| session.expiry > now)
                {
                    session.reattach(&mut registry);
                }
            }
            if let Some(session) = self.live_session(key, now) {
                return Ok(session);
            }

            // Miss. Serialize registration per credential so a herd of
            // concurrent first-requests runs one `Register`, not N.
            let (available_slots, torn) = {
                let mut table = self.sessions.borrow_mut();
                let torn = sweep_expired(&mut table, now);
                (self.max_http_sessions.saturating_sub(table.len()), torn)
            };
            self.teardown_reply_targets(torn);
            match self.registrations.enter(key, available_slots) {
                BarrierEntry::Full => return Err(AuthError::SessionUnavailable),
                BarrierEntry::Wait(waiter) => {
                    // Another first-request is registering this credential.
                    // Park until it finishes (its guard wakes us on drop),
                    // then loop to re-check the table for what it installed.
                    // The leader never sends: its guard drops the sender, so
                    // the wait always ends in `Canceled`.
                    let _: Option<()> = waiter.await.ok();
                }
                BarrierEntry::Lead(_guard) => {
                    // The guard reserves local capacity across Register and
                    // releases it on failure or cancellation, waking waiters.
                    let fresh = self
                        .register_session(key.to_owned(), user_id, credential, expiry)
                        .await?;
                    let _: Option<Rc<HttpSession>> = self
                        .sessions
                        .borrow_mut()
                        .insert(key.to_owned(), Rc::clone(&fresh));
                    return Ok(fresh);
                }
            }
        }
    }

    /// What a token issued now for `credential` proves, and the second its
    /// source personal access token expires at, `u64::MAX` for none. A token
    /// exchanged from a personal access token also proves the account's current
    /// revision, so a password change refuses it like any other issued token.
    /// Refused like [`ensure_active_user`].
    pub(in crate::http) fn issuable_credential(
        &self,
        user_id: u32,
        credential: &CredentialProof,
    ) -> Result<(CredentialProof, u64), IggyError> {
        let now = IggyTimestamp::from(self.shard.bus.realtime_micros());
        self.shard
            .plane
            .metadata()
            .mux_stm
            .users()
            .read(|users| {
                let deadline = users.credential_deadline_at(user_id, credential, now)?;
                let user = users.items.get(user_id as usize)?;
                let source_expiry = if deadline == u64::MAX {
                    u64::MAX
                } else {
                    IggyTimestamp::from(deadline).to_secs()
                };
                let issued = CredentialProof {
                    access_revision: user.access_revision,
                    ..*credential
                };
                Some((issued, source_expiry))
            })
            .ok_or(IggyError::Unauthenticated)
    }

    /// Whether `credential` names a revision of its account or a token this
    /// node has not applied. Revisions only grow and a token id is the op that
    /// created it, so until it applies that op the node cannot tell a token
    /// issued after a change from a revoked one.
    pub(in crate::http) fn lags_behind(
        &self,
        user_id: u32,
        credential: &CredentialProof,
        cluster_uid: u128,
    ) -> Result<bool, IggyError> {
        let Some(local_uid) = own_cluster_uid(&self.shard) else {
            return Ok(true);
        };
        if cluster_uid != local_uid {
            return Err(IggyError::Unauthenticated);
        }
        let applied_op = self.shard.plane.metadata().applied_frontier().get();
        Ok(self.shard.plane.metadata().mux_stm.users().read(|users| {
            let Some(user) = users
                .items
                .get(user_id as usize)
                .filter(|user| user.created_at.as_micros() == credential.user_created_at)
            else {
                return credential.access_revision.max(credential.token_id) > applied_op;
            };
            credential.access_revision > user.access_revision
                || (credential.token_id > applied_op
                    && users.token_of(user_id, credential.token_id).is_none())
        }))
    }

    /// The account a trusted issuer's tokens act as and its current proof: the
    /// user named by the issuer, looked up per request. See
    /// [`validate_provisioned_account`].
    pub(in crate::http) fn trusted_issuer_user(
        &self,
        issuer: &TrustedIssuer,
        started_at_op: u64,
    ) -> Result<(u32, CredentialProof), IggyError> {
        self.shard
            .plane
            .metadata()
            .mux_stm
            .users()
            .read(|users| {
                validate_provisioned_account(
                    users.user_by_name(&issuer.config.username),
                    started_at_op,
                )
            })
            .map_err(|rejection| {
                // A revision that moved during verification says nothing about the configured account.
                if rejection == AccountRejection::CredentialChanged {
                    return IggyError::TransientNotAccepted;
                }
                issuer.warn_invalid_account();
                IggyError::Unauthenticated
            })
    }

    /// Highest metadata op `user_id` was told committed here; see
    /// [`MetadataWatermarks`] for why the floor is per user and lives outside
    /// the session table.
    pub(in crate::http) fn metadata_watermark(&self, user_id: u32) -> u64 {
        self.metadata_watermarks.get(user_id)
    }

    /// Whether this node holds a live session for `key`, which
    /// [`Self::resolve_session`] returns without a `Register`.
    pub(in crate::http) fn has_live_session(&self, key: &str) -> bool {
        self.live_session(key, self.shard.bus.realtime_micros())
            .is_some()
    }

    /// Clone the live (non-expired) entry for `key`, if present. Confines the
    /// shared `RefCell` borrow to this call so it can never span an `.await`.
    fn live_session(&self, key: &str, now_micros: u64) -> Option<Rc<HttpSession>> {
        let session = live_entry(&self.sessions.borrow(), key, now_micros)?;
        session.activity.touch();
        Some(session)
    }

    /// Mint a shard-0 client id and run the VSR `Register` for a fresh session,
    /// retrying on a fresh id if the minted one turns out to be taken.
    ///
    /// The minter puts this boot's nonce above a per-process counter, so a fresh
    /// mint lands on an id that no other node and no earlier boot minted. That
    /// holds only while no cluster node runs server 0.9.0: it seeds its counter
    /// from the low 112 bits of live ids, nonce included, so it can mint the ids
    /// this node mints next. A fresh mint can still land on an occupied entry
    /// if a binary-transport client chose that id for itself (the TCP login
    /// path takes `client` off the wire), or if two boots drew the same nonce.
    /// That is cheap to detect and to fix: mint again. Bounded, because a run
    /// of collisions means the minter is wrong rather than unlucky, and looping
    /// would hide that.
    ///
    /// The two collision signals are asymmetric. A different owner is refused
    /// terminally by the register ownership gate. The SAME user is not refused
    /// at all -- it rebinds, silently inheriting a watermark written by another
    /// of that user's sessions, which would make this session's first writes
    /// read as duplicates and answer them from the other session's cache. A
    /// non-zero watermark on what should be a brand-new session is exactly that
    /// tell.
    async fn register_session(
        &self,
        key: String,
        user_id: u32,
        credential: CredentialProof,
        expiry: u64,
    ) -> Result<Rc<HttpSession>, AuthError> {
        /// A collision is rare enough that this many in a row means the minter
        /// is broken, and the 503 is the honest answer.
        const MINT_ATTEMPTS: u8 = 3;

        for attempt in 1..=MINT_ATTEMPTS {
            match self
                .register_session_once(key.clone(), user_id, credential, expiry)
                .await
            {
                Ok(session) => return Ok(session),
                Err(AuthError::SessionIdOwnedByAnotherUser | AuthError::SessionIdTaken)
                    if attempt < MINT_ATTEMPTS =>
                {
                    warn!(
                        attempt,
                        "server HTTP: minted client id was already registered; re-minting"
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Err(AuthError::SessionUnavailable)
    }

    /// One mint-and-Register attempt. `SessionIdTaken` means the id was live
    /// under this same user, so the caller should mint a different one.
    async fn register_session_once(
        &self,
        key: String,
        user_id: u32,
        credential: CredentialProof,
        expiry: u64,
    ) -> Result<Rc<HttpSession>, AuthError> {
        let coordinator = self
            .shard
            .coordinator()
            .ok_or(AuthError::SessionUnavailable)?;
        // Reuse the TCP accept path's minter: it draws from the same shard-0
        // `client_seq`, so an HTTP session id can never collide with a TCP
        // virtual client's and the shard-0 tag (top 16 bits == 0) is preserved.
        let client_id = coordinator.mint_shard_zero_client_id();
        let _: u64 = self.metrics.session_registers.inc();
        // Shared Register entry point; on shard 0 (always, for HTTP) it runs
        // `submit_register_in_process` directly on the metadata owner.
        //
        // Detached so a client disconnect cannot cancel the Register
        // mid-flight: the in-process submit drives shared consensus machinery
        // (pipeline push, WAL append, the `on_ack` commit loop), and hyper
        // drops this handler future the moment the HTTP peer disconnects.
        // A canceled submit used to strand consensus state mid-await; now the
        // detached task always drives it to completion and a disconnect only
        // drops the receiver half (same discipline as `submit_committed`).
        let (result_slot, committed) = oneshot::channel();
        let shard = Rc::clone(&self.shard);
        compio::runtime::spawn(async move {
            let registration = RegisterRequest {
                credential,
                bind_verifier: consensus::client_table::bind_verifier(
                    client_id,
                    user_id,
                    &rand::random(),
                ),
            };
            let result = submit_register_on_owner(&shard, client_id, user_id, registration).await;
            if let Err(Ok(bound)) = result_slot.send(result)
                && bound.watermark == FRESH_ENTRY_WATERMARK
            {
                discard_registration(shard, client_id, bound.epoch);
            }
        })
        .detach();
        let bound = committed
            .await
            .map_err(|_| AuthError::SessionUnavailable)?
            .map_err(|error| {
                warn!(?error, "server HTTP: VSR Register submit failed");
                register_submit_auth_error(&error)
            })?;
        // A fresh mint must land on a fresh entry, so a watermark it did not
        // write means the id was already registered to this same user (see
        // `register_session`). Rebinding onto it would inherit that session's
        // dedup history; hand the id back instead and let the caller re-mint.
        if bound.watermark != FRESH_ENTRY_WATERMARK {
            warn!(
                client_id,
                user_id,
                watermark = bound.watermark,
                "server HTTP: minted client id already had a committed session for this user"
            );
            return Err(AuthError::SessionIdTaken);
        }
        // A handler canceled during catch-up must not orphan a committed slot.
        let mut registration = RegisteredSessionGuard {
            shard: Rc::clone(&self.shard),
            identity: Some((client_id, bound.epoch)),
        };
        // `bound.epoch` also floors the read gate: a HEALTHY BACKUP forwards the
        // register to the primary (see `submit_register_local_or_forward`), so
        // this node can hand back an epoch its own commit walk has not
        // reached, and the caller's first read would otherwise be served from
        // state older than the register it is holding.
        self.metadata_watermarks.record(user_id, bound.epoch);
        let metadata = self.shard.plane.metadata();
        let frontier = metadata.applied_frontier();
        shard::bus_timeout(
            &self.shard.bus,
            frontier.read_budget(),
            frontier.reached(bound.epoch),
        )
        .await
        .ok_or(AuthError::SessionUnavailable)?;
        // Register and catch-up may yield to a user revocation.
        let source_deadline = ensure_active_user(&self.shard, user_id, &credential)?;
        let attachment = metadata
            .client_table
            .borrow_mut()
            .attach_session(client_id, bound.epoch, user_id)
            .ok_or(AuthError::SessionUnavailable)?;
        let activity = Rc::new(SessionActivity::new(
            iggy_binary_protocol::ConsumerSession {
                client_id,
                session: bound.epoch,
            },
            source_deadline,
        ));
        self.session_liveness
            .borrow_mut()
            .observe_local_session(&activity);
        registration.identity = None;
        Ok(Rc::new(HttpSession {
            attachment: RefCell::new(attachment.expiring_at(source_deadline)),
            activity,
            key,
            client_id,
            session: bound.epoch,
            user_id,
            credential,
            expiry,
            gate: Mutex::new(FIRST_REQUEST_ID),
            data_gate: Mutex::new(FIRST_REQUEST_ID),
            partition_gates: RefCell::default(),
            registry_token: Cell::new(None),
            in_flight_writes: Cell::new(0),
        }))
    }

    /// Drop the session table entry for `session`, but only if it is still the
    /// current occupant of its key (pointer-fenced, so a later re-registration
    /// under the same key is never purged). Also tears down its in-process
    /// reply target. Called when a control write comes back evicted: the VSR
    /// slot is gone, so leaving the entry would 401-loop every retry on the
    /// same credential until the token expires; removing it makes the next
    /// request re-register cleanly through the barrier.
    pub(in crate::http) fn forget_session(&self, session: &Rc<HttpSession>) {
        let torn = forget_if_same(&mut self.sessions.borrow_mut(), session);
        self.teardown_reply_targets(torn.into_iter().collect());
    }

    /// Tear down the in-process reply targets of swept/forgotten sessions,
    /// token-fenced so a stale teardown can never remove a later occupant's
    /// registry entry. Runs outside the `sessions` borrow.
    fn teardown_reply_targets(&self, torn: Vec<(u128, InstanceToken)>) {
        for (client_id, token) in torn {
            let _: bool = self
                .shard
                .bus
                .clients()
                .remove_if_token_matches(client_id, token);
        }
    }

    pub(in crate::http) fn build_cluster_metadata(
        &self,
        client_ip: Option<IpAddr>,
    ) -> ClusterMetadata {
        let metadata = self.shard.plane.metadata();
        let consensus = metadata.consensus.as_ref();
        let primary = consensus.and_then(consensus::VsrConsensus::advertised_primary_node);
        let local_normal = consensus.is_none_or(consensus::VsrConsensus::is_normal);
        let observations = if consensus.is_some_and(consensus::VsrConsensus::is_primary) {
            self.shard.peer_observations()
        } else {
            Vec::new()
        };
        let mut metadata = metadata.mux_stm.streams().read(|streams| {
            self.roster.voter_metadata(
                &streams.cluster,
                self.shard.replica_topology().self_replica_id,
                primary,
                local_normal,
                &observations,
                client_ip,
            )
        });
        // HTTP has no protocol version negotiation, so map unprobed peers to
        // `Healthy` to keep older HTTP clients (such as released Java SDKs)
        // decoding backup discovery responses; `/cluster/members` still exposes
        // `reachability: "unknown"`.
        for node in &mut metadata.nodes {
            if node.status == iggy_common::ClusterNodeStatus::Unknown {
                node.status = iggy_common::ClusterNodeStatus::Healthy;
            }
        }
        metadata
    }

    /// Build the [`ClusterIdentity`] for `GET /cluster/identity`, the same
    /// answer as the binary `GetClusterIdentity` read.
    pub(in crate::http) fn build_cluster_identity(&self) -> ClusterIdentity {
        self.roster.identity(own_cluster_uid(&self.shard))
    }
}

const fn register_submit_auth_error(error: &MetadataSubmitError) -> AuthError {
    match error {
        // These outcomes prove the Register never entered a pipeline, so a
        // forwarding peer may safely retry against a re-resolved primary.
        MetadataSubmitError::NotPrimary
        | MetadataSubmitError::NotCaughtUp
        | MetadataSubmitError::PipelineFull
        | MetadataSubmitError::PrimaryUnreachable => AuthError::SessionNotAccepted,
        MetadataSubmitError::ClientIdOwnedByAnotherUser => AuthError::SessionIdOwnedByAnotherUser,
        MetadataSubmitError::Unauthenticated => {
            AuthError::Unauthenticated(IggyError::Unauthenticated)
        }
        // The proposal may still commit. Unknown future outcomes fail closed
        // into the same client-only retry class.
        MetadataSubmitError::InProgress
        | MetadataSubmitError::Canceled
        | MetadataSubmitError::ForwardTimedOut
        | _ => AuthError::SessionUnavailable,
    }
}

/// Set the [`VIEW_HEADER`] to the current VSR view on a successful or redirect
/// `response`. Omits the header on error responses and when this node has no
/// live consensus: a missing header is unambiguous, whereas a fabricated view
/// number would mislead.
pub(in crate::http) fn insert_view_header(state: &HttpInner, mut response: Response) -> Response {
    // The view is cluster-internal; error responses (notably pre-auth 401s)
    // must not leak it. Success and the 307 primary-redirect still carry it.
    if !(response.status().is_success() || response.status().is_redirection()) {
        return response;
    }
    if let Some(consensus) = state.shard.plane.metadata().consensus.as_ref() {
        // Fill-if-absent: a relayed response already carries the serving
        // primary's view, which must not be overwritten with this follower's.
        let _: &mut HeaderValue = response
            .headers_mut()
            .entry(VIEW_HEADER)
            .or_insert(HeaderValue::from(consensus.view()));
    }
    // Same fill-if-absent rule, and for the same reason: the relay needs the
    // op the SERVING node had applied, not this one's (see
    // [`APPLIED_OP_HEADER`]).
    let _: &mut HeaderValue =
        response
            .headers_mut()
            .entry(APPLIED_OP_HEADER)
            .or_insert(HeaderValue::from(
                state.shard.plane.metadata().applied_frontier().get(),
            ));
    response
}

/// Refused unless `credential` still proves the active user at `user_id`
/// now: a delete frees the id for the next create, a password change or a
/// revocation moves the access revision, and a personal access token can be
/// deleted or expire. So a credential pins what it proved and every later
/// check compares it. Returns the microsecond expiry of the source token,
/// `u64::MAX` for none.
pub(in crate::http) fn ensure_active_user(
    shard: &ServerShard,
    user_id: u32,
    credential: &CredentialProof,
) -> Result<u64, IggyError> {
    let now = IggyTimestamp::from(shard.bus.realtime_micros());
    shard
        .plane
        .metadata()
        .mux_stm
        .users()
        .read(|users| users.credential_deadline_at(user_id, credential, now))
        .ok_or(IggyError::Unauthenticated)
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::{
        HttpOwners, MetadataWatermarks, register_submit_auth_error, validate_provisioned_account,
    };
    use crate::external_auth::AccountRejection;
    use crate::http::error::AuthError;
    use crate::http::forward::build_forward_state;
    use configs::http::HttpTlsConfig;
    use iggy_binary_protocol::requests::users::login_register::CredentialProof;
    use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
    use iggy_common::{ClusterNodeEndpoint, ClusterNodeId, StorageIncarnation};
    use iggy_common::{HeaderKey, HeaderValue, OptionKey, OptionValue};
    use iggy_common::{IggyTimestamp, UserStatus};
    use message_bus::transports::tls::install_default_crypto_provider;
    use metadata::MetadataSubmitError;
    use metadata::stm::cluster::{AdmissionRecord, AdmissionState, ClusterState};
    use metadata::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
    use metadata::stm::user::User;
    use std::collections::BTreeSet;
    use std::io::{self, Read, Write};
    use std::rc::Rc;

    #[compio::test]
    async fn given_cached_http_owners_when_a_slot_is_reused_should_route_only_to_the_replacement() {
        install_default_crypto_provider();
        let forward = build_forward_state(&HttpTlsConfig::default(), 1024, None).unwrap();
        let mut owners = HttpOwners::default();
        let mut cluster = ClusterState::default();
        owners.refresh(&cluster, &forward);
        assert_eq!(owners.unavailable, 0);

        cluster.revision = 2;
        cluster.placements.insert(
            1,
            PlacementRecord {
                operation_id: 1,
                request_id: 1,
                static_roster: 0b11,
                kind: PlacementKind::Evacuate {
                    node: 1,
                    incarnation: StorageIncarnation::from(1),
                },
                phase: PlacementPhase::Completed,
                revision: cluster.revision,
                inflight: BTreeSet::new(),
                moves_started: 0,
                moves_completed: 0,
                moves_abandoned: 0,
                created_at_us: 0,
            },
        );
        owners.refresh(&cluster, &forward);
        assert_eq!(owners.unavailable, 1 << 1);
        assert!(owners.slots[1].is_none());

        cluster.revision = 4;
        cluster.admissions.insert(
            3,
            AdmissionRecord {
                operation_id: 3,
                request_id: 3,
                slot: ClusterNodeId::try_from(1).unwrap(),
                endpoint: ClusterNodeEndpoint {
                    name: "replacement".to_string(),
                    ip: "replacement.example".to_string(),
                    tcp: 8090,
                    quic: 0,
                    http: 4343,
                    websocket: 0,
                    replica: 9090,
                },
                rack: None,
                verifier: None,
                bound_incarnation: StorageIncarnation::from(2),
                created_at_us: 0,
                expires_at_op_timestamp: 10,
                updated_op: cluster.revision,
                state: AdmissionState::Bound,
                certificate: None,
            },
        );
        owners.refresh(&cluster, &forward);
        let old = Rc::clone(owners.slots[1].as_ref().unwrap());
        assert_eq!(old.endpoint.to_string(), "replacement.example:4343");
        cluster.revision += 1;
        owners.refresh(&cluster, &forward);
        assert!(Rc::ptr_eq(&old, owners.slots[1].as_ref().unwrap()));

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        cluster.revision += 1;
        cluster.admissions.get_mut(&3).unwrap().endpoint.http = address.port();
        owners.refresh(&cluster, &forward);
        let previous = Rc::clone(owners.slots[1].as_ref().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            assert_ne!(socket.read(&mut request).unwrap(), 0);
            socket
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
            socket
        });
        let url = format!("http://{}/ping", previous.endpoint);
        let selection = previous
            .peers
            .share(&previous.endpoint, || async move { Ok(address.ip()) });
        let response = previous.client.get(&url).unwrap().send().await.unwrap();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        drop(response);
        drop(selection);
        let _socket = server.join().unwrap();
        let _pending = previous
            .peers
            .share(&previous.endpoint, std::future::pending);

        cluster.revision += 1;
        cluster.admissions.get_mut(&3).unwrap().bound_incarnation = StorageIncarnation::from(3);
        owners.refresh(&cluster, &forward);
        let new = owners.slots[1].as_ref().unwrap();
        assert_eq!(previous.endpoint, new.endpoint);
        let _new_lookup = new.peers.share(&new.endpoint, || async {
            Err(io::ErrorKind::NotFound.into())
        });
        let result = compio::time::timeout(
            std::time::Duration::from_secs(2),
            new.client.get(&url).unwrap().send(),
        )
        .await;
        assert!(
            result
                .expect("the new disk cannot reuse a pending lookup or old connection")
                .is_err()
        );

        cluster.revision += 1;
        cluster.admissions.get_mut(&3).unwrap().endpoint.http = 0;
        owners.refresh(&cluster, &forward);
        assert!(owners.slots[1].is_none());
        assert_eq!(owners.unavailable, 1 << 1);
    }

    /// The floor is what the read gate waits for, so nothing may lower it: two
    /// concurrent requests by one user can have their committed replies land
    /// out of order, and the later-but-lower reply must not undo the
    /// earlier-but-higher one.
    #[test]
    fn given_out_of_order_replies_when_recording_should_keep_the_floor_monotone() {
        const USER: u32 = 3;

        let watermarks = MetadataWatermarks::default();
        assert_eq!(
            watermarks.get(USER),
            0,
            "a user this node never wrote for was promised nothing"
        );

        watermarks.record(USER, 50);
        watermarks.record(USER, 7);
        assert_eq!(
            watermarks.get(USER),
            50,
            "a lower commit must not lower the floor"
        );
    }

    /// One user's floor is not another's: a busy writer must not park an
    /// unrelated user's reads behind ops it never issued.
    #[test]
    fn given_two_users_when_one_writes_should_leave_the_other_floor_alone() {
        let watermarks = MetadataWatermarks::default();
        watermarks.record(1, 50);
        assert_eq!(watermarks.get(2), 0);
    }

    #[test]
    fn register_submit_errors_preserve_known_and_unknown_outcomes() {
        for error in [
            MetadataSubmitError::NotPrimary,
            MetadataSubmitError::NotCaughtUp,
            MetadataSubmitError::PipelineFull,
            MetadataSubmitError::PrimaryUnreachable,
        ] {
            assert!(matches!(
                register_submit_auth_error(&error),
                AuthError::SessionNotAccepted
            ));
        }
        assert!(matches!(
            register_submit_auth_error(&MetadataSubmitError::ClientIdOwnedByAnotherUser),
            AuthError::SessionIdOwnedByAnotherUser
        ));
        for error in [
            MetadataSubmitError::InProgress,
            MetadataSubmitError::Canceled,
            MetadataSubmitError::ForwardTimedOut,
        ] {
            assert!(matches!(
                register_submit_auth_error(&error),
                AuthError::SessionUnavailable
            ));
        }
    }

    #[test]
    fn given_root_inactive_or_unknown_user_when_trusted_issuer_maps_onto_it_should_refuse() {
        let root = user(DEFAULT_ROOT_USER_ID, UserStatus::Active);
        let inactive = user(1, UserStatus::Inactive);
        assert_eq!(
            validate_provisioned_account(Some(&root), 9),
            Err(AccountRejection::Root),
            "an external issuer must never act as root"
        );
        assert_eq!(
            validate_provisioned_account(Some(&inactive), 9),
            Err(AccountRejection::Inactive)
        );
        assert_eq!(
            validate_provisioned_account(None, 9),
            Err(AccountRejection::NotFound)
        );
    }

    #[test]
    fn given_active_user_when_trusted_issuer_maps_onto_it_should_resolve_its_account() {
        let active = user(1, UserStatus::Active);
        assert_eq!(
            validate_provisioned_account(Some(&active), 9),
            Ok((
                1,
                CredentialProof::account(active.created_at.as_micros(), active.access_revision)
            ))
        );
    }

    #[test]
    fn given_user_with_critical_options_when_trusted_issuer_maps_onto_it_should_refuse() {
        let mut with_critical = user(2, UserStatus::Active);
        // An unrecognized key listed in the critical-keys marker triggers
        // check_critical_options to reject the user.
        with_critical.options.insert(
            HeaderKey::try_from("future_secret").unwrap(),
            OptionValue::explicit(HeaderValue::try_from("opaque").unwrap()),
        );
        with_critical.options.insert(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::derived(HeaderValue::try_from("future_secret").unwrap()),
        );
        assert_eq!(
            validate_provisioned_account(Some(&with_critical), 9),
            Err(AccountRejection::CriticalOptions),
            "a user with unrecognized critical options must be rejected"
        );
    }

    fn user(id: u32, status: UserStatus) -> User {
        User {
            id,
            status,
            created_at: IggyTimestamp::from(1_700_000_000_000_000),
            access_revision: 9,
            ..User::default()
        }
    }
}
