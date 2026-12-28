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

//! Follower-side forwarding of consensus-needing requests to the VSR
//! primary that serves them.
//!
//! A load balancer that round-robins HTTP across the cluster lands writes and
//! linearizable reads on followers, which cannot serve them: a follower can
//! neither Register a VSR session nor commit a control-plane op. Instead of
//! failing those requests with a transient 503, the middleware here re-issues
//! them against the current primary's HTTP listener and relays the primary's
//! response on the original connection, so any node answers any request.
//!
//! Control-plane routes share the metadata primary as their forward target.
//! Partition routes run on the node that received them first, through the
//! primary gate of the partition's owner. The contacted node chooses the
//! partition and its context once, and relays the request with both in the
//! `iggy-partition-route` header only after the owner refused it without
//! admitting it and the partition's view names another primary. The hop target
//! serves exactly that partition or refuses with `NotPrimary`, which proves
//! nothing was admitted, and never relays. The route names the configuration
//! epoch of the primary it was chosen by, and a hop target of a partition that
//! moved refuses a route of another epoch than its own the same way, so a
//! target that lags a move never serves for the voters that replaced it. A
//! write whose caller holds no
//! session on the contacted node looks the primary up first instead, because
//! serving it there would first Register a session. A hop target's
//! `NotPrimary` names the primary of its own view of the group, so a contacted
//! node whose view lags reaches that primary in one more hop instead of
//! retrying the stale one until its own view catches up.
//!
//! A linearizable partition read on a node that is not the metadata primary
//! first holds until this node applied the metadata primary's commit floor
//! ([`metadata_floor`]), so it is served here or relayed once instead of
//! redirected to the metadata primary.
//!
//! Safety model, in order:
//! - The bearer is verified locally (verify-only, no session mint) before any
//!   bytes leave this node, so an unauthenticated caller cannot make a
//!   follower relay junk to the primary. A PAT is checked against this node's
//!   local metadata view, so a PAT minted on the primary and not yet
//!   replicated here answers 401 until replication catches up - fail-closed
//!   on purpose, the price of keeping the pre-forward auth gate.
//! - The primary re-authenticates and re-authorizes the forwarded request
//!   through its ordinary extractor stack; the forward marker header is a loop
//!   guard only and never a trust input.
//! - The route header carries what a hop target acts on: the partition, its
//!   context and the metadata op it holds the request for. The contacted node
//!   signs it ([`super::relay_proof`]) and the hop target refuses a route
//!   without a valid, current proof, so a client cannot pose as a relay. Its
//!   403 names why, so a contacted node whose own proof was refused answers its
//!   caller the retryable `relay_refused` 503 instead of a 403 that reads as
//!   the caller's. The contacted node signs only a metadata op it applied, so
//!   the op a caller names in its context cannot hold the hop target either.
//!   The proof vouches for the relay fields, not the caller: the hop target
//!   authenticates and authorizes the request again, once it applied that op,
//!   because the caller's account can be as new as the op.
//! - A forwarded write is retried only when it provably never entered the
//!   primary's pipeline: a connect-phase failure, and for a metadata relay a
//!   503 whose body carries the `TransientNotAccepted` or `NotPrimary` code or
//!   a 307 from a stale target, for a partition relay a 503 carrying
//!   `NotPrimary`. Every other outcome, including `TransientNotCommitted`, is
//!   relayed as-is: its op may still commit, and re-issuing it under a fresh
//!   session would defeat the consensus dedup and double-apply the op.
//! - A partition read changes no state, so a transport failure after its send
//!   is retried too: the resend cannot apply anything twice.
//! - The target is always resolved from the local roster, by a replica index
//!   from the local consensus view, from a refusing hop target's newer view or,
//!   for a metrics scrape only, from the path of the request, never from a
//!   response `Location`, and the client follows no redirects.

use std::cell::{Cell, RefCell};
use std::fmt;
#[cfg(test)]
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::path::Path;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use configs::http::HttpTlsConfig;
use consensus::MetadataHandle;
use cyper::IntoUrl;
use futures::{Stream, StreamExt};
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_common::{IggyError, IggyTimestamp, erase_buffer};
use message_bus::MessageBus;
use message_bus::transports::tls::load_pem;

use metadata::impls::metadata::StreamsFrontend;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
use send_wrapper::SendWrapper;
use serde::Deserialize;
use server_common::sharding::{IggyNamespace, LIST_CLIENTS_GATHER_TIMEOUT};
use shard::PartitionReadReply;
use tracing::{debug, warn};

use crate::dispatch::reads::hold_for_frontier;
use crate::http::admission::{RelayTargetRefusal, RelayTargets};
use crate::http::error::{
    CustomError, PartitionWriteError, ReadError, coded_error_response, error_response,
    forward_busy, gateway_timeout_response, relay_refused, with_retry_after,
};
use crate::http::extractor::{VerifiedBearer, bearer_token, credential_key, resolve_credential};
use crate::http::peer::{DispatchError, FORWARD_RETRY_INTERVAL, PeerResolver};
use crate::http::relay_proof::{RELAY_PROOF_LIFETIME, RelayKey, UnprovenRelay, parse_decimal};
use crate::http::state::{
    APPLIED_OP_HEADER, DURABILITY_HEADER, FloorReads, ForwardState, HttpInner, HttpPeer,
    VIEW_HEADER,
};
use crate::http::wire::DeferredPollQuery;
use crate::http::{HttpState, close_connection};
use crate::namespace::PrimaryLookup;
use crate::server_error::ServerError;

/// Marker stamped on every forwarded request. Loop guard only: a node that is
/// not primary and sees it answers the transient 503 instead of forwarding
/// again, so a stale view can never chain hops. It is client-spoofable by
/// design - spoofing it at a follower is a self-inflicted 503, and the primary
/// ignores it - and it must never gate auth, authz, or admission.
const FORWARDED_HEADER: HeaderName = HeaderName::from_static("iggy-forwarded");
const FORWARDED_VALUE: HeaderValue = HeaderValue::from_static("1");

/// The relay inputs a contacted node chose for a partition request, as
/// `<partition_id>,<incarnation>,<owner_generation>,<metadata_op>,<configuration_epoch>,<budget_ms>`.
const PARTITION_ROUTE_HEADER: HeaderName = HeaderName::from_static("iggy-partition-route");

/// The contacted node's proof of the route, the method, the path and query,
/// and its own expiry ([`RelayKey::prove`]).
const RELAY_PROOF_HEADER: HeaderName = HeaderName::from_static("iggy-relay-proof");

/// Why a node refused a relay proof ([`UnprovenRelay::as_str`]), on its 403.
/// The node that made the proof finds it on the answer to its own relay, so
/// it can tell a cluster misconfiguration from the caller's own 403.
const RELAY_REFUSAL_HEADER: HeaderName = HeaderName::from_static("iggy-relay-refusal");

/// The configuration epoch, view and primary of a partition group as a hop
/// target that refused a relay with `NotPrimary` sees them, as
/// `<configuration_epoch>,<view>,<replica>`.
const PARTITION_PRIMARY_HEADER: HeaderName = HeaderName::from_static("iggy-partition-primary");

/// Internal route on which the metadata primary answers its commit floor to
/// another cluster node ([`metadata_floor`]).
pub(in crate::http) const METADATA_FLOOR_PATH: &str = "/cluster/metadata-floor";

/// The metrics of one node of the cluster, relayed when another node gets the
/// request ([`relay_node_metrics`]).
pub(in crate::http) const NODE_METRICS_PATH: &str = "/cluster/nodes/{replica_id}/metrics";

/// The route a metadata floor request proves: it relays no partition request.
const NO_PARTITION_ROUTE: HeaderValue = HeaderValue::from_static("");

/// One bound for an immediate partition request on the node that received it:
/// the metadata floor read and hold, every local attempt, primary lookup and
/// relay attempt, a relayed poll body, the hop target's metadata hold, and the
/// local lane and reply waits. A deferred poll takes this bound from its
/// `request_timeout` instead. Each relay attempt signs a new proof, which the
/// hop target checks when the request head arrives, so a longer wait needs no
/// longer proof.
pub(in crate::http) const PARTITION_REQUEST_DEADLINE: Duration = RELAY_PROOF_LIFETIME;

/// Keeps the hop target's deadline before the contacted node's, so the hop
/// target answers while the contacted node still waits for it.
const RELAY_MARGIN: Duration = Duration::from_millis(100);

/// Wall-clock bound on one metadata forward attempt, including its buffered
/// reply. Above the primary's own 30s in-flight transient replay budget, so a
/// legitimately slow commit is answered rather than cut mid-flight; without
/// this cap a hung primary would park the connection for the whole retry
/// budget with no per-attempt bound (the HTTP client itself has no timeout).
/// A partition relay attempt ends at the request deadline instead.
const FORWARD_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(35);

/// Bound on a metrics relay to a named node, its address lookup included. Far
/// below [`FORWARD_ATTEMPT_TIMEOUT`], because a caller that polls every node
/// must not wait that long on each round for one that is down. Above the time
/// that the target waits for the client counts of its shards, because with a
/// stalled shard it only answers after that, and then its metrics matter most.
const NODE_METRICS_TIMEOUT: Duration =
    LIST_CLIENTS_GATHER_TIMEOUT.saturating_add(Duration::from_secs(2));

/// Budget of a metadata relay, from its body read across retryable attempts.
/// Sized to ride out a full view change (detection is up to the heartbeat
/// timeout, default 5s, plus election rounds) a few times over; on exhaustion
/// the caller gets a retryable 503.
const FORWARD_RETRY_DEADLINE: Duration = Duration::from_secs(30);

/// Cap on concurrent forwards held by this node: metadata forwards and
/// partition relays. Relayed deferred polls have a second cap of the same
/// size. Deliberately its own budget: a forward
/// parks no reply slot and touches none of the shard bus machinery the
/// partition-write caps protect, and counting forwards against those caps
/// would let a slow primary starve this node's own direct clients.
const MAX_IN_FLIGHT_FORWARDS: u32 = 128;

/// Bound on a relayed response body, enforced twice: against a declared
/// `content-length` before the read, and as a running cap on the streamed
/// bytes so a length-less reply is bounded too. Successful partition replies
/// stream separately: the primary already acknowledged them, and a committing
/// poll's automatic commit may already have advanced progress, so rejecting
/// their total size would discard acknowledged data.
const RESPONSE_BODY_LIMIT: usize = 64 * 1024 * 1024;

/// Pre-allocation hint cap for a relayed body: honest control-plane replies
/// fit well under this, and a mis-declared content-length must not reserve
/// the full [`RESPONSE_BODY_LIMIT`] up front.
const RESPONSE_CAPACITY_HINT: usize = 64 * 1024;

/// Response headers copied from the primary's reply. Everything else is
/// dropped, which subsumes the RFC 7230 hop-by-hop set: the relayed response
/// uses a new body, so upstream `connection` / `transfer-encoding`
/// semantics cannot leak to the client. `iggy-view` and `iggy-applied-op` are
/// included so the relayed response carries the serving primary's view and
/// applied op, not this follower's (the response layer only fills either when
/// absent); the applied op is also what this node records as the caller's
/// read-your-writes floor, so dropping it here would reopen the stale read.
/// `iggy-durability` preserves the primary's acknowledged completion policy
/// for writes.
const RELAYED_RESPONSE_HEADERS: [HeaderName; 5] = [
    CONTENT_TYPE,
    RETRY_AFTER,
    VIEW_HEADER,
    APPLIED_OP_HEADER,
    DURABILITY_HEADER,
];

/// What a contacted node chose for a relayed partition request. The hop target
/// serves exactly this partition under this context, so a keyed or balanced
/// send is never placed twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::http) struct PartitionRoute {
    pub(in crate::http) partition_id: u32,
    pub(in crate::http) context: PartitionContext,
    /// The epoch of the primary the contacted node relayed to.
    configuration_epoch: u64,
    budget: Duration,
}

impl fmt::Display for PartitionRoute {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{},{},{},{},{},{}",
            self.partition_id,
            self.context.incarnation,
            self.context.owner_generation,
            self.context.metadata_op,
            self.configuration_epoch,
            self.budget.as_millis()
        )
    }
}

impl FromStr for PartitionRoute {
    type Err = IggyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut fields = value.split(',');
        let route = Self {
            partition_id: decimal_field(fields.next())?,
            context: PartitionContext {
                incarnation: decimal_field(fields.next())?,
                owner_generation: decimal_field(fields.next())?,
                metadata_op: decimal_field(fields.next())?,
            },
            configuration_epoch: decimal_field(fields.next())?,
            budget: Duration::from_millis(decimal_field(fields.next())?),
        };
        if fields.next().is_some() {
            return Err(IggyError::InvalidCommand);
        }
        Ok(route)
    }
}

/// The primary of one view of one voter set of a partition group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PartitionPrimary {
    configuration_epoch: u64,
    view: u32,
    replica: u8,
}

impl PartitionPrimary {
    /// `hint` when it names a newer epoch, or a newer view of this epoch. A
    /// sealed source can pass the views of the voters that replaced it.
    fn newer(self, hint: Option<Self>) -> Option<Self> {
        hint.filter(|hint| {
            (hint.configuration_epoch, hint.view) > (self.configuration_epoch, self.view)
        })
    }
}

impl fmt::Display for PartitionPrimary {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{},{},{}",
            self.configuration_epoch, self.view, self.replica
        )
    }
}

impl FromStr for PartitionPrimary {
    type Err = IggyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut fields = value.split(',');
        let primary = Self {
            configuration_epoch: decimal_field(fields.next())?,
            view: decimal_field(fields.next())?,
            replica: decimal_field(fields.next())?,
        };
        if fields.next().is_some() {
            return Err(IggyError::InvalidCommand);
        }
        Ok(primary)
    }
}

/// What the HTTP primary lookup resolved for a partition group. A refusal from
/// the owner is kept apart from a group that has no usable view here yet, so a
/// caller can answer a refusal at once instead of polling for the deadline.
enum PrimaryOutcome {
    /// The primary of the group in this replica's view.
    Found(PartitionPrimary),
    /// The owner refused the lookup: this copy will not become the group's
    /// primary. A sealed source past its cut refuses as `TransientNotAccepted`,
    /// a copy whose history a delete fence removed as `HistoryUnavailable`.
    Refused(IggyError),
    /// No usable view here yet (view change, state transfer, an unmaterialised
    /// partition, a starting primary, or an older incarnation): poll on.
    Pending,
}

impl PrimaryOutcome {
    /// The resolved primary, for a caller that only wants the routing hint.
    fn found(self) -> Option<PartitionPrimary> {
        match self {
            Self::Found(primary) => Some(primary),
            Self::Refused(_) | Self::Pending => None,
        }
    }
}

/// The place of a partition request in its single relay hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::http) enum PartitionHop {
    /// No relay marker: this node chooses the partition, serves it, and relays
    /// it when its owner refuses it and another replica is the primary.
    Contacted,
    /// Relayed with a route: this node serves that partition or refuses.
    Target(PartitionRoute),
    /// Relayed without a route, by an older build or by a caller that set the
    /// marker: served here with this node's own choices and never relayed.
    Unrouted,
}

/// Why a hop target refused the relay fields of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HopRefusal {
    /// No valid proof, or no key on this node to check one with.
    Unproven(UnprovenRelay),
    /// A route under a valid proof that does not parse. A proof verifies but the
    /// route carries another field count, which points to a relaying node of
    /// another build, not to a client error, so the answer is retryable.
    MalformedRoute,
}

impl IntoResponse for HopRefusal {
    fn into_response(self) -> Response {
        match self {
            Self::Unproven(unproven) => unproven_relay(unproven),
            Self::MalformedRoute => {
                CustomError::from(IggyError::TransientNotAccepted).into_response()
            }
        }
    }
}

/// Whether a partition request can change state on its primary, which decides
/// what a relay may resend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::http) enum PartitionEffect {
    /// An offset read, or a poll without `auto_commit`.
    Read,
    /// A send, an offset store or delete, or a poll with `auto_commit`.
    Write,
}

/// What a contacted node runs first in each turn of a partition request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::http) enum FirstAttempt {
    /// The owner's primary gate here, which costs no more than a lookup.
    Local,
    /// The primary lookup, because serving here would first Register a
    /// session, a metadata commit that a relay wastes.
    Lookup,
}

/// A partition request as the route layer buffered it, so that its handler can
/// relay it once the partition and context are fixed.
#[derive(Debug)]
pub(in crate::http) struct PartitionRequest {
    method: Method,
    /// Already the forwardable subset, with the relay marker.
    headers: HeaderMap,
    path_and_query: String,
    body: Bytes,
    /// A deferred poll, which holds its relay slots for its whole wait.
    deferred: bool,
    pub(in crate::http) hop: PartitionHop,
    pub(in crate::http) deadline: Instant,
}

impl PartitionRequest {
    pub(in crate::http) const fn route(&self) -> Option<PartitionRoute> {
        match self.hop {
            PartitionHop::Target(route) => Some(route),
            PartitionHop::Contacted | PartitionHop::Unrouted => None,
        }
    }
}

/// The error of a partition route handler, for the code it was rejected with.
/// [`serve_partition`] acts on two codes of the owner's primary gate, both of
/// which prove nothing was admitted: `NotPrimary` and `TransientNotAccepted`.
pub(in crate::http) trait Rejection {
    fn rejection(&self) -> Option<&IggyError>;
}

impl Rejection for ReadError {
    fn rejection(&self) -> Option<&IggyError> {
        match self {
            Self::Rejected(error) => Some(error),
            Self::CommittingGet
            | Self::NotFound
            | Self::NotPrimary
            | Self::AwaitingQuorum
            | Self::RedirectToPrimary(_)
            | Self::RecoveryIncomplete
            | Self::MetadataFrontierUnreached
            | Self::RelayRefused
            | Self::Timeout => None,
        }
    }
}

impl Rejection for PartitionWriteError {
    fn rejection(&self) -> Option<&IggyError> {
        match self {
            Self::Rejected(error) => Some(error),
            Self::Session(_)
            | Self::NotFound
            | Self::Unavailable
            | Self::TooManyInFlight
            | Self::ServerBusy
            | Self::Timeout(_) => None,
        }
    }
}

/// Build the [`ForwardState`] at listener startup.
///
/// With `http.tls.enabled` the forward hop dials `https` and verifies the peer
/// against this node's OWN certificate chain (exact-DER pin): cluster nodes
/// are expected to share the HTTP certificate, and a fixed-roster deployment
/// makes pinning strictly stronger than name-based verification against
/// config-listed IPs. Per-node distinct certificates fail closed at the
/// handshake. Plaintext deployments dial plain `http`, which puts the relayed
/// bearer on the node-to-node link exactly as exposed as it already is on the
/// client-to-node link - TLS is the remedy for both.
///
/// `key_material` is the cluster-wide bearer key material; the relay proof key
/// derives from it, and without it forwarding stays off.
///
/// # Errors
///
/// [`ServerError::ListenerCredentials`] when TLS is enabled but the PEM
/// files cannot be loaded, [`ServerError::HttpForwardClient`] when the
/// outbound client cannot be built.
pub(in crate::http) fn build_forward_state(
    tls: &HttpTlsConfig,
    body_limit: usize,
    key_material: Option<&str>,
) -> Result<ForwardState, ServerError> {
    let peers = PeerResolver::default();
    // `bootstrap()` installs the process-level provider before any shard
    // thread exists. The client config below is built on it, so fail the
    // boot without one. A unit test building this state installs it itself,
    // as http/tls.rs does.
    let provider = CryptoProvider::get_default().ok_or_else(|| ServerError::HttpForwardClient {
        reason: "no process-level rustls CryptoProvider installed".to_string(),
    })?;
    let builder = rustls::ClientConfig::builder_with_provider(Arc::clone(provider))
        .with_safe_default_protocol_versions()
        .map_err(|error| ServerError::HttpForwardClient {
            reason: format!("TLS protocol versions: {error}"),
        })?;
    let (tls, scheme) = if tls.enabled {
        let credentials =
            load_pem(Path::new(&tls.cert_file), Path::new(&tls.key_file)).map_err(|source| {
                ServerError::ListenerCredentials {
                    transport: "http.tls",
                    source,
                }
            })?;
        // load_pem guarantees a non-empty chain; this is the no-panic
        // path for the unreachable empty case.
        let pinned = credentials.cert_chain.into_iter().next().ok_or_else(|| {
            ServerError::HttpForwardClient {
                reason: "TLS certificate chain is empty".to_string(),
            }
        })?;
        let algorithms = provider.signature_verification_algorithms;
        let config = builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(PinnedCertVerifier { pinned, algorithms }))
            .with_no_client_auth();
        (Arc::new(config), "https")
    } else {
        // Explicit config even for plain http: cyper's implicit rustls
        // backend eagerly loads the system CA store at build() and fails
        // boot on CA-less hosts (minimal container images), although this
        // client never dials https. Empty roots skip that load and keep an
        // accidental https dial fail-closed.
        let config = builder
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        (Arc::new(config), "http")
    };
    let client =
        peers
            .client(Arc::clone(&tls))
            .map_err(|source| ServerError::HttpForwardClient {
                reason: source.to_string(),
            })?;
    Ok(ForwardState {
        relay_key: key_material.map(RelayKey::derive),
        tls,
        client,
        peers,
        owners: RefCell::default(),
        scheme,
        body_limit,
        in_flight: Rc::new(Cell::new(0)),
        deferred_in_flight: Rc::new(Cell::new(0)),
        relay_targets: RelayTargets::default(),
        deferred_relay_targets: RelayTargets::default(),
        floor_reads: FloorReads::default(),
    })
}

/// Route-layer middleware for the control-plane routes: pass through on the
/// primary and for local (non-linearizable) reads, otherwise forward to the
/// primary and relay its response.
///
/// The `!Send` internals (roster/consensus reads, the compio-bound HTTP
/// client) are bridged with `SendWrapper` exactly like every handler: sound
/// because the listener pins all of this to shard 0's thread.
pub(in crate::http) async fn forward_to_primary(
    State(state): State<HttpState>,
    request: Request,
    next: Next,
) -> Response {
    SendWrapper::new(forward_or_pass(state, request, next)).await
}

/// Route layer of the partition routes: buffer the request once and attach it
/// as a [`PartitionRequest`], so its handler can relay it to the partition
/// primary with [`serve_partition`]. No attempt runs here.
pub(in crate::http) async fn forward_partition_request(
    State(state): State<HttpState>,
    request: Request,
    next: Next,
) -> Response {
    SendWrapper::new(attach_partition_request(state, request, next)).await
}

/// Serve a partition request on this node through its owner's primary gate,
/// and look up the partition primary only after the owner refused it. The
/// partition and context are fixed by then, so a relay carries the choice
/// this node made.
///
/// `serve_locally` must answer `NotPrimary` or `TransientNotAccepted` only for
/// a request it did not admit. Every other outcome is the answer, so a request
/// that may have been admitted, or whose reply went missing, never runs twice.
///
/// After such a refusal the lookup decides. The primary's own
/// `TransientNotAccepted` is the answer, another primary takes the relay, and
/// a view that moved here runs the request here again. A group in a view
/// change or a state transfer, or a partition this replica has not
/// materialized, names no primary, so the lookup waits for one until the
/// deadline instead of running the request into a replica that refuses it
/// again. A hop target never relays: it answers `NotPrimary` instead, so a
/// stale view never chains hops. The refusal names the primary of the target's
/// own view, and the contacted node relays once more to it when that view is
/// newer than the one it relayed by. Otherwise the contacted node starts
/// another turn after such a refusal, a failed connect, or a read that failed
/// after its send.
///
/// With [`FirstAttempt::Lookup`] a contacted node runs the lookup first and
/// serves here only once it names this replica. A hop target always serves
/// first, because the contacted node looked the primary up already.
pub(in crate::http) async fn serve_partition<E: Rejection>(
    state: &HttpInner,
    request: &PartitionRequest,
    namespace: IggyNamespace,
    context: PartitionContext,
    effect: PartitionEffect,
    first: FirstAttempt,
    mut serve_locally: impl AsyncFnMut() -> Result<Response, E>,
) -> Result<Response, E> {
    if request.hop == PartitionHop::Unrouted {
        return serve_locally().await;
    }
    if let PartitionHop::Target(route) = request.hop
        && (route.configuration_epoch != 0
            || state
                .shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .requires_epoch_routes(namespace))
    {
        // The route epoch check works off the owner's answer, not off finding a
        // primary: a copy that refuses to name itself the primary is not the
        // route's primary either, so it bounces the relay back at once rather
        // than holding the slot until it enters the route's epoch.
        match partition_primary(state, namespace, request.deadline).await {
            PrimaryOutcome::Found(primary)
                if primary.configuration_epoch != route.configuration_epoch =>
            {
                return Ok(not_primary(Some(primary)));
            }
            PrimaryOutcome::Refused(IggyError::HistoryUnavailable) => return Ok(history_gone()),
            PrimaryOutcome::Refused(_) => return Ok(not_primary(None)),
            PrimaryOutcome::Found(_) | PrimaryOutcome::Pending => {}
        }
    }
    let target = matches!(request.hop, PartitionHop::Target(_));
    let mut local_first = target || first == FirstAttempt::Local;
    let out_of_time =
        || request.deadline.saturating_duration_since(Instant::now()) <= FORWARD_RETRY_INTERVAL;
    let mut guard = None;
    loop {
        let refused = if local_first {
            let served = serve_locally().await;
            let not_accepted = match served.as_ref().err().and_then(Rejection::rejection) {
                Some(IggyError::NotPrimary) if target => {
                    return Ok(not_primary(
                        partition_primary(state, namespace, request.deadline)
                            .await
                            .found(),
                    ));
                }
                Some(IggyError::NotPrimary) => false,
                Some(IggyError::TransientNotAccepted) => true,
                _ => return served,
            };
            Some((served, not_accepted))
        } else {
            None
        };
        let mut waited_for_view = false;
        let primary = loop {
            match partition_primary(state, namespace, request.deadline).await {
                PrimaryOutcome::Found(primary) => break primary,
                // A copy whose history a delete fence removed will not become
                // the primary, so answer the read now instead of polling it out.
                PrimaryOutcome::Refused(IggyError::HistoryUnavailable) => return Ok(history_gone()),
                PrimaryOutcome::Refused(_) | PrimaryOutcome::Pending => {}
            }
            if out_of_time() {
                return Ok(not_admitted());
            }
            waited_for_view = true;
            compio::time::sleep(FORWARD_RETRY_INTERVAL).await;
        };
        if is_local_replica(state, primary.replica) {
            match refused {
                // A refusal from before the group had a primary says nothing
                // about the primary it has now.
                Some((served, true)) if !waited_for_view => return served,
                Some(_) => {}
                None => {
                    local_first = true;
                    continue;
                }
            }
        } else if target {
            return Ok(not_primary(Some(primary)));
        } else {
            let mut primary = primary;
            loop {
                let relayed = relay_to_primary(
                    state, request, namespace, primary, context, effect, &mut guard,
                )
                .await;
                match relayed {
                    AttemptOutcome::Relay(response) => return Ok(response),
                    // A target that applied a newer view names its primary,
                    // which one more hop reaches before this replica's view.
                    AttemptOutcome::Retry(hint) => match primary.newer(hint) {
                        Some(newer) if !is_local_replica(state, newer.replica) => primary = newer,
                        _ => break,
                    },
                }
            }
        }
        if out_of_time() {
            return Ok(not_admitted());
        }
        compio::time::sleep(FORWARD_RETRY_INTERVAL).await;
    }
}

/// Refuse a request unless this node is the primary of its partition group in
/// this replica's view. Only `?ack=none` needs it: it answers once the
/// partition plane takes the write, before the owner's gate can refuse it, so
/// the gate's refusal never reaches it. The lookup ends at `deadline`, the
/// deadline of the request.
pub(in crate::http) async fn require_local_primary(
    state: &HttpInner,
    namespace: IggyNamespace,
    deadline: Instant,
) -> Result<(), IggyError> {
    match partition_primary(state, namespace, deadline).await {
        PrimaryOutcome::Found(primary) if is_local_replica(state, primary.replica) => Ok(()),
        PrimaryOutcome::Found(_) => Err(IggyError::NotPrimary),
        // A delete fence removed this copy's history: surface it at once, so a
        // write without a session is answered instead of polling for a primary.
        PrimaryOutcome::Refused(error) => Err(error),
        PrimaryOutcome::Pending => Err(IggyError::TransientNotAccepted),
    }
}

/// Relay a request the owner here refused to `primary`, the partition primary
/// of this replica's view, under its epoch. [`AttemptOutcome::Retry`] when the roster has no
/// HTTP address for it, or when the target proved it admitted nothing: the
/// caller then serves the request here again, or relays it to the primary of
/// the newer view the target named.
async fn relay_to_primary(
    state: &HttpInner,
    request: &PartitionRequest,
    namespace: IggyNamespace,
    primary: PartitionPrimary,
    context: PartitionContext,
    effect: PartitionEffect,
    guard: &mut Option<ForwardGuard>,
) -> AttemptOutcome {
    let Some(relay_key) = &state.forward.relay_key else {
        return AttemptOutcome::Relay(not_admitted());
    };
    let Ok(partition_id) = u32::try_from(namespace.partition_id()) else {
        return AttemptOutcome::Relay(CustomError::from(IggyError::InvalidCommand).into_response());
    };
    // The hop target holds a relay until it applied the metadata op of its
    // route, and a caller can name any op in the context of its request. This
    // node vouches only for an op it applied, so the wait for an op the
    // cluster may never reach parks here, without a slot of the hop target or
    // of this node's relays.
    let frontier = state.shard.plane.metadata().applied_frontier();
    let budget = compio::time::sleep(request.deadline.saturating_duration_since(Instant::now()));
    if hold_for_frontier(frontier, context.metadata_op, budget)
        .await
        .is_err()
    {
        return AttemptOutcome::Relay(not_admitted());
    }
    // A target without time would dispatch a write it cannot wait for and
    // answer an unknown outcome.
    let Some(lookup_deadline) = request
        .deadline
        .checked_sub(RELAY_MARGIN)
        .filter(|deadline| *deadline > Instant::now())
    else {
        return AttemptOutcome::Relay(not_admitted());
    };
    if guard.is_none() {
        let in_flight = if request.deferred {
            &state.forward.deferred_in_flight
        } else {
            &state.forward.in_flight
        };
        *guard = ForwardGuard::admit(in_flight);
        if guard.is_none() {
            return AttemptOutcome::Relay(forward_busy());
        }
    }
    let Some(peer) = state.node_http_authority(primary.replica) else {
        return AttemptOutcome::Retry(None);
    };
    let socket = &peer.endpoint;
    let url = format!(
        "{}://{socket}{}",
        state.forward.scheme, request.path_and_query
    );
    let kind = RelayKind::Partition(effect);
    let send = async || {
        let available = request.deadline.saturating_duration_since(Instant::now());
        if available <= RELAY_MARGIN {
            return Ok(AttemptOutcome::Relay(not_admitted()));
        }
        let route = PartitionRoute {
            partition_id,
            context,
            configuration_epoch: primary.configuration_epoch,
            budget: available.saturating_sub(RELAY_MARGIN),
        };
        let Some(headers) = relay_headers(relay_key, request, route, &url) else {
            return Ok(AttemptOutcome::Relay(not_admitted()));
        };
        attempt(
            &peer.client,
            &request.method,
            headers,
            &request.body,
            &url,
            kind,
            available,
        )
        .await
    };
    let _: u64 = state.metrics.partition_relays.inc();
    let outcome = match peer.peers.dispatch(socket, lookup_deadline, send).await {
        Ok(outcome) => outcome,
        Err(DispatchError::Selection(error)) => {
            debug!(%socket, %error, "relay address selection failed");
            return AttemptOutcome::Retry(None);
        }
        Err(DispatchError::Request(error)) => classify_transport_error(&error, kind),
    };
    match outcome {
        AttemptOutcome::Relay(response) => AttemptOutcome::Relay(match guard.take() {
            Some(guard) if response.status().is_success() => {
                retain_forward_guard(response, guard, FORWARD_ATTEMPT_TIMEOUT)
            }
            _ => response,
        }),
        retry @ AttemptOutcome::Retry(_) => retry,
    }
}

/// The metadata primary's commit floor, read before `deadline`: an op at or
/// above every metadata op acknowledged before this call. Refusals preserve
/// whether forwarding is unavailable or the primary rejected this node's
/// proof.
///
/// The reads are single flight ([`FloorReads`]): a burst of linearizable reads
/// sends one read per round trip to the metadata primary, and one per
/// [`FORWARD_RETRY_INTERVAL`] while it is not settled. That is their own
/// budget, so they hold no forward slot ([`MAX_IN_FLIGHT_FORWARDS`]) and
/// relays cannot starve them.
pub(in crate::http) async fn metadata_floor(
    state: &HttpInner,
    deadline: Instant,
) -> Result<u64, ReadError> {
    let relay_key = state
        .forward
        .relay_key
        .as_ref()
        .ok_or(ReadError::NotPrimary)?;
    loop {
        let read = state.forward.floor_reads.read(|| async {
            let Some(peer) = primary_authority(state) else {
                return ControlFlow::Continue(());
            };
            let _: u64 = state.metrics.metadata_floor_reads.inc();
            read_metadata_floor(state, relay_key, &peer).await
        });
        let remaining = deadline.saturating_duration_since(Instant::now());
        if let Ok(ControlFlow::Break(floor)) = compio::time::timeout(remaining, read).await {
            return floor.ok_or(ReadError::RelayRefused);
        }
        if deadline.saturating_duration_since(Instant::now()) <= FORWARD_RETRY_INTERVAL {
            return Err(ReadError::NotPrimary);
        }
        compio::time::sleep(FORWARD_RETRY_INTERVAL).await;
    }
}

/// One read of the floor from the metadata primary at `socket`. It breaks
/// with the floor, or with `None` when the primary refused this node's proof,
/// which another read cannot change, and continues on any other failure.
async fn read_metadata_floor(
    state: &HttpInner,
    relay_key: &RelayKey,
    peer: &HttpPeer,
) -> ControlFlow<Option<u64>> {
    let socket = &peer.endpoint;
    let url = format!("{}://{socket}{METADATA_FLOOR_PATH}", state.forward.scheme);
    let send = async || {
        let Ok(proof) = relay_key.prove(
            &Method::GET,
            METADATA_FLOOR_PATH,
            &NO_PARTITION_ROUTE,
            IggyTimestamp::now(),
        ) else {
            return Ok(None);
        };
        peer.client
            .get(url.as_str())?
            .header(RELAY_PROOF_HEADER, proof)?
            .send()
            .await
            .map(Some)
    };
    let response = match peer
        .peers
        .dispatch(socket, Instant::now() + FORWARD_ATTEMPT_TIMEOUT, send)
        .await
    {
        Ok(Some(response)) => response,
        Ok(None) => return ControlFlow::Continue(()),
        Err(error) => {
            debug!(%error, "metadata floor read failed; retrying");
            return ControlFlow::Continue(());
        }
    };
    if proof_refused(response.status(), response.headers(), socket) {
        return ControlFlow::Break(None);
    }
    if response.status() != StatusCode::NO_CONTENT {
        debug!(status = %response.status(), "metadata primary did not answer its floor; retrying");
        return ControlFlow::Continue(());
    }
    response
        .headers()
        .get(APPLIED_OP_HEADER)
        .and_then(|floor| parse_decimal(floor.to_str().ok()?))
        .map_or(ControlFlow::Continue(()), |floor| {
            ControlFlow::Break(Some(floor))
        })
}

/// Answer another cluster node's [`metadata_floor`] read: 204 with the floor
/// in [`APPLIED_OP_HEADER`]. A request without a valid relay proof is refused,
/// so only a cluster node learns the floor, and a node that cannot vouch for
/// its floor answers the retryable not-admitted 503.
pub(in crate::http) async fn answer_metadata_floor(
    State(state): State<HttpState>,
    request: Request,
) -> Response {
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or("/", |path_and_query| path_and_query.as_str());
    let Some(relay_key) = &state.forward.relay_key else {
        return unproven_relay(UnprovenRelay::Invalid);
    };
    if let Err(unproven) = relay_key.verify(
        request.method(),
        path_and_query,
        &NO_PARTITION_ROUTE,
        request.headers().get(RELAY_PROOF_HEADER),
        IggyTimestamp::now(),
    ) {
        return unproven_relay(unproven);
    }
    metadata_commit_floor(&state).map_or_else(not_admitted, |floor| {
        (
            StatusCode::NO_CONTENT,
            [(APPLIED_OP_HEADER, HeaderValue::from(floor))],
        )
            .into_response()
    })
}

/// Relay a metrics scrape to node `replica`, which is not this one. The caller
/// verified the bearer, and the target authenticates and authorizes it again.
///
/// One attempt and one hop: the caller polls, so its next poll is the retry,
/// and a target that is another node than the roster says refuses instead of
/// relaying on.
pub(in crate::http) async fn relay_node_metrics(
    state: &HttpInner,
    request_headers: &HeaderMap,
    replica: u8,
) -> Response {
    if request_headers.contains_key(FORWARDED_HEADER) {
        return with_retry_after(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "node_mismatch",
            "the address that the cluster has for this node belongs to another node",
        ));
    }
    let Some(peer) = state.node_http_authority(replica) else {
        return ReadError::NotFound.into_response();
    };
    if !state.forward.active() {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "relay_unavailable",
            "this node cannot reach the other nodes for you; set the http.jwt secrets or cluster.auth identically on every node",
        );
    }
    let Some(_guard) = ForwardGuard::admit(&state.forward.in_flight) else {
        return forward_busy();
    };
    let socket = &peer.endpoint;
    let url = format!(
        "{}://{socket}{}",
        state.forward.scheme,
        NODE_METRICS_PATH.replace("{replica_id}", &replica.to_string())
    );
    let body = Bytes::new();
    let send = async || {
        attempt(
            &peer.client,
            &Method::GET,
            forwarded_headers(request_headers),
            &body,
            &url,
            RelayKind::Node,
            // Never reached: the timeout below also covers the address lookup.
            FORWARD_ATTEMPT_TIMEOUT,
        )
        .await
    };
    let lookup_deadline = Instant::now() + NODE_METRICS_TIMEOUT;
    let relay = peer.peers.dispatch(socket, lookup_deadline, send);
    match compio::time::timeout(NODE_METRICS_TIMEOUT, relay).await {
        // This node accepted the bearer, so a 401 is a disagreement between
        // nodes. Passed on, it would tell the caller to drop a valid session.
        Ok(Ok(AttemptOutcome::Relay(response)))
            if response.status() == StatusCode::UNAUTHORIZED =>
        {
            warn!(replica, "a node refused a bearer that this node accepted");
            with_retry_after(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "node_refused_credential",
                "the node did not accept a credential that this node accepts; it lags, or its key material differs",
            ))
        }
        Ok(Ok(AttemptOutcome::Relay(response))) => response,
        Ok(Ok(AttemptOutcome::Retry(_))) | Err(_) => node_unreachable(),
        Ok(Err(error)) => {
            debug!(replica, %error, "metrics relay failed");
            node_unreachable()
        }
    }
}

fn node_unreachable() -> Response {
    with_retry_after(error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "node_unreachable",
        "the node did not answer in time; it is down or slow, or its HTTP certificate differs from this node's",
    ))
}

/// This node's applied metadata op, when no metadata op acknowledged anywhere
/// can be above it: this node is the settled primary of a view whose start it
/// applied, with any recovered suffix applied too. A newer primary's merged
/// log can hold ops an older view acknowledged above its commit, so its
/// applied op becomes a floor only once it applied that log.
///
/// The floor also needs this node's own partition admission: a primary cut
/// off from its quorum stops vouching when its quorum evidence expires, as
/// its own partition requests stop. That bounds the stale window by the
/// freshness lease, not by a quorum round, so it is not strictly
/// linearizable.
pub(in crate::http) fn metadata_commit_floor(state: &HttpInner) -> Option<u64> {
    let metadata = state.shard.plane.metadata();
    let consensus = metadata.consensus.as_ref()?;
    let frontier = metadata.applied_frontier();
    let settled = metadata.is_applied_settled_primary()
        && consensus.has_quorum_lease()
        && frontier.partition_requests_allowed(state.shard.bus.monotonic_now());
    settled.then(|| frontier.get())
}

async fn forward_or_pass(state: HttpState, request: Request, next: Next) -> Response {
    if !state.forward.active() || state.is_metadata_primary() {
        return next.run(request).await;
    }
    // Reads default to the local STM and stay on this node; only an explicit
    // linearizable read must reach the primary. An encoded or malformed
    // `consistency` value falls through to the handler, whose own gate still
    // answers 307/503, so a miss here degrades, never breaks.
    if request.method() == Method::GET && !wants_linearizable(request.uri().query()) {
        return next.run(request).await;
    }
    if request.headers().contains_key(FORWARDED_HEADER) {
        // One hop max. The peer that forwarded here re-resolves the primary
        // and retries; the transient body code tells it the request never
        // entered any pipeline.
        return CustomError::from(IggyError::TransientNotAccepted).into_response();
    }
    // Verify-only auth gate (no VSR session mint): a garbage bearer dies here
    // instead of being buffered and relayed, so unauthenticated traffic cannot
    // use followers to amplify load onto the primary. The primary still runs
    // its full extractor on what arrives.
    let bearer = match bearer_token(request.headers()) {
        Ok(bearer) => bearer,
        Err(error) => return CustomError::from(error).into_response(),
    };
    // The user id is kept, not discarded: the relayed answer carries the
    // primary's applied op, and this node has to record it as this caller's
    // read-your-writes floor (see `record_relayed_floor`).
    let user_id = match resolve_credential(&state, bearer).await {
        Ok(verified) => verified.user_id,
        Err(rejection) => return rejection.into_response(),
    };
    let deadline = Instant::now() + FORWARD_RETRY_DEADLINE;
    let (parts, request_body) = request.into_parts();
    // Buffered before a slot is taken: the slots also carry this node's
    // partition relays, so a stalled upload must end with its request instead
    // of keeping a slot for as long as it stalls. The router-wide
    // `DefaultBodyLimit` only annotates the request, so the bound is passed
    // here or the buffer would be unbounded.
    let read = compio::time::timeout(
        deadline.saturating_duration_since(Instant::now()),
        to_bytes(request_body, state.forward.body_limit),
    )
    .await;
    let Ok(read) = read else {
        return close_connection(parts.version, not_admitted());
    };
    let Ok(body) = read else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "request body exceeds http.max_request_size",
        );
    };
    let Some(_guard) = ForwardGuard::admit(&state.forward.in_flight) else {
        erase_buffer(body);
        return forward_busy();
    };
    let response = forward(&state, &parts, &body, deadline).await;
    // Kept for retries, so it may hold a create body's plaintext stream key.
    erase_buffer(body);
    record_relayed_floor(&state, user_id, &response);
    response
}

/// Record the serving primary's applied op as `user_id`'s read-your-writes
/// floor on THIS node.
///
/// The relayed write ran on the primary, so the local write path never saw it
/// and left no floor behind, while the caller's next unqualified GET stays
/// local: without this, a `POST` followed by a `GET` through the same follower
/// can answer from before the write. Only a relayed SUCCESS counts - a 503 or a
/// 4xx promises the caller nothing - and the floor is monotone, so a slow relay
/// landing after a faster one cannot lower it.
///
/// A missing or unparsable header is a no-op rather than a failure: it means
/// the peer is an older build, and a floor this node never learns is the
/// pre-existing behavior, not a new hazard.
fn record_relayed_floor(state: &HttpInner, user_id: u32, response: &Response) {
    if !response.status().is_success() {
        return;
    }
    let Some(applied) = response
        .headers()
        .get(APPLIED_OP_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_decimal)
    else {
        debug!(
            user_id,
            "relayed response carried no applied op; the caller's floor stays where it was"
        );
        return;
    };
    state.metadata_watermarks.record(user_id, applied);
}

async fn attach_partition_request(state: HttpState, request: Request, next: Next) -> Response {
    let received = Instant::now();
    let hop = match partition_hop(
        &request,
        state.forward.relay_key.as_ref(),
        IggyTimestamp::now(),
    ) {
        Ok(hop) => hop,
        Err(refusal) => return refusal.into_response(),
    };
    // Verify-only, like the metadata relay: an unauthenticated caller gets no
    // buffered body and no relay. The handler's extractor reuses the proof.
    let bearer = match bearer_token(request.headers()) {
        Ok(bearer) => bearer,
        Err(error) => return CustomError::from(error).into_response(),
    };
    let deferred = (request.method() == Method::GET || request.method() == Method::POST)
        && request.uri().path().ends_with("/messages/deferred");
    let request_budget = match partition_request_budget(&request, deferred) {
        Ok(request_budget) => request_budget,
        Err(refusal) => return refusal,
    };
    let deadline = received
        + match hop {
            PartitionHop::Target(route) => route.budget.min(request_budget),
            PartitionHop::Contacted | PartitionHop::Unrouted => request_budget,
        };
    // The contacted node chose the partition and authenticated the caller
    // from metadata at this op. Before that op is applied here, the topic, the
    // partition or the caller's account may not exist yet, and this node would
    // refuse a request it can serve.
    if let PartitionHop::Target(route) = hop {
        let frontier = state.shard.plane.metadata().applied_frontier();
        let budget = compio::time::sleep(deadline.saturating_duration_since(Instant::now()));
        if hold_for_frontier(frontier, route.context.metadata_op, budget)
            .await
            .is_err()
        {
            return not_admitted();
        }
    }
    let verified = match resolve_credential(&state, bearer).await {
        Ok(verified) => verified,
        Err(rejection) => return rejection.into_response(),
    };
    let target = if matches!(hop, PartitionHop::Target(_)) {
        let credential = credential_key(
            bearer,
            verified.jwt_id.as_deref(),
            verified.user_id,
            &verified.credential,
        );
        let relay_targets = if deferred {
            &state.forward.deferred_relay_targets
        } else {
            &state.forward.relay_targets
        };
        match relay_targets.admit(credential) {
            Ok(guard) => Some(guard),
            Err(refusal) => return relay_target_refused(refusal, deferred),
        }
    } else {
        None
    };
    let (mut parts, request_body) = request.into_parts();
    let read = to_bytes(request_body, state.forward.body_limit);
    // A hop target holds its slot from here on, so a stalled upload must end
    // with the request instead of keeping the slot for as long as it stalls.
    let read = if target.is_some() {
        match compio::time::timeout(deadline.saturating_duration_since(Instant::now()), read).await
        {
            Ok(read) => read,
            Err(_elapsed) => return close_connection(parts.version, not_admitted()),
        }
    } else {
        read.await
    };
    let Ok(body) = read else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "request body exceeds http.max_request_size",
        );
    };
    let partition_request = PartitionRequest {
        method: parts.method.clone(),
        headers: forwarded_headers(&parts.headers),
        path_and_query: parts
            .uri
            .path_and_query()
            .map_or("/", |path_and_query| path_and_query.as_str())
            .to_owned(),
        body: body.clone(),
        deferred,
        hop,
        deadline,
    };
    let _: Option<Arc<PartitionRequest>> = parts.extensions.insert(Arc::new(partition_request));
    let _: Option<VerifiedBearer> = parts.extensions.insert(verified);
    next.run(Request::from_parts(parts, Body::from(body))).await
}

/// The time a partition request may take: the `request_timeout` of a deferred
/// poll, [`PARTITION_REQUEST_DEADLINE`] for any other request. A deferred poll
/// whose query does not parse or validate gets its refusal instead.
fn partition_request_budget(request: &Request, deferred: bool) -> Result<Duration, Response> {
    let request_budget = if deferred {
        let query = match axum::extract::Query::<DeferredPollQuery>::try_from_uri(request.uri()) {
            Ok(query) => query.0,
            Err(_) => return Err(CustomError::from(IggyError::InvalidCommand).into_response()),
        };
        let options = iggy_common::DeferredPollOptions::from(query);
        if let Err(error) = options.validate(u32::MAX) {
            return Err(CustomError::from(error).into_response());
        }
        options.request_timeout.get_duration()
    } else {
        PARTITION_REQUEST_DEADLINE
    };
    Ok(request_budget)
}

/// Drive forward attempts of a buffered request until one yields a relayable
/// outcome or `deadline` passes.
async fn forward(state: &HttpInner, parts: &Parts, body: &Bytes, deadline: Instant) -> Response {
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or("/", |path_and_query| path_and_query.as_str());
    loop {
        let outcome = match primary_authority(state) {
            // No resolvable primary (mid-election, or a roster hole): count it
            // as a retryable attempt so a completing election is picked up.
            None => AttemptOutcome::Retry(None),
            Some(peer) => {
                let url = format!(
                    "{}://{}{path_and_query}",
                    state.forward.scheme, peer.endpoint
                );
                attempt(
                    &peer.client,
                    &parts.method,
                    forwarded_headers(&parts.headers),
                    body,
                    &url,
                    RelayKind::Metadata,
                    FORWARD_ATTEMPT_TIMEOUT,
                )
                .await
                .unwrap_or_else(|error| classify_transport_error(&error, RelayKind::Metadata))
            }
        };
        match outcome {
            AttemptOutcome::Relay(response) => return response,
            AttemptOutcome::Retry(_) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    warn!(
                        path = parts.uri.path(),
                        "forward retry budget exhausted without a reachable primary"
                    );
                    return with_retry_after(error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "no_reachable_primary",
                        "no primary accepted the request within the forward budget; retry",
                    ));
                }
                compio::time::sleep(FORWARD_RETRY_INTERVAL.min(remaining)).await;
            }
        }
    }
}

enum AttemptOutcome {
    /// Terminal: hand this response to the client.
    Relay(Response),
    /// A resend cannot apply anything twice: either nothing was admitted, or
    /// the request is a read. Re-resolve and retry, by the primary of a newer
    /// view when the refusing partition target named one.
    Retry(Option<PartitionPrimary>),
}

/// What a relay may retry on besides a failed connect: a reply that proves
/// nothing was admitted, or a transport failure of a partition or node read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayKind {
    /// The target was not the metadata primary: a 307, or a 503 whose op never
    /// entered a pipeline.
    Metadata,
    /// The target was not the partition primary: a 503 carrying `NotPrimary`.
    /// Any other 503 goes back to the caller, because the target was the
    /// primary and refused for a reason another turn cannot change. A read
    /// also retries a transport failure after its send.
    Partition(PartitionEffect),
    /// A read that only the named node can answer, so no reply sends it to
    /// another one. A transport failure changes nothing on it either.
    Node,
}

/// Bound connect, send and buffered replies by `timeout`. Successful partition
/// polls return after their headers and have a separate body deadline.
async fn attempt(
    client: &cyper::Client,
    method: &Method,
    headers: HeaderMap,
    body: &Bytes,
    url: &str,
    kind: RelayKind,
    timeout: Duration,
) -> Result<AttemptOutcome, cyper::Error> {
    let builder = match client.request(method.clone(), url) {
        Ok(builder) => builder,
        Err(error) => {
            warn!(%error, "forward request build failed");
            return Ok(AttemptOutcome::Relay(bad_gateway()));
        }
    };
    let request = builder.headers(headers).body(body.clone()).build();
    let attempt = async {
        let response = client.execute(request).await?;
        Ok(classify_forwarded_reply(response, kind).await)
    };
    match compio::time::timeout(timeout, attempt).await {
        Err(_elapsed) => Ok(AttemptOutcome::Relay(forward_timeout(kind))),
        Ok(outcome) => outcome,
    }
}

fn forward_timeout(kind: RelayKind) -> Response {
    if kind == RelayKind::Partition(PartitionEffect::Read) {
        return with_retry_after(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "forward_timeout",
            "the primary did not answer the forwarded read in time; retry",
        ));
    }
    gateway_timeout_response(
        "forward_timeout",
        "the primary did not answer the forwarded request in time; the outcome is unknown",
    )
}

async fn classify_forwarded_reply(response: cyper::Response, kind: RelayKind) -> AttemptOutcome {
    if proof_refused(
        response.status(),
        response.headers(),
        response.url().authority(),
    ) {
        return AttemptOutcome::Relay(relay_refused());
    }
    let status = response.status();
    // Only the relayed subset survives; the response is consumed by the
    // body stream below, so the values are pulled out first.
    let relayed_headers: Vec<(HeaderName, HeaderValue)> = RELAYED_RESPONSE_HEADERS
        .into_iter()
        .filter_map(|name| {
            let value = response.headers().get(&name)?.clone();
            Some((name, value))
        })
        .collect();
    let hint = response
        .headers()
        .get(PARTITION_PRIMARY_HEADER)
        .and_then(|value| value.to_str().ok()?.parse().ok());
    if matches!(kind, RelayKind::Partition(_)) && status.is_success() {
        let mut response = Response::new(stream_partition_body(response.bytes_stream()));
        *response.status_mut() = status;
        for (name, value) in relayed_headers {
            let _: Option<HeaderValue> = response.headers_mut().insert(name, value);
        }
        return AttemptOutcome::Relay(response);
    }
    let declared = response.content_length();
    if declared.is_some_and(|length| length > RESPONSE_BODY_LIMIT as u64) {
        warn!(?declared, "relayed response exceeds the body bound");
        return AttemptOutcome::Relay(over_body_limit(kind));
    }
    // Streamed with a running cap so a length-less reply is bounded by
    // the limit, not merely by the attempt timeout. The capacity hint is
    // clamped to RESPONSE_CAPACITY_HINT so a mis-declared content-length
    // cannot pre-reserve the full bound. The running cap still bounds the
    // real total.
    let mut body = Vec::with_capacity(
        declared
            .and_then(|length| usize::try_from(length).ok())
            .unwrap_or(0)
            .min(RESPONSE_CAPACITY_HINT),
    );
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) => return classify_transport_error(&error, kind),
        };
        if body.len() + chunk.len() > RESPONSE_BODY_LIMIT {
            warn!(
                received = body.len() + chunk.len(),
                "relayed response exceeds the body bound"
            );
            return AttemptOutcome::Relay(over_body_limit(kind));
        }
        body.extend_from_slice(&chunk);
    }
    classify_reply(status, relayed_headers, Bytes::from(body), kind, hint)
}

fn stream_partition_body(
    stream: impl Stream<Item = Result<Bytes, cyper::Error>> + 'static,
) -> Body {
    let stream = futures::stream::try_unfold(Box::pin(stream), |mut stream| async move {
        match compio::time::timeout(FORWARD_ATTEMPT_TIMEOUT, stream.next()).await {
            Ok(Some(Ok(bytes))) => Ok(Some((bytes, stream))),
            Ok(None) => Ok(None),
            Ok(Some(Err(error))) => Err(std::io::Error::other(error.to_string())),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "relayed partition response stalled",
            )),
        }
    });
    Body::from_stream(SendWrapper::new(stream))
}

fn retain_forward_guard(
    response: Response,
    guard: ForwardGuard,
    idle_timeout: Duration,
) -> Response {
    let (parts, body) = response.into_parts();
    let (sender, receiver) = async_channel::bounded(1);
    // The timer must run even when the downstream connection stops polling its
    // body. One queued chunk bounds read-ahead; dropping the body cancels the task.
    let task = compio::runtime::spawn(async move {
        let mut stream = body.into_data_stream();
        loop {
            let relay_chunk = async {
                match stream.next().await {
                    Some(chunk) => sender
                        .send(chunk.map_err(std::io::Error::other))
                        .await
                        .is_ok(),
                    None => false,
                }
            };
            match compio::time::timeout(idle_timeout, relay_chunk).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(_) => {
                    drop(stream);
                    drop(guard);
                    // Discard a queued chunk so a stalled reader still receives
                    // an explicit body error instead of mistaking timeout for EOF.
                    // A closed channel means the reader dropped the body, so no
                    // one is left to tell.
                    let _: Option<Option<Result<Bytes, std::io::Error>>> = sender
                        .force_send(Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "relayed partition response stalled",
                        )))
                        .ok();
                    break;
                }
            }
        }
    });
    let stream = futures::stream::unfold((receiver, task), |(receiver, task)| async move {
        receiver
            .recv()
            .await
            .ok()
            .map(|chunk| (chunk, (receiver, task)))
    });
    Response::from_parts(parts, Body::from_stream(SendWrapper::new(stream)))
}

/// The headers of one partition relay attempt: the forwardable ones, the route
/// and its proof. The proof covers the path and query as the URL serializes
/// them, which may percent-encode what the caller sent raw, because those are
/// the bytes the hop target receives and checks.
fn relay_headers(
    key: &RelayKey,
    request: &PartitionRequest,
    route: PartitionRoute,
    url: &str,
) -> Option<HeaderMap> {
    let route = HeaderValue::try_from(route.to_string()).ok()?;
    let url = url.into_url().ok()?;
    let path_and_query = url.query().map_or_else(
        || url.path().to_owned(),
        |query| format!("{}?{query}", url.path()),
    );
    let proof = key
        .prove(
            &request.method,
            &path_and_query,
            &route,
            IggyTimestamp::now(),
        )
        .ok()?;
    let mut headers = request.headers.clone();
    let _: Option<HeaderValue> = headers.insert(PARTITION_ROUTE_HEADER, route);
    let _: Option<HeaderValue> = headers.insert(RELAY_PROOF_HEADER, proof);
    Some(headers)
}

/// Copy the forwardable request headers: the bearer (the primary
/// re-authenticates it) and the content type. Everything else - including any
/// client-supplied forward marker, partition route or relay proof - is
/// dropped, then the loop-guard marker is stamped fresh.
fn forwarded_headers(request_headers: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for name in [AUTHORIZATION, CONTENT_TYPE] {
        if let Some(value) = request_headers.get(&name) {
            let _: Option<HeaderValue> = headers.insert(name, value.clone());
        }
    }
    let _: Option<HeaderValue> = headers.insert(FORWARDED_HEADER, FORWARDED_VALUE);
    headers
}

/// Grade a transport-level failure. A connect-phase error - the request was
/// never written - may retry, and so may any failure of a partition or node
/// read, which changes no state. For any other request a later failure (reset
/// mid-request, a broken body read) leaves the outcome unknown and must
/// surface, because the primary may have committed the op and a re-issue
/// would double-apply it. Such a request on a pooled connection that dies
/// before the request is written also lands in the relay arm (hyper exposes
/// no sound never-sent predicate): that spurious 502 is the safe side, and
/// hyper's own canceled-request retry for buffered bodies absorbs most of it.
fn classify_transport_error(error: &cyper::Error, kind: RelayKind) -> AttemptOutcome {
    if let cyper::Error::HyperClient(client_error) = error
        && client_error.is_connect()
    {
        debug!(%error, "forward connect failed; re-resolving primary");
        return AttemptOutcome::Retry(None);
    }
    if matches!(
        kind,
        RelayKind::Node | RelayKind::Partition(PartitionEffect::Read)
    ) {
        debug!(%error, "relayed read failed after its send");
        return AttemptOutcome::Retry(None);
    }
    warn!(%error, "forward transport error after connect; outcome unknown");
    AttemptOutcome::Relay(bad_gateway())
}

/// Grade a complete reply from the target.
///
/// A 307 means the target itself was not the metadata primary and knows a
/// better one; the retry re-resolves from the LOCAL view instead of trusting
/// the `Location`. A 503 is retried only when its body proves the target was
/// not the primary for this [`RelayKind`]. Everything else is the primary's
/// answer and is relayed, such as a `TransientNotCommitted` 504 whose op may
/// still commit. A retry carries `hint`, the primary a refusing
/// target named.
fn classify_reply(
    status: StatusCode,
    relayed_headers: Vec<(HeaderName, HeaderValue)>,
    body: Bytes,
    kind: RelayKind,
    hint: Option<PartitionPrimary>,
) -> AttemptOutcome {
    let not_primary = match kind {
        RelayKind::Metadata => {
            status == StatusCode::TEMPORARY_REDIRECT
                || (status == StatusCode::SERVICE_UNAVAILABLE
                    && error_code(&body).is_some_and(|code| {
                        code == IggyError::TransientNotAccepted.as_code()
                            || code == IggyError::NotPrimary.as_code()
                    }))
        }
        RelayKind::Partition(_) => {
            status == StatusCode::SERVICE_UNAVAILABLE
                && error_code(&body) == Some(IggyError::NotPrimary.as_code())
        }
        RelayKind::Node => false,
    };
    if not_primary {
        return AttemptOutcome::Retry(hint);
    }
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    for (name, value) in relayed_headers {
        let _: Option<HeaderValue> = response.headers_mut().insert(name, value);
    }
    AttemptOutcome::Relay(response)
}

/// The `id` of a JSON `ErrorResponse` body. Unparsable or foreign bodies have
/// none, so when in doubt a reply is relayed, never retried.
fn error_code(body: &[u8]) -> Option<u32> {
    #[derive(Deserialize)]
    struct ErrorId {
        id: u32,
    }
    serde_json::from_slice::<ErrorId>(body)
        .ok()
        .map(|error| error.id)
}

/// HTTP authority of the current metadata primary, if it serves HTTP.
fn primary_authority(state: &HttpInner) -> Option<Rc<HttpPeer>> {
    state.node_http_authority(state.metadata_primary_node()?)
}

/// Read the relay marker and the partition route of a request. Only a marked
/// request carries a route, and only with a cluster node's proof, valid at
/// `now`: a client can neither take a hop-target slot nor choose the metadata
/// op a hold waits for. A malformed route under a valid proof is answered as
/// retryable, because it points to a relaying node of another build.
fn partition_hop(
    request: &Request,
    relay_key: Option<&RelayKey>,
    now: IggyTimestamp,
) -> Result<PartitionHop, HopRefusal> {
    let headers = request.headers();
    if !headers.contains_key(FORWARDED_HEADER) {
        return Ok(PartitionHop::Contacted);
    }
    let Some(route) = headers.get(PARTITION_ROUTE_HEADER) else {
        return Ok(PartitionHop::Unrouted);
    };
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or("/", |path_and_query| path_and_query.as_str());
    let proven = relay_key.map_or(Err(UnprovenRelay::Invalid), |key| {
        key.verify(
            request.method(),
            path_and_query,
            route,
            headers.get(RELAY_PROOF_HEADER),
            now,
        )
    });
    if let Err(unproven) = proven {
        match unproven {
            UnprovenRelay::Expired(late) => warn!(
                ?late,
                "refused a relay whose proof expired; node clocks disagree or the relay stalled"
            ),
            UnprovenRelay::Early(ahead) => warn!(
                ?ahead,
                "refused a relay whose proof was made ahead of this node's clock; node clocks disagree"
            ),
            UnprovenRelay::Invalid => debug!("refused relay fields without a valid proof"),
        }
        return Err(HopRefusal::Unproven(unproven));
    }
    route
        .to_str()
        .ok()
        .and_then(|route| route.parse().ok())
        .map(PartitionHop::Target)
        .ok_or(HopRefusal::MalformedRoute)
}

/// The primary of the partition group in this replica's view. `None` while the
/// group has no usable view here: view change, state transfer, a partition
/// that is not materialized yet, a primary here that still starts its view, or
/// an older incarnation of the ids that the owner has not replaced yet.
///
/// The owner must not hold this lookup. [`serve_partition`] tells a refusal
/// from before the group had a primary by a lookup that returned `None`, and
/// it tests the deadline of the request between two lookups. An owner that
/// does not answer ends the lookup at `deadline`, the deadline of the request:
/// the reply budget of the read can be longer than the request.
async fn partition_primary(
    state: &HttpInner,
    namespace: IggyNamespace,
    deadline: Instant,
) -> PrimaryOutcome {
    let _: u64 = state.metrics.partition_primary_probes.inc();
    let lookup =
        crate::namespace::partition_primary(&state.shard, namespace, PrimaryLookup::AnswerNow);
    let Ok(Some(reply)) =
        compio::time::timeout(deadline.saturating_duration_since(Instant::now()), lookup).await
    else {
        return PrimaryOutcome::Pending;
    };
    match reply {
        PartitionReadReply::Primary {
            configuration_epoch,
            view,
            primary,
        } => PrimaryOutcome::Found(PartitionPrimary {
            configuration_epoch,
            view,
            replica: primary,
        }),
        PartitionReadReply::Rejected(error) => PrimaryOutcome::Refused(error),
        PartitionReadReply::SessionsRetired(_)
        | PartitionReadReply::RetirementDebt(_)
        | PartitionReadReply::SessionRetirementFailed { .. }
        | PartitionReadReply::Poll { .. }
        | PartitionReadReply::ConsumerOffset { .. }
        | PartitionReadReply::ConsumerOffsets(_)
        | PartitionReadReply::GroupOffsetState { .. }
        | PartitionReadReply::SegmentDeleteOffset { .. }
        | PartitionReadReply::NotFound
        | PartitionReadReply::Ready { .. } => PrimaryOutcome::Pending,
    }
}

pub(in crate::http) fn is_local_replica(state: &HttpInner, replica: u8) -> bool {
    state
        .shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .is_none_or(|consensus| consensus.node_id() == replica)
}

/// The refusal that proves nothing was admitted, safe to re-issue anywhere.
fn not_admitted() -> Response {
    CustomError::from(IggyError::TransientNotAccepted).into_response()
}

/// The owner reported the partition's history as removed by a delete fence.
/// Rendered as the owner's own `HistoryUnavailable`, so the lookup path and a
/// local read answer it the same way, and the SDK refreshes its context.
fn history_gone() -> Response {
    CustomError::from(IggyError::HistoryUnavailable).into_response()
}

/// A hop target's refusal, naming the primary of its own view of the group
/// when it has one.
fn not_primary(primary: Option<PartitionPrimary>) -> Response {
    let mut response = CustomError::from(IggyError::NotPrimary).into_response();
    if let Some(value) = primary.and_then(|primary| HeaderValue::try_from(primary.to_string()).ok())
    {
        let _: Option<HeaderValue> = response
            .headers_mut()
            .insert(PARTITION_PRIMARY_HEADER, value);
    }
    response
}

/// The contacted node relays this answer to its caller as-is: a 429 when the
/// caller's credential saturated its own share, a 503 under node-wide pressure.
/// A deferred poll carries the id and code of `DeferredPollCapacityExceeded`
/// instead, because deferred clients back off on that body, not on the status.
fn relay_target_refused(refusal: RelayTargetRefusal, deferred: bool) -> Response {
    let (status, code, reason) = match refusal {
        RelayTargetRefusal::CredentialSaturated => (
            StatusCode::TOO_MANY_REQUESTS,
            "too_many_relayed_requests",
            "credential reached its relayed-request cap on the partition primary; await outstanding requests and retry",
        ),
        RelayTargetRefusal::BudgetSaturated => (
            StatusCode::SERVICE_UNAVAILABLE,
            "relay_target_busy",
            "partition primary is at its relay-target budget; retry with backoff",
        ),
    };
    with_retry_after(if deferred {
        let capacity = IggyError::DeferredPollCapacityExceeded;
        coded_error_response(status, capacity.as_code(), capacity.as_string(), reason)
    } else {
        error_response(status, code, reason)
    })
}

/// The 403 for a relay proof that is not valid here, the answer a client that
/// sets relay fields itself gets, named for the node that made the proof.
fn unproven_relay(unproven: UnprovenRelay) -> Response {
    let mut response = CustomError::from(IggyError::Unauthorized).into_response();
    let _: Option<HeaderValue> = response.headers_mut().insert(
        RELAY_REFUSAL_HEADER,
        HeaderValue::from_static(unproven.as_str()),
    );
    response
}

/// Whether `target` refused this node's own relay proof: its 403 names why.
/// The cause lies in the cluster, not in the caller, so it is logged here,
/// where the caller's request failed.
fn proof_refused(status: StatusCode, headers: &HeaderMap, target: impl fmt::Display) -> bool {
    let Some(refusal) = headers
        .get(RELAY_REFUSAL_HEADER)
        .filter(|_| status == StatusCode::FORBIDDEN)
    else {
        return false;
    };
    warn!(
        %target,
        ?refusal,
        "a node refused this node's relay proof; invalid means the cluster key material differs, expired or early that node clocks disagree"
    );
    true
}

fn wants_linearizable(query: Option<&str>) -> bool {
    query.is_some_and(|query| {
        query
            .split('&')
            .any(|pair| pair == "consistency=linearizable")
    })
}

/// A scrape changes nothing and has no primary, so its answer only names the
/// limit.
fn over_body_limit(kind: RelayKind) -> Response {
    if kind == RelayKind::Node {
        return error_response(
            StatusCode::BAD_GATEWAY,
            "metrics_too_large",
            "the metrics of the node are over the 64 MiB that a relay carries; scrape the node itself",
        );
    }
    bad_gateway()
}

fn bad_gateway() -> Response {
    error_response(
        StatusCode::BAD_GATEWAY,
        "forward_failed",
        "forwarding to the primary failed after the request was sent; the outcome is unknown",
    )
}

/// RAII admission against [`MAX_IN_FLIGHT_FORWARDS`]; releases on drop, so a
/// client disconnect mid-forward frees the slot.
struct ForwardGuard {
    in_flight: Rc<Cell<u32>>,
}

impl ForwardGuard {
    fn admit(in_flight: &Rc<Cell<u32>>) -> Option<Self> {
        if in_flight.get() >= MAX_IN_FLIGHT_FORWARDS {
            return None;
        }
        in_flight.set(in_flight.get() + 1);
        Some(Self {
            in_flight: Rc::clone(in_flight),
        })
    }
}

impl Drop for ForwardGuard {
    fn drop(&mut self) {
        self.in_flight.set(self.in_flight.get() - 1);
    }
}

/// Exact-DER pin against this node's own end-entity certificate. Presented-leaf
/// equality replaces chain building and name checks on purpose (config-listed
/// IPs rarely appear as SANs in operator certs); handshake signatures are still
/// verified with the provider's algorithms, so possession of the pinned
/// certificate's private key remains required.
#[derive(Debug)]
struct PinnedCertVerifier {
    pinned: CertificateDer<'static>,
    algorithms: WebPkiSupportedAlgorithms,
}

/// One comma-separated field of a relay header, as [`parse_decimal`] reads it.
fn decimal_field<T: FromStr>(field: Option<&str>) -> Result<T, IggyError> {
    field
        .and_then(parse_decimal)
        .ok_or(IggyError::InvalidCommand)
}

impl ServerCertVerifier for PinnedCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if self.pinned == *end_entity {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::UnknownIssuer,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests;
